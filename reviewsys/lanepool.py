"""Machine-wide lane slots per model pool, shared by every worker process.

The scheduler does not bound reviews by a run count any more (only a runaway guard,
`[scheduling] max_runs`): a run starts as soon as its head is eligible, and the models are
what is limited. The owner's rule (2026-10): "instead of limits for PRs, only limit for
models; if we have open model slots, do it. That way we get Muse out of the way ASAP; and
prioritize verify over finder jobs." So a run whose Phase 1 is on Muse or GLM no longer
waits behind runs that hold the gpt budget; its cheap lanes start while gpt is busy, and it
only waits where its next lane's model is actually saturated. No role changes model to get
around a busy pool.

Every lane a worker starts takes a slot in its model's pool first: the pool is the model
family (`gpt`, `muse`, `glm`, `gemini`), which is one provider quota. A slot is an exclusive
`flock` on one of N files under `work/lane-slots`, held for as long as the lane runs. The
kernel drops the lock when the process dies, so a crashed or hard-killed worker can never
ghost a slot, and no daemon bookkeeping is involved.

`gpt` lanes are bounded by the account-scaled stream budget (`slots.capacity().ceiling`:
`max_concurrent + priority_overflow` streams per usable OpenAI account, see slots.py). The
other pools take their bound from `[scheduling] lane_pools`; a family with no entry is not
gated.

Every lane that takes a slot lines up first: one ticket file per waiter in
`{pool}.queue/`, named `{rank}-{run_id:012d}-{time_ns:020d}-{pid}-{tid}`. The ranks:

  1 priority-run side lane   2 live-run side lane     (verifiers, selector, triage,
  3 priority-run reviewer    4 live-run reviewer       repair, conversation: `parallel`
  5 audit side lane          6 audit reviewer          False; reviewers: True)

The line is first come, first served by review, not by lane (`_order`): priority runs, then
live, then audits; within each, the older run first; within a run, its side lanes before its
reviewers; then arrival. So a PR that started finishes before a newer one gets further: an
older run's Phase 2 goes ahead of a newer run's verifier (a verifier first, rank before run,
let every new PR's verify1 pass every older PR's Phase 2 while the gpt pool was short,
2026-12-08). Side lanes are short and on their run's critical path; with only reviewers
ahead of them they still have the express lane below. Audits only ever use what live review
leaves idle. The take rules (n = the pool's slot count; its top slot, index n-1, is kept
for side lanes when n > 1):
- The head of the line may take any slot its kind allows: a side lane the top slot first,
  then any other; a reviewer only one below the top.
- A side lane that is not the head, with no other side lane ahead of it (only reviewers
  are), may take the top slot and only that one: an express lane, so a verifier never
  waits behind a long reviewer queue or behind a head reviewer stuck waiting for a
  reviewer slot while the top one is free.
Without the line, a run whose lane just finished would take the freed slot straight back
for its next lane before any other run's waiter woke up. A ticket whose process died is
pruned by the next waiter that reads the line.

Replay lanes (`reviewsys replay` / `replay-judge`, policy evals; rank 7, `RANK_REPLAY`) never
enter the line: they wait in `{pool}.replay/`, a directory no production reader looks at
(production code since v0.24 reads only its own line: `{pool}.line`, now `{pool}.queue`), so
production behaves exactly as if no replay were waiting. A replay lane at the head of its own
line takes a slot only while `{pool}.queue` holds no live production ticket, never
the top (side-lane) slot, and only among `replay_slots` of the slots just below it, counting
down: floor((n - 1) * `replay_pool_share`), or `replay_pool_slots[pool]` when set. A pool
whose share is 0 (n <= 2 at the default 0.5) is not open to replays. A replay lane holding a
slot is not preempted: the share bounds what production can lose.

The directory is new (`.queue`, not the `.line` of the rank-first order it replaces, which
replaced the reviewer-only `.wait`): two generations sorting one directory differently can
each see the other's ticket at the head and leave most of a pool idle (all of a one-slot
pool). Workers still running the old code during a deploy keep their own line; both take
the same slot files, so the pool bound holds. The old code never looks at the new line, so
it is never held up by it; the new line counts the old line's live tickets in its order
(and prunes its dead ones): their runs started before the deploy, so they go first, as first come,
first served by review says, instead of a new run racing the old line's head for every free
slot. That also covers this code's comparison admission, replay check and status export.
An eval venv (deploy/eval-run.sh) built before the change reads the old line: rebuild it.

Comparison lanes (a second model beside Phase 2, see `ComparisonPolicy`) take slots in a
pool of their own, `compare`, never the model family's: a slot is held for the whole lane
and cannot be taken back, so a comparison lane in a production pool could make a primary
lane (its own run's retry included) wait behind it. They still draw on the same OpenAI
accounts, whose stream budget the `gpt` ceiling is, so one only starts while no lane is in
the `gpt` line and that pool has an idle reviewer slot at that moment (it does not take it),
and the `compare` pool (`[scheduling] lane_pools.compare`, default COMPARE_POOL_SLOTS) bounds
how far they can go over the budget when production picks up after they started.

A run's deadline (`runs.deadline_at`, enforced by reaper.py) must not count the time it
spends waiting for slots, now that runs are admitted without a model-aware cap: `gated`
tracks each run's lanes and pushes the deadline forward by every stretch in which at least
one lane waited and none ran (see `StallClock`), up to STALL_CREDIT_MAX_FACTOR run timeouts
in all, so a line that never moves still ends in a timeout.

In the degraded policy's pause mode (degraded.py) a lane on the sentinel's model family
(`held_by_pause`, whatever its pool) waits before it lines up while the system is paused,
reading the stored state every PAUSE_READ_SECONDS (the daemon re-probes; a worker never
does). One that was already in line when the pause began gives its slot back unused when
it gets one and waits the same way, so a pause holds the lanes queued for a slot too. It
is marked `waiting` meanwhile and stops within POLL_SECONDS when the run or the lane is
stopped. The wait counts in the run's `StallClock` like a slot wait, so it is
credited only while none of the run's lanes runs, and without the stall cap: an outage can
outlast any multiple of the run timeout, and a run that only waits for the pool must not
be reaped.
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

from . import author_lanes, degraded, quota, slots
from .config import Config, QuotaSource
from .db import fmt_ts, now, parse_ts, tx
from .lane import LaneResult, LaneRunner, LaneSpec, run_with_corrections
from .models import FailKind, ReviewError

log = logging.getLogger(__name__)

POLL_SECONDS = 1.0
RANK_REREAD_POLLS = 15  # a waiting lane re-reads its run's class this often (a promotion)
PAUSE_READ_SECONDS = 10.0  # a lane waiting for a paused pool reads the stored state this often

# a lane's place in its pool's line (see the module docstring)
RANK_PRIORITY_SIDE, RANK_LIVE_SIDE = 1, 2
RANK_PRIORITY_REVIEWER, RANK_LIVE_REVIEWER = 3, 4
RANK_AUDIT_SIDE, RANK_AUDIT_REVIEWER = 5, 6
RANK_REPLAY = 7  # replay lanes: their own directory, never the line (see the docstring)
SIDE_RANKS = frozenset({RANK_PRIORITY_SIDE, RANK_LIVE_SIDE, RANK_AUDIT_SIDE})
_RANKS = {
    ("priority", True): RANK_PRIORITY_SIDE,
    ("live", True): RANK_LIVE_SIDE,
    ("priority", False): RANK_PRIORITY_REVIEWER,
    ("live", False): RANK_LIVE_REVIEWER,
    ("audit", True): RANK_AUDIT_SIDE,
    ("audit", False): RANK_AUDIT_REVIEWER,
}
LINE_SUFFIX = ".queue"
# the line of the rank-first order before it: workers still on that code wait there after a
# deploy, and their runs are older than any run of this code, so this line counts their
# tickets in its `_order` and prunes the dead ones as it does its own (a worker killed while
# waiting leaves its ticket, and once the old workers are gone nobody else would). A ticket
# older than LEGACY_MAX_AGE (past any run's deadline) is ignored.
LEGACY_LINE_SUFFIX = ".line"
LEGACY_MAX_AGE = timedelta(hours=24)
REPLAY_SUFFIX = ".replay"
# a stall that has gone on this long is credited to the run's deadline while it lasts, so a
# run waiting for longer than its whole deadline is not reaped before the stall ends
STALL_FLUSH_SECONDS = 60.0
# at most this many run timeouts of slot waiting are credited to one run's deadline
STALL_CREDIT_MAX_FACTOR = 2

COMPARE_POOL = "compare"
COMPARE_POOL_SLOTS = 2
# what a lane is doing right now, for the public status export (exporter.py): `waiting` for a
# pool slot or `running`. Written into the lane's artifact dir; the runner's lane-meta.json
# supersedes it once the lane ends.
LANE_STATE = "lane-state.json"


def pool_of(model: str) -> str:
    return model.split("-", 1)[0]


def held_by_pause(cfg: Config, model: str) -> bool:
    """A lane on `model` waits out an outage instead of running: the policy is in pause mode
    and `model` is in its sentinel's family."""
    pol = cfg.policy.degraded
    return pol is not None and pol.pauses and pool_of(model) == pool_of(pol.sentinel)


def rank_of(queue: str, *, side: bool) -> int:
    """The line rank of a lane of a run from `queue` (`priority`, `live`, `audit`; `replay`
    is RANK_REPLAY whatever the lane)."""
    return RANK_REPLAY if queue == "replay" else _RANKS[(queue, side)]


_capacity_conns = threading.local()


def _capacity_conn(conn: sqlite3.Connection, cfg: Config) -> sqlite3.Connection:
    """Where the gpt pool's account reading is: `cfg.lane_capacity_db` (read-only, one
    connection per thread) when set and present, else `conn`."""
    path = cfg.lane_capacity_db
    if path is None or not path.exists():
        return conn
    cache: dict[str, sqlite3.Connection] = getattr(_capacity_conns, "by_path", None) or {}
    _capacity_conns.by_path = cache
    if str(path) not in cache:
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
        c.row_factory = sqlite3.Row
        cache[str(path)] = c
    return cache[str(path)]


def limit(conn: sqlite3.Connection, cfg: Config, pool: str) -> int | None:
    """The pool's slot count right now; None = not gated."""
    if pool == "gpt":
        if cfg.lane_capacity_db is None:
            return slots.capacity(conn, cfg).ceiling
        try:
            return slots.capacity(_capacity_conn(conn, cfg), cfg).ceiling
        except sqlite3.Error:  # the production database is busy or gone: one account's budget
            return cfg.max_concurrent + cfg.priority_overflow
    if pool == COMPARE_POOL:  # always bounded, even when config.toml lists other pools only
        return cfg.lane_pools.get(pool, COMPARE_POOL_SLOTS)
    if pool.startswith(author_lanes.POOL_PREFIX):  # a key owner's endpoint: bounded too
        return author_lanes.pool_limit(cfg, pool)
    return cfg.lane_pools.get(pool)


def _try_slots(slot_dir: Path, pool: str, indexes: range) -> int | None:
    for i in indexes:
        fd = os.open(slot_dir / f"{pool}-{i}.lock", os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            continue
        return fd
    return None


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _fields(name: str) -> tuple[int, int] | None:
    """(rank, pid) of a ticket name, or None when it is not one."""
    parts = name.split("-")
    if len(parts) != 5:
        return None
    try:
        int(parts[1])  # the run id `_order` sorts on
        return int(parts[0]), int(parts[3])
    except ValueError:
        return None


# a rank's class: priority, live, audit (RANK_REPLAY never meets the production line)
_CLASS = {
    RANK_PRIORITY_SIDE: 0,
    RANK_PRIORITY_REVIEWER: 0,
    RANK_LIVE_SIDE: 1,
    RANK_LIVE_REVIEWER: 1,
    RANK_AUDIT_SIDE: 2,
    RANK_AUDIT_REVIEWER: 2,
}


def line_order(queue: str, run_id: int) -> tuple[int, int]:
    """Where a run from `queue` (`priority`, `live`, `audit`) stands in every pool's line
    against the other runs: its class, then the older run (`_order`, without the lane)."""
    return _CLASS[_RANKS[(queue, True)]], run_id


def _order(name: str) -> tuple[int, int, int, str]:
    """A ticket's place in line: its run's class, the older run, side lanes before reviewers,
    then arrival (see the module docstring)."""
    rank, run_id, rest = name.split("-", 2)
    return _CLASS.get(int(rank), len(_CLASS)), int(run_id), int(int(rank) not in SIDE_RANKS), rest


def _tickets(line_dir: Path) -> dict[str, tuple[int, int]]:
    return {name: f for name in os.listdir(line_dir) if (f := _fields(name)) is not None}


def _legacy_dir(line_dir: Path) -> Path | None:
    """The previous code's line beside a production line (`.queue`); None for any other."""
    if not line_dir.name.endswith(LINE_SUFFIX):
        return None
    return line_dir.with_name(line_dir.name[: -len(LINE_SUFFIX)] + LEGACY_LINE_SUFFIX)


def _recent(name: str, oldest_ns: int) -> bool:
    try:
        return int(name.split("-")[2]) >= oldest_ns
    except ValueError:
        return False


def _line(line_dir: Path, prune: bool = True) -> list[str]:
    """The waiting tickets in order (`_order`), skipping (and with `prune`, deleting) those
    of processes that died waiting. A production line also counts the previous code's
    tickets (`LEGACY_LINE_SUFFIX`) younger than LEGACY_MAX_AGE, pruning its dead ones too."""
    where = dict.fromkeys(_tickets(line_dir), line_dir)
    legacy = _legacy_dir(line_dir)
    if legacy is not None and legacy.is_dir():
        oldest = time.time_ns() - int(LEGACY_MAX_AGE.total_seconds() * 1e9)
        where |= {n: legacy for n in _tickets(legacy) if _recent(n, oldest)}
    line = []
    for name in sorted(where, key=_order):
        fields = _fields(name)
        assert fields is not None
        if fields[1] != os.getpid() and not _alive(fields[1]):
            if prune:
                (where[name] / name).unlink(missing_ok=True)
            continue
        line.append(name)
    return line


def line_dir(slot_dir: Path, pool: str) -> Path:
    return slot_dir / f"{pool}{LINE_SUFFIX}"


def replay_dir(slot_dir: Path, pool: str) -> Path:
    return slot_dir / f"{pool}{REPLAY_SUFFIX}"


def replay_slots(n: int, share: float, cap: int | None = None) -> range:
    """The slot indexes a replay lane may take in a pool of `n`, in order: k slots just below
    the top one, counting down, k = `cap` when given, else floor((n - 1) * `share`); never
    the top slot, and empty when k is 0."""
    k = cap if cap is not None else int((n - 1) * share)
    k = max(0, min(k, n - 1))
    return range(n - 2, n - 2 - k, -1)


def _acquire_replay(
    slot_dir: Path,
    pool: str,
    indexes: Callable[[], range],
    should_stop: Callable[[], bool],
    run_id: int,
    on_wait: Callable[[], None] | None,
) -> tuple[int, int] | None:
    """A replay lane's `acquire`: its ticket in `{pool}.replay/`, never the production line;
    it takes a slot (from `indexes()`) only at the head of the replay line and while
    `{pool}.queue` holds no live production ticket (read without pruning: a replay never
    changes the production line). (fd, slot index), or None once stopped. The share is read
    again once the slot is locked (the pool may have shrunk meanwhile: the box parks OpenAI
    accounts daily): a slot outside it is let go and the lane waits on."""
    wait_dir = replay_dir(slot_dir, pool)
    wait_dir.mkdir(parents=True, exist_ok=True)
    prod_dir = line_dir(slot_dir, pool)
    ticket = wait_dir / ticket_name(RANK_REPLAY, run_id)
    ticket.touch()
    try:
        while True:
            line = _line(wait_dir)
            if ticket.name not in line:
                ticket.touch()
                line = _line(wait_dir)
            busy = prod_dir.is_dir() and bool(_line(prod_dir, prune=False))
            if not busy and line and line[0] == ticket.name:
                for i in indexes():
                    fd = _try_slots(slot_dir, pool, range(i, i + 1))
                    if fd is None:
                        continue
                    if i in indexes():
                        return fd, i
                    release(fd)  # the share shrank under us: not this slot
                    break
            if should_stop():
                return None
            if on_wait is not None:
                on_wait()
            time.sleep(POLL_SECONDS)
    finally:
        ticket.unlink(missing_ok=True)


def waiting_line(slot_dir: Path, pool: str) -> list[str]:
    """The pool's waiting tickets in order, without `_line`'s cleanup: for readers that are
    not waiters themselves (the status export)."""
    try:
        return _line(line_dir(slot_dir, pool), prune=False)
    except OSError:
        return []


def quota_reader(
    conn: sqlite3.Connection, cfg: Config, mgmt: quota.Management | None = None
) -> quota.QuotaReader:
    """What gates the Phase-1 rungs: a subscription through `quota.cached_reader`; a local
    engine asked every time, since an old reading says nothing about whether it is up now."""
    subscription = quota.cached_reader(conn, mgmt)

    def reader(source: QuotaSource) -> quota.QuotaStatus:
        if source.provider != "local":
            return subscription(source)
        name = source.account or ""
        engine = cfg.local_engines.get(name)
        waiting = (
            waiting_line(cfg.work_dir / "lane-slots", engine.pool) if engine and engine.pool else []
        )
        return quota.read_local(name, engine, len(waiting))

    return reader


def waiter_key() -> str:
    """The `<pid>-<thread>` suffix of the ticket `acquire` takes on this thread."""
    return f"{os.getpid()}-{threading.get_ident()}"


def ticket_name(rank: int, run_id: int) -> str:
    return f"{rank}-{run_id:012d}-{time.time_ns():020d}-{waiter_key()}"


def _may_take(line: list[str], ticket: str, n: int, side: bool) -> range | None:
    """The slot indexes `ticket` may try now (in order), or None while it must wait."""
    pos = line.index(ticket)
    if pos == 0:
        if side:
            return range(n - 1, -1, -1)  # the reserved top slot first, then any
        return range(max(1, n - 1))  # never the top slot while the pool has more than one
    if side and n > 1:
        ahead = (_fields(t) for t in line[:pos])
        if not any(f is not None and f[0] in SIDE_RANKS for f in ahead):
            return range(n - 1, n)  # the express lane: the top slot only
    return None


def acquire(
    slot_dir: Path,
    pool: str,
    count: Callable[[], int],
    should_stop: Callable[[], bool],
    rank: int | Callable[[], int] = RANK_LIVE_SIDE,
    run_id: int = 0,
    admit: Callable[[], bool] | None = None,
    on_wait: Callable[[], None] | None = None,
) -> int | None:
    """Line up in the pool's line at `rank` (for run `run_id`), block until the take rules
    let this lane have a slot and return its locked fd, or None once `should_stop()` says it
    is no longer wanted. `admit`, when given, must also say yes before it tries; `on_wait` is
    called on every pass that did not get a slot. `count` is re-read on every pass, so a
    capacity change applies to lanes still waiting; a callable `rank` every RANK_REREAD_POLLS
    passes, so a run promoted to priority while its lane waits moves up the line
    (`_rerank`). The ticket is removed on every way out."""
    slot_dir.mkdir(parents=True, exist_ok=True)
    wait_dir = line_dir(slot_dir, pool)
    wait_dir.mkdir(exist_ok=True)
    rank_now = rank if callable(rank) else (lambda: rank)
    first = rank_now()
    side = first in SIDE_RANKS
    ticket = wait_dir / ticket_name(first, run_id)
    ticket.touch()
    polls = 0
    try:
        while True:
            polls += 1
            if callable(rank) and polls % RANK_REREAD_POLLS == 0:
                ticket = _rerank(ticket, rank_now())
            line = _line(wait_dir)
            if ticket.name not in line:
                ticket.touch()  # removed under us (an operator clearing the dir): line up again
                line = _line(wait_dir)
            indexes = _may_take(line, ticket.name, max(1, count()), side)
            if indexes is not None and (admit is None or admit()):
                fd = _try_slots(slot_dir, pool, indexes)
                if fd is not None:
                    return fd
            if should_stop():
                return None
            if on_wait is not None:
                on_wait()
            time.sleep(POLL_SECONDS)
    finally:
        ticket.unlink(missing_ok=True)


def _rerank(ticket: Path, rank: int) -> Path:
    """The waiting ticket at `rank`: renamed when its class changed (same run, arrival and
    waiter), else unchanged. Best effort: a failed rename keeps the old place."""
    old, rest = ticket.name.split("-", 1)
    if int(old) == rank:
        return ticket
    moved = ticket.with_name(f"{rank}-{rest}")
    try:
        ticket.rename(moved)
    except OSError:
        return ticket
    return moved


def _mark(artifact_dir: Path, spec: LaneSpec, pool: str, state: str | None) -> None:
    """Record the lane's state (None: it never started, forget it). Best effort: a lane never
    fails over its own bookkeeping."""
    target = artifact_dir / LANE_STATE
    try:
        if state is None:
            target.unlink(missing_ok=True)
            return
        artifact_dir.mkdir(parents=True, exist_ok=True)
        tmp = artifact_dir / f"{LANE_STATE}.tmp"
        tmp.write_text(
            json.dumps(
                {
                    "state": state,
                    "since": now(),
                    "pool": pool,
                    "role": spec.role,
                    "model": spec.model,
                    "effort": spec.effort,
                    "parallel": spec.parallel,
                    "waiter": waiter_key(),
                }
            )
        )
        tmp.replace(target)
    except Exception:  # bookkeeping for the status page, never the lane's problem
        pass


def release(fd: int) -> None:
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)


class StallClock:
    """One run's lanes, for its deadline: the run is stalled while at least one of its lanes
    waits (for a slot, or for a paused pool) and none is running. Each transition returns
    the stalled seconds it ends (0.0 when it ends none); `flush` hands out a stall still
    going on in slices, so a very long one is credited before the reaper's deadline passes.
    A stretch in which a lane waits for a paused pool is kept apart, for `uncapped`, so the
    caller can credit it without the stall cap; every stretch is counted once, whichever
    kind it is. Thread-safe: a run's reviewer lanes wait and run on parallel threads."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._waiting = 0
        self._paused = 0
        self._running = 0
        self._since: float | None = None  # start of the stall (or of its uncredited part)
        self._held = False  # the stretch since `_since` is a wait for a paused pool
        self._uncapped = 0.0

    def _close(self, at: float) -> float:
        """End the stretch going on at `at`: its seconds when capped, else kept for
        `uncapped` (and 0.0)."""
        if self._since is None:
            return 0.0
        ended, self._since = at - self._since, None
        if self._held:
            self._uncapped += ended
            return 0.0
        return ended

    def _change(self, waiting: int, running: int, paused: int = 0) -> float:
        with self._lock:
            self._waiting += waiting
            self._running += running
            self._paused += paused
            stalled = self._waiting + self._paused > 0 and self._running == 0
            held = self._paused > 0
            if (self._since is not None, self._held) == (stalled, held):
                return 0.0
            at = self._clock()
            ended = self._close(at)
            if stalled:
                self._since, self._held = at, held
            return ended

    def wait_started(self) -> float:
        return self._change(+1, 0)

    def wait_ended(self, *, started: bool) -> float:
        return self._change(-1, +1 if started else 0)

    def run_started(self) -> float:  # a lane that never waits (its pool is not gated)
        return self._change(0, +1)

    def run_ended(self) -> float:
        return self._change(0, -1)

    def pause_started(self) -> float:
        return self._change(0, 0, +1)

    def pause_ended(self) -> float:
        return self._change(0, 0, -1)

    def flush(self, min_seconds: float = STALL_FLUSH_SECONDS) -> float:
        with self._lock:
            if self._since is None:
                return 0.0
            at = self._clock()
            if at - self._since < min_seconds:
                return 0.0
            ended = self._close(at)
            self._since = at
            return ended

    def uncapped(self) -> float:
        """The paused-pool seconds ended since the last call."""
        with self._lock:
            took, self._uncapped = self._uncapped, 0.0
            return took


def extend_deadline(conn: sqlite3.Connection, run_id: int, seconds: float) -> None:
    """Push the run's deadline forward by `seconds` (whole seconds, as it is stored)."""
    with tx(conn):
        row = conn.execute(
            "SELECT deadline_at FROM runs WHERE id=? AND status IN ('spawned','running')",
            (run_id,),
        ).fetchone()
        if row is None or not row["deadline_at"]:
            return
        later = parse_ts(row["deadline_at"]) + timedelta(seconds=round(seconds))
        conn.execute("UPDATE runs SET deadline_at=? WHERE id=?", (fmt_ts(later), run_id))


def gated(
    runner: LaneRunner,
    conn: Callable[[], sqlite3.Connection],
    cfg: Config,
    run_stopped: Callable[[], bool],
    queue: str | Callable[[], str],
    run_id: int,
    clock: Callable[[], float] = time.monotonic,
) -> LaneRunner:
    """`runner`, taking a pool slot around every lane. A lane stopped while it waits for a
    slot returns a result that never `started`. `conn` returns the calling thread's
    connection (lanes run on parallel threads); `queue` (`priority`, `live`, `audit`, or
    `replay` for a policy eval's own wait) and `run_id` are the run's place in every pool's
    line; a callable `queue` is asked as each lane gets in line (a live run upgraded to
    priority mid-review: the lanes after it line up ahead). The run's deadline is pushed past the time its lanes only waited for slots
    (`StallClock`), the stretches in which one waited for a paused pool among them, those
    uncapped (see the module docstring)."""
    slot_dir = cfg.work_dir / "lane-slots"
    stall = StallClock(clock)
    # seconds not yet written, by whether they are capped (a write that failed is retried),
    # and the room left under the cap: a line that never moves (a ticket whose pid was
    # reused) must still end in a timeout, not keep a run alive forever
    owed = {True: 0.0, False: 0.0}
    room = [cfg.run_timeout_minutes * 60.0 * STALL_CREDIT_MAX_FACTOR]
    owed_lock = threading.Lock()
    unread = [False]  # the stored pause state could not be read (logged once until it can)

    def credit(seconds: float) -> None:
        """Credit `seconds` of stall (capped) and the paused-pool stretches ended so far."""
        owe(seconds, capped=True)
        owe(stall.uncapped(), capped=False)

    def owe(seconds: float, *, capped: bool) -> None:
        with owed_lock:
            owed[capped] += seconds
            if owed[capped] < 1 or (capped and room[0] < 1):
                return
            due = min(owed[capped], room[0]) if capped else owed[capped]
            owed[capped] = 0.0
            if capped:
                room[0] -= due
        try:
            extend_deadline(conn(), run_id, due)
        except Exception as exc:  # the deadline is bookkeeping; never fail a lane over it
            log.warning("run %s: could not extend the deadline by %.0fs: %s", run_id, due, exc)
            with owed_lock:
                owed[capped] += due
                if capped:
                    room[0] += due

    def paused(fallback: bool) -> bool:
        """`degraded.paused`, or `fallback` while the database cannot be read: a lane never
        fails over the pause bookkeeping."""
        try:
            now_paused = degraded.paused(conn(), cfg)
        except sqlite3.Error as exc:
            if not unread[0]:
                log.warning("run %s: cannot read the pause state: %s", run_id, exc)
            unread[0] = True
            return fallback
        unread[0] = False
        return now_paused

    def wait_paused(spec: LaneSpec, artifact_dir: Path, pool: str) -> bool:
        """Hold a lane on a paused pool until it answers again. False once it was stopped."""
        if not held_by_pause(cfg, spec.model) or not paused(False):
            return True
        stop = spec.should_stop or run_stopped
        _mark(artifact_dir, spec, pool, "waiting")
        credit(stall.pause_started())
        try:
            still, read_at = True, time.monotonic()
            while still:
                if stop():
                    return False
                credit(stall.flush())
                time.sleep(POLL_SECONDS)
                if time.monotonic() - read_at >= PAUSE_READ_SECONDS:
                    still, read_at = paused(True), time.monotonic()
            return not stop()
        finally:
            credit(stall.pause_ended())

    def run(spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        pool = spec.pool or pool_of(spec.model)
        try:
            while True:
                if not wait_paused(spec, artifact_dir, pool):
                    _mark(artifact_dir, spec, pool, None)
                    return LaneResult(
                        exit_code=None,
                        stdout="",
                        stderr="",
                        duration_s=0,
                        cancelled=True,
                        started=False,
                    )
                res = _run(spec, artifact_dir, worktree, pool)
                if res is not None:
                    return res
        except BaseException:
            # a lane that raised never writes lane-meta.json: without this the status page
            # would show it running for the rest of the run
            _mark(artifact_dir, spec, pool, None)
            raise

    def _running(
        spec: LaneSpec,
        artifact_dir: Path,
        worktree: Path,
        pool: str,
        turn: LaneRunner | None = None,
    ) -> LaneResult:
        """The lane and its correction turns, all in the one slot: a correction neither
        releases the slot nor lines up again (its turns are marked running in their own
        `correction-<n>/` dirs, so the status page follows them). `turn`: the runner each
        turn goes through (a replay lane's re-checks its slot first)."""
        try:
            _mark(artifact_dir, spec, pool, "running")
            return run_with_corrections(
                turn or runner,
                spec,
                artifact_dir,
                worktree,
                mark=lambda d, s, state: _mark(d, s, pool, state),
            )
        finally:
            credit(stall.run_ended())

    def _run(spec: LaneSpec, artifact_dir: Path, worktree: Path, pool: str) -> LaneResult | None:
        """The lane in a slot of its pool. None when the pool was paused while the lane stood
        in line: it gives the slot back unused and the caller waits out the pause again."""
        if limit(conn(), cfg, pool) is None:
            credit(stall.run_started())
            return _running(spec, artifact_dir, worktree, pool)

        def gpt_idle() -> bool:
            """No production lane is waiting for gpt and one of its reviewer slots is free
            right now (probed, not kept): a waiter may be about to take the free slot."""
            gpt_line = line_dir(slot_dir, "gpt")
            if gpt_line.is_dir() and _line(gpt_line):
                return False
            n = limit(conn(), cfg, "gpt") or 1
            fd = _try_slots(slot_dir, "gpt", range(max(1, n - 1)))
            if fd is None:
                return False
            release(fd)
            return True

        def replay_indexes() -> range:
            n = max(1, limit(conn(), cfg, pool) or 1)
            return replay_slots(n, cfg.replay_pool_share, cfg.replay_pool_slots.get(pool))

        if queue == "replay" and not replay_indexes():
            raise ReviewError(
                FailKind.INFRA,
                f"pool {pool} has no share for replay lanes "
                f"(set [scheduling] replay_pool_slots.{pool} to open it)",
            )
        _mark(artifact_dir, spec, pool, "waiting")
        stop = spec.should_stop or run_stopped
        credit(stall.wait_started())
        fd: int | None = None
        again = False  # paused while it stood in line: the slot goes back and the lane waits
        held = {"fd": -1, "index": -1}  # a replay lane's slot, as it may move between turns

        def take_replay() -> int | None:
            got = _acquire_replay(
                slot_dir, pool, replay_indexes, stop, run_id, on_wait=lambda: credit(stall.flush())
            )
            if got is None:
                return None
            held["fd"], held["index"] = got
            return got[0]

        try:
            if queue == "replay":
                fd = take_replay()
            else:
                fd = acquire(
                    slot_dir,
                    pool,
                    lambda: limit(conn(), cfg, pool) or 1,
                    stop,
                    rank=(
                        (lambda: rank_of(queue(), side=not spec.parallel))
                        if callable(queue)
                        else rank_of(queue, side=not spec.parallel)
                    ),
                    run_id=run_id,
                    admit=gpt_idle if pool == COMPARE_POOL else None,
                    on_wait=lambda: credit(stall.flush()),
                )
            if fd is not None and stop():
                release(fd)  # stopped while it waited: a lane no longer wanted must not start
                fd = None
            elif fd is not None and held_by_pause(cfg, spec.model) and paused(False):
                release(fd)
                fd, again = None, True
        finally:
            credit(stall.wait_ended(started=fd is not None))
        if again:
            return None
        if fd is None:
            _mark(artifact_dir, spec, pool, None)
            return LaneResult(
                exit_code=None, stdout="", stderr="", duration_s=0, cancelled=True, started=False
            )
        if queue != "replay":
            try:
                return _running(spec, artifact_dir, worktree, pool)
            finally:
                release(fd)
        turns = [0]

        def replay_turn(s: LaneSpec, a: Path, w: Path) -> LaneResult:
            """Before a correction turn keeps the slot, the share is read again: a slot the
            pool no longer gives replays is let go and the turn waits for one that is."""
            if turns[0] and held["index"] not in replay_indexes():
                release(held["fd"])
                held["fd"] = -1
                if take_replay() is None:
                    return LaneResult(
                        exit_code=None, stdout="", stderr="", duration_s=0, cancelled=True
                    )
            turns[0] += 1
            return runner(s, a, w)

        try:
            return _running(spec, artifact_dir, worktree, pool, turn=replay_turn)
        finally:
            if held["fd"] >= 0:
                release(held["fd"])

    return run
