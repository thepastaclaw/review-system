"""Per-author priority lanes: a key owner's own OpenAI/Codex endpoint runs the GPT lanes of a
priority review (the gate comment's box ticked) of a PR authored by one of the owner's GitHub
logins. Every other lane and every other review stays on the shared pool.

Owners live in host-only files, one TOML file per owner under `[author_lanes] dir`
(`~/.reviewsys/author-lanes`), never in config.toml or the repository. The directory must be
0700 and each file 0600, or nothing in it is used. A file:

    logins = ["lklimek", "Claudius-Maginificent"]   # PR authors whose priority reviews use it
    kind = "cliproxy"                              # or "openai"
    base_url = "http://127.0.0.1:8329"             # the endpoint Claude Code talks to
    api_key = "..."                                # cliproxy: its client key; openai: sk-...
    proxy_key = "..."                              # openai only: the relay's client key
    model_prefix = "lklimek"                       # optional: "<prefix>/gpt-..." on the wire
    enabled = true                                 # optional

`cliproxy`: a CLIProxyAPI the owner's credentials sit in. CLIProxyAPI binds no client key to
particular accounts; it routes by model prefix (a credential's `prefix: lklimek` takes
`lklimek/gpt-6.2-sol`), so `model_prefix` names the owner's credentials. Without
`force-model-prefix: true` unprefixed requests may use a prefixed credential too, so an
owner's credential belongs on a proxy the shared pool does not use.

`openai`: the owner's own OpenAI API key, which no proxy stores: it travels on each request
as the `X-Reviewsys-Openai-Authorization` header, which the relay's Codex API-key entry copies
into the upstream `Authorization` (`headers: {Authorization: "$X-Reviewsys-Openai-Authorization"}`).
Claude Code speaks the Anthropic Messages API only, so a direct key always needs that relay.

Keys reach a lane only through its environment (`ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN`,
`ANTHROPIC_CUSTOM_HEADERS`), with `REVIEWSYS_AUTHOR_LANE=1` telling a launcher that sets its
own endpoint to keep these. They are never in the spec's repr, the lane's argv, the database,
the events or the status export, and the lane's output files have them cut out.

An owner lane that fails (the key is refused or out of quota, the endpoint is down, the
launcher rejects it) reruns at once on the shared pool, and the owner is left alone for
`cooldown_minutes` (kv `author_lanes.down:<owner>`), so the rest of the run and other runs go
straight to the shared pool. Its lanes take slots in a pool of their own (`author-<owner>`,
`[scheduling] lane_pools` or POOL_SLOTS), never the shared gpt pool's. The run records the
owner and its lane and fallback counts (`runs.own_key_*`), shown on the dashboard.
"""

from __future__ import annotations

import dataclasses
import logging
import os
import shutil
import sqlite3
import stat
import subprocess
import tomllib
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .db import event, fmt_ts, kv_get, kv_set, now, now_dt, parse_ts, tx
from .lane import (
    BASE_LANE_ENV,
    CLAUDE_SETTINGS,
    CUSTOM_HEADERS,
    LaneResult,
    LaneSpec,
    _extract_result,
    redact,
)

if TYPE_CHECKING:
    from .config import Config
    from .lane import LaneRunner

log = logging.getLogger(__name__)

KINDS = ("cliproxy", "openai")
POOL_PREFIX = "author-"
POOL_SLOTS = 3
MARKER_ENV = "REVIEWSYS_AUTHOR_LANE"
OPENAI_KEY_HEADER = "X-Reviewsys-Openai-Authorization"
DOWN_KEY = "author_lanes.down:"
# where an owner attempt's files go when its lane reruns on the shared pool in the same dir
OWN_ATTEMPT_DIR = "own-key-attempt"
PROBE_TIMEOUT_S = 180
# Claude Code retries an API error 10 times with backoff (minutes for a refused key); an owner
# lane has the shared pool behind it, so it gives up after a few and falls back
MAX_RETRIES = "3"


@dataclass(frozen=True, slots=True)
class Owner:
    name: str
    logins: frozenset[str]  # lower case
    kind: str
    base_url: str
    model_prefix: str
    path: Path
    api_key: str = field(repr=False)
    proxy_key: str = field(default="", repr=False)

    @property
    def pool(self) -> str:
        return f"{POOL_PREFIX}{self.name}"

    @property
    def secrets(self) -> tuple[str, ...]:
        return tuple(x for x in (self.api_key, self.proxy_key) if x)

    def model(self, model: str) -> str:
        return f"{self.model_prefix}/{model}" if self.model_prefix else model

    def env(self) -> tuple[tuple[str, str], ...]:
        key = self.api_key if self.kind == "cliproxy" else self.proxy_key
        pairs = [
            (MARKER_ENV, "1"),
            ("ANTHROPIC_BASE_URL", self.base_url),
            ("ANTHROPIC_API_KEY", key),
            ("ANTHROPIC_AUTH_TOKEN", key),
            ("CLAUDE_CODE_MAX_RETRIES", MAX_RETRIES),
        ]
        if self.kind == "openai":
            pairs.append((CUSTOM_HEADERS, f"{OPENAI_KEY_HEADER}: Bearer {self.api_key}"))
        return tuple(pairs)

    def describe(self) -> str:
        """One line with no secret in it."""
        prefix = f", model prefix {self.model_prefix}" if self.model_prefix else ""
        logins = ", ".join(sorted(self.logins))
        return f"{self.name}: {self.kind} at {self.base_url}{prefix}; PRs by {logins}"


@dataclass(frozen=True, slots=True)
class Owners:
    owners: tuple[Owner, ...] = ()
    problems: tuple[str, ...] = ()  # never quote a file's contents

    def for_author(self, author: str) -> Owner | None:
        login = author.strip().lower()
        if not login:
            return None
        return next((o for o in self.owners if login in o.logins), None)


def _private(st: os.stat_result) -> bool:
    return not st.st_mode & (stat.S_IRWXG | stat.S_IRWXO)


def _parse(path: Path, name: str, data: dict[str, Any]) -> Owner:
    logins = data.get("logins")
    if not isinstance(logins, list) or not logins or not all(isinstance(x, str) for x in logins):
        raise ValueError("logins must be a non-empty list of GitHub logins")
    kind = data.get("kind")
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {', '.join(KINDS)}")
    base_url = data.get("base_url")
    if not isinstance(base_url, str) or not base_url.startswith(("http://", "https://")):
        raise ValueError("base_url must be an http(s) URL")
    api_key = data.get("api_key")
    if not isinstance(api_key, str) or not api_key.strip():
        raise ValueError("api_key is missing")
    proxy_key = data.get("proxy_key", "")
    if not isinstance(proxy_key, str):
        raise ValueError("proxy_key must be a string")
    if kind == "openai" and not proxy_key.strip():
        raise ValueError("kind openai needs proxy_key, the relay's client key")
    prefix = data.get("model_prefix", "")
    if not isinstance(prefix, str) or "/" in prefix or any(c.isspace() for c in prefix):
        raise ValueError("model_prefix must be one word")
    return Owner(
        name=name,
        logins=frozenset(x.strip().lower() for x in logins if x.strip()),
        kind=kind,
        base_url=base_url.rstrip("/"),
        model_prefix=prefix.strip(),
        path=path,
        api_key=api_key.strip(),
        proxy_key=proxy_key.strip(),
    )


def load(directory: Path) -> Owners:
    """Every enabled owner in `directory`. A directory others can read is not used at all; a
    file others can read, or one that does not parse, is skipped. A login claimed by two
    owners stays with the first (by file name)."""
    try:
        st = directory.stat()
    except FileNotFoundError:
        return Owners()
    except OSError as exc:
        return Owners(problems=(f"{directory}: {exc.strerror}",))
    if not stat.S_ISDIR(st.st_mode):
        return Owners(problems=(f"{directory}: not a directory",))
    if not _private(st):
        return Owners(problems=(f"{directory}: others can read it (chmod 700); not used",))
    owners: list[Owner] = []
    problems: list[str] = []
    claimed: dict[str, str] = {}
    for path in sorted(directory.glob("*.toml")):
        name = path.stem
        try:
            fst = path.lstat()
            if not stat.S_ISREG(fst.st_mode):
                raise ValueError("not a regular file")
            if not _private(fst):
                raise ValueError("others can read it (chmod 600)")
            with path.open("rb") as f:
                data = tomllib.load(f)
            if not data.get("enabled", True):
                continue
            owner = _parse(path, name, data)
        except tomllib.TOMLDecodeError:
            problems.append(f"{path.name}: not valid TOML; skipped")
            continue
        except (OSError, ValueError) as exc:
            problems.append(f"{path.name}: {exc}; skipped")
            continue
        taken = sorted(x for x in owner.logins if x in claimed)
        for login in taken:
            problems.append(f"{path.name}: {login} already belongs to {claimed[login]}; left there")
        owner = dataclasses.replace(owner, logins=owner.logins - set(taken))
        if not owner.logins:
            continue
        for login in owner.logins:
            claimed[login] = name
        owners.append(owner)
    return Owners(owners=tuple(owners), problems=tuple(problems))


def owner_for_run(cfg: Config, conn: sqlite3.Connection, repo: str, number: int) -> Owner | None:
    """The owner whose endpoint may run this PR's priority lanes, or None."""
    row = conn.execute(
        "SELECT author FROM prs WHERE repo=? AND number=?", (repo, number)
    ).fetchone()
    author = str(row["author"] or "") if row else ""
    if not author:
        return None
    owners = load(cfg.author_lanes.dir)
    for problem in owners.problems:
        log.warning("author lanes: %s", problem)
    return owners.for_author(author)


def box_ticked(conn: sqlite3.Connection, head_id: int) -> bool:
    """The head is priority because someone ticked its gate comment's box: a queued head's
    trigger says so, a running one (upgraded mid-review keeps its trigger) its flag."""
    row = conn.execute(
        "SELECT priority, trigger, priority_box FROM heads WHERE id=?", (head_id,)
    ).fetchone()
    return bool(
        row and row["priority"] and (row["priority_box"] or row["trigger"] == "priority_request")
    )


def down_until(conn: sqlite3.Connection, owner: str) -> str | None:
    """When the owner's cooldown ends, if it has not."""
    until = kv_get(conn, DOWN_KEY + owner)
    if until and parse_ts(until) > now_dt():
        return until
    return None


def _cool(conn: sqlite3.Connection, cfg: Config, owner: str) -> None:
    until = fmt_ts(now_dt() + timedelta(minutes=cfg.author_lanes.cooldown_minutes))
    with tx(conn):
        kv_set(conn, DOWN_KEY + owner, until)


def owner_failed(res: LaneResult) -> bool:
    """The owner's endpoint failed the lane, not the model or the review: a non-zero exit that
    is no content refusal (the worker has its own fallback for those) and no answer to judge.
    A lane stopped, timed out or never started is none of the endpoint's doing."""
    if not res.started or res.cancelled or res.timed_out or res.answered or res.refused:
        return False
    return res.exit_code != 0


def _is_gpt(model: str) -> bool:
    return model.split("-", 1)[0] == "gpt"


def _keep_attempt(artifact_dir: Path) -> None:
    """Move the failed owner attempt's files aside, so the shared rerun starts clean."""
    if not artifact_dir.is_dir():
        return
    dest = artifact_dir / OWN_ATTEMPT_DIR
    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir()
    for entry in list(artifact_dir.iterdir()):
        if entry.name != OWN_ATTEMPT_DIR:
            shutil.move(str(entry), dest / entry.name)


def _record(conn: sqlite3.Connection, run_id: int, owner: Owner, *, fallback: bool) -> None:
    column = "own_key_fallbacks" if fallback else "own_key_lanes"
    with tx(conn):
        first = conn.execute(
            "UPDATE runs SET own_key_owner=? WHERE id=? AND own_key_owner IS NULL",
            (owner.name, run_id),
        ).rowcount
        conn.execute(f"UPDATE runs SET {column}={column}+1 WHERE id=?", (run_id,))
        if first:
            event(
                conn,
                "author_lanes.used",
                run_id=run_id,
                detail=f"GPT lanes on {owner.name}'s {owner.kind} endpoint",
            )


def routed(
    runner: LaneRunner,
    conn: Callable[[], sqlite3.Connection],
    cfg: Config,
    run_id: int,
    owner: Owner | None,
    eligible: Callable[[], bool],
) -> LaneRunner:
    """`runner` (the gated one), with every GPT lane of the shared pool sent to `owner`'s
    endpoint while `eligible()` (asked as each lane starts: a box ticked mid-review counts from
    the next lane on) and the owner is not cooling down. A failed owner lane reruns on the
    shared pool. Comparison lanes (their own pool) and other models are never routed."""
    if owner is None:
        return runner

    def run(spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        if spec.pool is not None or not _is_gpt(spec.model):
            return runner(spec, artifact_dir, worktree)
        try:
            use = eligible() and down_until(conn(), owner.name) is None
        except sqlite3.Error as exc:
            log.warning("run %s: author lane check failed (%s); shared pool", run_id, exc)
            use = False
        if not use:
            return runner(spec, artifact_dir, worktree)
        own = dataclasses.replace(
            spec,
            model=owner.model(spec.model),
            pool=owner.pool,
            env=(*spec.env, *owner.env()),
            secrets=(*spec.secrets, *owner.secrets),
        )
        res = runner(own, artifact_dir, worktree)
        if not res.started:
            return res
        followup_failed = any(owner_failed(f) for f in res.followups)
        if not owner_failed(res):
            try:
                _record(conn(), run_id, owner, fallback=False)
                if followup_failed:
                    _cool(conn(), cfg, owner.name)
            except sqlite3.Error as exc:
                log.warning("run %s: could not record the author lane: %s", run_id, exc)
            return res
        why = redact(res.first_stderr_line or f"exit {res.exit_code}", owner.secrets)[:300]
        log.warning(
            "run %s: %s's endpoint failed %s (%s); shared pool", run_id, owner.name, spec.role, why
        )
        try:
            c = conn()
            _cool(c, cfg, owner.name)
            _record(c, run_id, owner, fallback=True)
            with tx(c):
                event(
                    c,
                    "author_lanes.fallback",
                    run_id=run_id,
                    detail=f"{owner.name} {spec.role}: {why}; shared pool, owner skipped "
                    f"for {cfg.author_lanes.cooldown_minutes} min",
                )
        except sqlite3.Error as exc:
            log.warning("run %s: could not record the author lane fallback: %s", run_id, exc)
        _keep_attempt(artifact_dir)
        return runner(spec, artifact_dir, worktree)

    return run


def pool_limit(cfg: Config, pool: str) -> int | None:
    """An owner pool's slot count: `[scheduling] lane_pools.<pool>`, else POOL_SLOTS."""
    if not pool.startswith(POOL_PREFIX):
        return None
    return cfg.lane_pools.get(pool, POOL_SLOTS)


def probe(owner: Owner, claude_bin: str, model: str) -> tuple[bool, str]:
    """One real one-word lane on the owner's endpoint through the launcher, as a review lane
    runs: proves the launcher keeps the endpoint, the model prefix routes and the key works."""
    argv = [
        claude_bin,
        "--bare",
        "--settings",
        CLAUDE_SETTINGS,
        "--permission-mode",
        "plan",
        "--model",
        owner.model(model),
        "--effort",
        "low",
        "--output-format",
        "json",
        "--no-session-persistence",
        "--print",
        "Reply with exactly the word ok and nothing else.",
    ]
    env = {**os.environ, **BASE_LANE_ENV, **dict(owner.env())}
    try:
        r = subprocess.run(
            argv, capture_output=True, text=True, env=env, timeout=PROBE_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, redact(str(exc), owner.secrets)[:200]
    res = LaneResult(exit_code=r.returncode, stdout=r.stdout, stderr=r.stderr, duration_s=0)
    try:
        _extract_result(res)
    except Exception as exc:  # an unreadable envelope is the probe's answer
        return False, redact(f"unreadable output: {exc}", owner.secrets)[:200]
    if r.returncode != 0 or not res.ok:
        why = res.first_stderr_line or res.result_text or f"exit {r.returncode}"
        return False, redact(why, owner.secrets)[:200]
    return True, f"answered {res.result_text.strip()[:40]!r}"


def report(cfg: Config, conn: sqlite3.Connection | None, owners: Owners) -> Iterable[str]:
    """`reviewsys author-lanes`: the owners, their state and what is wrong, no secrets."""
    yield f"author lanes: {cfg.author_lanes.dir}"
    if not owners.owners and not owners.problems:
        yield "  no owners"
    for o in owners.owners:
        until = down_until(conn, o.name) if conn is not None else None
        state = f"cooling down until {until}" if until else "ready"
        yield f"  {o.describe()} [{state}]"
    for p in owners.problems:
        yield f"  problem: {p}"


def clear_cooldown(conn: sqlite3.Connection, owner: str) -> None:
    with tx(conn):
        kv_set(conn, DOWN_KEY + owner, now())
