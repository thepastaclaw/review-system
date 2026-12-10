"""Normal reviews never starve behind a steady stream of priority work (2026-12-09)."""

import dataclasses
import os
from datetime import timedelta

import pytest

from reviewsys import lanepool
from reviewsys.db import fmt_ts, now_dt, tx
from reviewsys.scheduler import age_heads, eligible_heads, schedule

REPO = "dashpay/dash"


@pytest.fixture
def cfg(cfg):
    return dataclasses.replace(cfg, priority_after_hours=4)


def _pr(conn, number, author):
    conn.execute(
        "INSERT INTO prs (repo, number, head_sha, state, updated_at, author) VALUES (?,?,?,?,?,?)",
        (REPO, number, f"{number:040x}", "open", "t", author),
    )


def _head(conn, number, *, hours_ago, priority=0, status="queued", trigger="new_push"):
    at = fmt_ts(now_dt() - timedelta(hours=hours_ago))
    return conn.execute(
        "INSERT INTO heads (repo, number, sha, trigger, priority, status, queued_at, eligible_at, "
        "queue) VALUES (?,?,?,?,?,?,?,?, 'live')",
        (REPO, number, f"{number:040x}", trigger, priority, status, at, at),
    ).lastrowid


def _priority(conn, head_id):
    return conn.execute("SELECT priority FROM heads WHERE id=?", (head_id,)).fetchone()[0]


def test_a_normal_head_waiting_too_long_becomes_priority(conn, cfg):
    with tx(conn):
        _pr(conn, 1, "someone")
        _pr(conn, 2, "someone")
        _pr(conn, 3, "someone")
        old = _head(conn, 1, hours_ago=10)
        fresh = _head(conn, 2, hours_ago=1)
        others = _head(conn, 3, hours_ago=0.5, priority=1, trigger="mention")
    assert age_heads(conn, cfg, ts=fmt_ts(now_dt())) == 1
    assert (_priority(conn, old), _priority(conn, fresh)) == (1, 0)
    # among priority heads the one waiting longest starts first, before newer mentions
    order = [h["id"] for h in eligible_heads(conn, ts=fmt_ts(now_dt()))]
    assert order == [old, others, fresh]
    ev = conn.execute("SELECT detail FROM events WHERE kind='head.priority_aged'").fetchall()
    assert len(ev) == 1 and "waiting since" in ev[0][0]


def test_a_running_review_waiting_for_slots_is_promoted_too(conn, cfg):
    with tx(conn):
        _pr(conn, 4, "someone")
        running = _head(conn, 4, hours_ago=18, status="running")
    age_heads(conn, cfg, ts=fmt_ts(now_dt()))
    row = conn.execute("SELECT priority, trigger FROM heads WHERE id=?", (running,)).fetchone()
    assert tuple(row) == (1, "new_push"), "the trigger stays: its end asks for no other review"


def test_a_priority_authors_queued_heads_are_promoted_at_once(conn, cfg):
    cfg = dataclasses.replace(cfg, priority_authors=("pastapastapasta",))
    with tx(conn):
        _pr(conn, 5, "PastaPastaPasta")
        mine = _head(conn, 5, hours_ago=0.1)
    age_heads(conn, cfg, ts=fmt_ts(now_dt()))
    assert _priority(conn, mine) == 1
    ev = conn.execute("SELECT detail FROM events WHERE kind='head.priority_aged'").fetchone()
    assert "priority author" in ev[0]


def test_zero_turns_ageing_off_and_ci_checks_are_left_alone(conn, cfg):
    with tx(conn):
        _pr(conn, 6, "someone")
        _pr(conn, 7, "someone")
        ci = _head(conn, 6, hours_ago=10, trigger="ci_failed")
        old = _head(conn, 7, hours_ago=10)
    age_heads(conn, cfg, ts=fmt_ts(now_dt()))
    assert _priority(conn, ci) == 0
    with tx(conn):
        conn.execute("UPDATE heads SET priority=0 WHERE id=?", (old,))
    off = dataclasses.replace(cfg, priority_after_hours=0)
    assert age_heads(conn, off, ts=fmt_ts(now_dt())) == 0
    assert _priority(conn, old) == 0


def test_the_scheduler_ages_before_it_picks(conn, cfg):
    cfg = dataclasses.replace(cfg, max_runs=1)
    with tx(conn):
        _pr(conn, 8, "someone")
        _pr(conn, 9, "someone")
        old = _head(conn, 8, hours_ago=12)
        _head(conn, 9, hours_ago=0.2, priority=1, trigger="mention")
    (rid,) = schedule(conn, cfg, spawn=False)
    assert conn.execute("SELECT head_id FROM runs WHERE id=?", (rid,)).fetchone()[0] == old


def test_a_mention_on_a_promoted_automatic_head_still_asks_for_its_own_review(conn, cfg):
    """A mention turns an automatic head into a review of its own commit (not a carried one);
    the head being priority already, here for waiting long, must not swallow that."""
    from reviewsys.ingest import enqueue_head
    from reviewsys.models import Trigger

    with tx(conn):
        _pr(conn, 10, "someone")
        old = _head(conn, 10, hours_ago=10)
    age_heads(conn, cfg, ts=fmt_ts(now_dt()))
    with tx(conn):
        # a repeated notification alone asks nothing
        assert enqueue_head(conn, cfg, REPO, 10, f"{10:040x}", Trigger.MENTION) == "noop"
        assert (
            enqueue_head(conn, cfg, REPO, 10, f"{10:040x}", Trigger.MENTION, rereview=True)
            == "promoted"
        )
    assert conn.execute("SELECT trigger FROM heads WHERE id=?", (old,)).fetchone()[0] == "mention"


def test_a_priority_authors_head_in_its_debounce_starts_now(conn, cfg):
    cfg = dataclasses.replace(cfg, priority_authors=("pastapastapasta",))
    later = fmt_ts(now_dt() + timedelta(minutes=30))
    with tx(conn):
        _pr(conn, 11, "PastaPastaPasta")
        head = _head(conn, 11, hours_ago=0)
        conn.execute("UPDATE heads SET eligible_at=? WHERE id=?", (later, head))
    ts = fmt_ts(now_dt())
    age_heads(conn, cfg, ts=ts)
    assert conn.execute("SELECT eligible_at FROM heads WHERE id=?", (head,)).fetchone()[0] == ts


def test_a_waiting_lane_moves_up_when_its_run_is_promoted(tmp_path):
    """A lane's place is fixed in its ticket; a promotion while it waits renames it, so a run
    waiting hours for a slot is not left behind every later priority run (review of #120)."""
    line = lanepool.line_dir(tmp_path, "gpt")
    line.mkdir(parents=True)
    rival = line / f"3-{50:012d}-{1:020d}-{os.getpid()}-7"
    rival.touch()  # a newer priority run's reviewer
    held = [lanepool._try_slots(tmp_path, "gpt", range(i, i + 1)) for i in (0, 1, 2)]
    queue = {"now": "live"}
    polls = iter(range(lanepool.RANK_REREAD_POLLS * 2 + 1))
    seen = []

    def stop() -> bool:
        seen.append(lanepool._line(line))
        if len(seen) == 2:
            queue["now"] = "priority"
        return next(polls, None) is None

    lanepool.POLL_SECONDS, old = 0.0, lanepool.POLL_SECONDS
    try:
        got = lanepool.acquire(
            tmp_path,
            "gpt",
            lambda: 3,
            stop,
            rank=lambda: lanepool.rank_of(queue["now"], side=False),
            run_id=9,
        )
    finally:
        lanepool.POLL_SECONDS = old
    assert got is None  # every slot held: it only waited
    assert seen[0][0] == rival.name and seen[0][1].startswith("4-")
    assert seen[-1][0].startswith(f"3-{9:012d}-") and seen[-1][1] == rival.name
    for fd in held:
        lanepool.release(fd)
