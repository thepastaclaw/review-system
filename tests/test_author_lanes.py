"""Per-author priority lanes: a key owner's endpoint runs the GPT lanes of a priority review
(box ticked) of a PR by one of the owner's logins; everything else stays on the shared pool."""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import sqlite3
import stat
from pathlib import Path

import pytest

from reviewsys import author_lanes, degraded, exporter, lanepool, privacy, status, worker
from reviewsys.db import kv_get, tx
from reviewsys.ingest import enqueue_head
from reviewsys.lane import LaneResult, LaneSpec, lane_env, run_claude_lane
from reviewsys.models import RunStatus, Trigger
from reviewsys.queue_status import promote_running
from reviewsys.scheduler import schedule
from reviewsys.steps import worktree as wt

HEAD = "a" * 40
KEY = "sk-proj-SECRETOWNERKEY0123456789abcdef"
RELAY_KEY = "cpa_relay_SECRETRELAYKEY987654321"


@pytest.fixture(autouse=True)
def fake_git(monkeypatch, tmp_path):
    monkeypatch.setattr(wt, "ensure_mirror", lambda mirrors, repo: tmp_path / "mirror")
    monkeypatch.setattr(wt, "fetch_head", lambda mirror, number, sha: None)

    def create(mirror, wts, name, sha):
        p = wts / name
        p.mkdir(parents=True, exist_ok=True)
        return p

    monkeypatch.setattr(wt, "create_worktree", create)
    monkeypatch.setattr(wt, "remove_worktree", lambda mirror, path: None)
    monkeypatch.setattr(wt, "merge_base", lambda worktree, base, sha: "b" * 40)
    monkeypatch.setattr(wt, "fetch_commit", lambda mirror, url, sha: True)


def _owner_file(directory: Path, name: str = "lklimek", **fields: object) -> Path:
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(directory, 0o700)
    data: dict[str, object] = {
        "logins": ["lklimek", "Claudius-Maginificent"],
        "kind": "openai",
        "base_url": "http://127.0.0.1:8329",
        "api_key": KEY,
        "proxy_key": RELAY_KEY,
        "model_prefix": "byok",
    }
    data.update(fields)
    lines = [f"{k} = {json.dumps(v)}" for k, v in data.items()]
    p = directory / f"{name}.toml"
    p.write_text("\n".join(lines) + "\n")
    os.chmod(p, 0o600)
    return p


@pytest.fixture
def owned(cfg, tmp_path):
    """A config whose author-lanes dir holds lklimek's file (openai kind, relay `byok/`)."""
    d = tmp_path / "author-lanes"
    _owner_file(d)
    return dataclasses.replace(
        cfg, author_lanes=dataclasses.replace(cfg.author_lanes, dir=d, cooldown_minutes=15)
    )


def _verifier():
    return {
        "summary": "fine",
        "review_action": "COMMENT",
        "findings": [],
        "dropped_findings": [],
        "out_of_scope_findings": [],
        "coderabbit_reactions": [],
        "prerequisite_adjudications": [],
        "adjudication_complete": True,
    }


def _pr(conn, author="Claudius-Maginificent"):
    with tx(conn):
        conn.execute(
            "INSERT INTO prs (repo, number, head_sha, author, state, updated_at) "
            "VALUES (?,?,?,?,?,?)",
            ("dashpay/platform", 1, HEAD, author, "open", "2026-01-01T00:00:00Z"),
        )


def _run(cfg, conn, gh, lanes, trigger, *, runner=None):
    lanes.reviewer["default"] = {"summary": "ok", "findings": [], "out_of_scope_findings": []}
    lanes.verifier["preliminary"] = _verifier()
    lanes.verifier["final"] = _verifier()
    with tx(conn):
        enqueue_head(conn, cfg, "dashpay/platform", 1, HEAD, trigger)
    (rid,) = schedule(conn, cfg, spawn=False)
    got = worker.main(cfg, conn, rid, gh=gh, lane_runner=runner or lanes, heartbeat=False)
    return rid, got


def _owned_lanes(calls):
    return [s for s in calls if dict(s.env).get(author_lanes.MARKER_ENV) == "1"]


# --- the owner files -----------------------------------------------------------------------


def test_owner_file_loads_logins_case_insensitively_and_hides_its_keys(tmp_path):
    d = tmp_path / "al"
    _owner_file(d)
    owners = author_lanes.load(d)
    assert owners.problems == ()
    (o,) = owners.owners
    assert owners.for_author("claudius-maginificent") is o
    assert owners.for_author("LKLIMEK") is o
    assert owners.for_author("someone-else") is None
    assert o.pool == "author-lklimek" and o.model("gpt-6.2-sol") == "byok/gpt-6.2-sol"
    for text in (repr(o), o.describe(), repr(owners)):
        assert KEY not in text and RELAY_KEY not in text


def test_a_directory_others_can_read_is_not_used(tmp_path):
    d = tmp_path / "al"
    _owner_file(d)
    os.chmod(d, 0o755)
    owners = author_lanes.load(d)
    assert owners.owners == ()
    assert "chmod 700" in owners.problems[0]


def test_a_file_others_can_read_is_skipped(tmp_path):
    d = tmp_path / "al"
    p = _owner_file(d)
    os.chmod(p, 0o644)
    owners = author_lanes.load(d)
    assert owners.owners == () and "chmod 600" in owners.problems[0]


def test_a_broken_file_is_reported_without_quoting_it(tmp_path):
    d = tmp_path / "al"
    _owner_file(d)
    bad = d / "broken.toml"
    bad.write_text(f'api_key = "{KEY}\nlogins = [\n')
    os.chmod(bad, 0o600)
    owners = author_lanes.load(d)
    assert [o.name for o in owners.owners] == ["lklimek"]
    assert owners.problems and all(KEY not in p for p in owners.problems)


@pytest.mark.parametrize(
    ("fields", "why"),
    [
        ({"kind": "anthropic"}, "kind"),
        ({"logins": []}, "logins"),
        ({"base_url": "127.0.0.1:8329"}, "base_url"),
        ({"api_key": ""}, "api_key"),
        ({"proxy_key": ""}, "proxy_key"),
        ({"model_prefix": "a/b"}, "model_prefix"),
    ],
)
def test_an_invalid_owner_is_skipped_with_the_reason(tmp_path, fields, why):
    d = tmp_path / "al"
    _owner_file(d, **fields)
    owners = author_lanes.load(d)
    assert owners.owners == () and why in owners.problems[0]


def test_a_login_two_owners_claim_stays_with_the_first(tmp_path):
    d = tmp_path / "al"
    _owner_file(d, "a-owner")
    _owner_file(d, "b-owner", logins=["lklimek", "other"], kind="cliproxy", proxy_key="")
    owners = author_lanes.load(d)
    assert owners.for_author("lklimek").name == "a-owner"
    assert owners.for_author("other").name == "b-owner"
    assert any("already belongs to a-owner" in p for p in owners.problems)


def test_a_disabled_owner_and_a_missing_directory_are_no_owners(tmp_path):
    assert author_lanes.load(tmp_path / "nope") == author_lanes.Owners()
    d = tmp_path / "al"
    _owner_file(d, enabled=False)
    assert author_lanes.load(d).owners == ()


def test_the_lane_environment_carries_each_kind_of_key():
    base = dict(
        name="x",
        logins=frozenset({"x"}),
        base_url="http://relay",
        model_prefix="",
        path=Path("x.toml"),
    )
    proxy = author_lanes.Owner(kind="cliproxy", api_key="cpa_x", **base)
    env = dict(proxy.env())
    assert env["ANTHROPIC_API_KEY"] == env["ANTHROPIC_AUTH_TOKEN"] == "cpa_x"
    assert env["ANTHROPIC_BASE_URL"] == "http://relay" and "ANTHROPIC_CUSTOM_HEADERS" not in env
    assert env["CLAUDE_CODE_MAX_RETRIES"] == author_lanes.MAX_RETRIES
    direct = author_lanes.Owner(kind="openai", api_key=KEY, proxy_key=RELAY_KEY, **base)
    env = dict(direct.env())
    assert env["ANTHROPIC_API_KEY"] == RELAY_KEY
    assert env["ANTHROPIC_CUSTOM_HEADERS"] == f"X-Reviewsys-Openai-Authorization: Bearer {KEY}"


def test_the_fast_tier_header_and_the_owner_header_both_go_out():
    spec = LaneSpec(
        role="general",
        agent="a",
        model="gpt-x",
        effort="high",
        prompt="p",
        cwd=Path("."),
        add_dir=Path("."),
        timeout_seconds=1,
        claude_bin="claude",
        env=(
            ("ANTHROPIC_CUSTOM_HEADERS", "X-Owner: 1"),
            ("ANTHROPIC_CUSTOM_HEADERS", "X-Reviewsys-Tier: priority"),
        ),
    )
    assert lane_env(spec)["ANTHROPIC_CUSTOM_HEADERS"].splitlines() == [
        "X-Owner: 1",
        "X-Reviewsys-Tier: priority",
    ]
    assert "X-Owner" not in repr(spec)


def test_owner_pools_are_bounded(cfg):
    assert lanepool.limit(None, cfg, "author-lklimek") == author_lanes.POOL_SLOTS
    cfg = dataclasses.replace(cfg, lane_pools={**cfg.lane_pools, "author-lklimek": 6})
    assert lanepool.limit(None, cfg, "author-lklimek") == 6


# --- which reviews use the owner's endpoint ---------------------------------------------------


def test_a_ticked_box_on_an_owner_login_pr_runs_every_gpt_lane_on_the_owner(owned, conn, gh, lanes):
    _pr(conn)
    rid, got = _run(owned, conn, gh, lanes, Trigger.PRIORITY_REQUEST)
    assert got == RunStatus.DONE
    gpt = [s for s in lanes.calls if s.model.split("/")[-1].startswith("gpt-")]
    assert gpt and _owned_lanes(lanes.calls) == gpt
    assert all(s.model.startswith("byok/") and s.pool == "author-lklimek" for s in gpt)
    others = [s for s in lanes.calls if s not in gpt]
    assert others and all(author_lanes.MARKER_ENV not in dict(s.env) for s in others)
    run = conn.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
    assert run["own_key_owner"] == "lklimek"
    assert run["own_key_lanes"] == len(gpt) and run["own_key_fallbacks"] == 0
    assert (
        conn.execute("SELECT COUNT(*) FROM events WHERE kind='author_lanes.used'").fetchone()[0]
        == 1
    )
    # the lane rows keep the policy's model name
    assert not conn.execute("SELECT 1 FROM lanes WHERE model LIKE 'byok/%'").fetchone()


@pytest.mark.parametrize("trigger", [Trigger.NORMAL_REQUEST, Trigger.MENTION, Trigger.MANUAL])
def test_other_reviews_of_the_owners_pr_stay_on_the_shared_pool(owned, conn, gh, lanes, trigger):
    """A mention or `enqueue` makes a review priority too, but only the box asks for the key."""
    _pr(conn)
    rid, got = _run(owned, conn, gh, lanes, trigger)
    assert got == RunStatus.DONE
    assert _owned_lanes(lanes.calls) == []
    assert conn.execute("SELECT own_key_owner FROM runs WHERE id=?", (rid,)).fetchone()[0] is None


def test_a_ticked_box_on_someone_elses_pr_stays_on_the_shared_pool(owned, conn, gh, lanes):
    _pr(conn, author="QuantumExplorer")
    _, got = _run(owned, conn, gh, lanes, Trigger.PRIORITY_REQUEST)
    assert got == RunStatus.DONE and _owned_lanes(lanes.calls) == []


def test_no_owner_files_changes_nothing(cfg, conn, gh, lanes):
    _pr(conn)
    _, got = _run(cfg, conn, gh, lanes, Trigger.PRIORITY_REQUEST)
    assert got == RunStatus.DONE and _owned_lanes(lanes.calls) == []


def test_a_box_ticked_mid_review_moves_the_later_gpt_lanes_to_the_owner(owned, conn, gh, lanes):
    _pr(conn)
    calls = []

    def ticking(spec, artifact_dir, worktree):
        calls.append(spec)
        if len(calls) == 1:  # queue_status.promote_running, from the daemon's connection
            other = sqlite3.connect(owned.db_path)
            other.row_factory = sqlite3.Row
            head = other.execute("SELECT * FROM heads WHERE number=1").fetchone()
            assert promote_running(other, head, "lklimek")
            other.close()
        return lanes(spec, artifact_dir, worktree)

    _, got = _run(owned, conn, gh, lanes, Trigger.NORMAL_REQUEST, runner=ticking)
    assert got == RunStatus.DONE
    assert author_lanes.MARKER_ENV not in dict(calls[0].env)
    later_gpt = [s for s in calls[1:] if s.model.split("/")[-1].startswith("gpt-")]
    assert later_gpt and all(s in _owned_lanes(calls) for s in later_gpt)


# --- falling back to the shared pool ------------------------------------------------------------


def test_an_owner_key_out_of_quota_falls_back_without_degrading_the_system(owned, conn, gh, lanes):
    _pr(conn)
    lanes.dead_models = {"byok/gpt-6-astra", "byok/gpt-5.6-sol"}
    lanes.dead_stderr = "API Error: 429 You exceeded your current quota"
    rid, got = _run(owned, conn, gh, lanes, Trigger.PRIORITY_REQUEST)
    assert got == RunStatus.DONE
    run = conn.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
    assert run["degraded"] == 0 and run["own_key_owner"] == "lklimek"
    assert run["own_key_fallbacks"] >= 1 and run["own_key_lanes"] == 0
    # every failed owner lane ran again, on the shared pool; once cooling down, lanes go there
    shared = [s for s in lanes.calls if s.model in ("gpt-6-astra", "gpt-5.6-sol")]
    assert len(shared) >= len(_owned_lanes(lanes.calls))
    assert author_lanes.down_until(conn, "lklimek") is not None
    assert lanes.calls[-1].model == "gpt-6-astra"
    assert author_lanes.MARKER_ENV not in dict(lanes.calls[-1].env)
    fell = conn.execute("SELECT detail FROM events WHERE kind='author_lanes.fallback'").fetchall()
    assert fell and "429" in fell[0][0]
    assert "hold_until" not in (kv_get(conn, degraded.KV_PROBE) or "")


def test_a_dead_relay_falls_back_and_the_owner_cools_down(owned, conn, gh, lanes):
    _pr(conn)
    lanes.dead_models = {"byok/gpt-6-astra"}
    lanes.dead_stderr = "API Error: Connection error."
    _, got = _run(owned, conn, gh, lanes, Trigger.PRIORITY_REQUEST)
    assert got == RunStatus.DONE
    owned_calls = _owned_lanes(lanes.calls)
    assert len(owned_calls) == 1  # the first failure cooled the owner down for the run
    assert author_lanes.down_until(conn, "lklimek")


def test_a_cleared_cooldown_uses_the_owner_again(owned, conn):
    author_lanes._cool(conn, owned, "lklimek")
    assert author_lanes.down_until(conn, "lklimek")
    author_lanes.clear_cooldown(conn, "lklimek")
    assert author_lanes.down_until(conn, "lklimek") is None


@pytest.mark.parametrize(
    ("res", "failed"),
    [
        (LaneResult(exit_code=1, stdout="", stderr="API Error: 401", duration_s=1), True),
        (LaneResult(exit_code=0, stdout="{}", stderr="", duration_s=1), False),
        (LaneResult(exit_code=None, stdout="", stderr="", duration_s=1, timed_out=True), False),
        (LaneResult(exit_code=None, stdout="", stderr="", duration_s=0, cancelled=True), False),
        (
            LaneResult(
                exit_code=1,
                stdout="",
                stderr="",
                duration_s=1,
                result_text="API Error: 400 This content was flagged for possible cybersecurity risk",
            ),
            False,
        ),
    ],
)
def test_what_counts_as_the_owner_endpoint_failing(res, failed):
    assert author_lanes.owner_failed(res) is failed


# --- no key leaks -------------------------------------------------------------------------------

FAKE_CLAUDE = """#!/usr/bin/env python3
import json, os, sys
sys.stdin.read()
key = os.environ.get("ANTHROPIC_API_KEY", "")
hdr = os.environ.get("ANTHROPIC_CUSTOM_HEADERS", "")
if os.environ.get("REVIEWSYS_AUTHOR_LANE") == "1":
    # an upstream error that quotes everything it was sent
    msg = f"API Error: 401 Incorrect API key provided: {key} {hdr}"
    sys.stderr.write(msg + "\\n")
    print(json.dumps({"type": "result", "is_error": True, "result": msg, "usage": {}}))
    sys.exit(1)
print(json.dumps({"type": "result", "subtype": "success", "result": "ok", "usage": {}}))
"""


def test_owner_keys_never_reach_run_files_logs_events_or_status(owned, conn, tmp_path, caplog):
    """A lane on the owner's endpoint whose upstream error quotes the key and the header it was
    sent, through the real lane runner and pool gate: nothing written keeps either."""
    claude = tmp_path / "fake-claude"
    claude.write_text(FAKE_CLAUDE)
    claude.chmod(claude.stat().st_mode | stat.S_IXUSR)
    _pr(conn)
    with tx(conn):
        enqueue_head(conn, owned, "dashpay/platform", 1, HEAD, Trigger.PRIORITY_REQUEST)
    (rid,) = schedule(conn, owned, spawn=False)
    owner = author_lanes.owner_for_run(owned, conn, "dashpay/platform", 1)
    assert owner is not None
    gated = lanepool.gated(
        run_claude_lane,
        lambda: conn,
        owned,
        run_stopped=lambda: False,
        queue="priority",
        run_id=rid,
    )
    runner = author_lanes.routed(gated, lambda: conn, owned, rid, owner, eligible=lambda: True)
    art = owned.runs_dir / f"run-{rid}" / "attempts" / "phase2-general-x"
    spec = LaneSpec(
        role="general",
        agent="phase2-reviewer",
        model="gpt-6-astra",
        effort="high",
        prompt="review",
        cwd=tmp_path,
        add_dir=tmp_path,
        timeout_seconds=60,
        claude_bin=str(claude),
    )
    caplog.set_level(logging.DEBUG)
    res = runner(spec, art, tmp_path)
    assert res.ok  # the shared rerun answered
    assert (art / author_lanes.OWN_ATTEMPT_DIR / "stderr.txt").exists()
    owned_stderr = (art / author_lanes.OWN_ATTEMPT_DIR / "stderr.txt").read_text()
    assert "Incorrect API key provided" in owned_stderr  # the error was kept, the key cut out
    secrets = (KEY, RELAY_KEY)
    for path in owned.work_dir.rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            assert not any(s.encode() in data for s in secrets), path
    dump = "\n".join(conn.iterdump())
    assert not any(s in dump for s in secrets)
    assert not any(s in caplog.text for s in secrets)
    snap = json.dumps(status.snapshot(conn, owned), default=str)
    export = json.dumps(exporter.build_export(conn, owned), default=str)
    for text in (snap, export):
        assert not any(s in text for s in secrets)
    run = conn.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
    assert (run["own_key_owner"], run["own_key_fallbacks"]) == ("lklimek", 1)


def test_the_dashboard_shows_own_key_use(owned, conn, gh, lanes):
    _pr(conn)
    rid, _ = _run(owned, conn, gh, lanes, Trigger.PRIORITY_REQUEST)
    day = conn.execute("SELECT substr(finished_at,1,10) FROM runs WHERE id=?", (rid,)).fetchone()[0]
    (row,) = exporter.build_day_runs(conn, [day])[day]
    assert "own_key" not in row  # a repository not known to be public names no key owner
    with tx(conn):
        privacy.record(conn, "dashpay/platform", False)
    (row,) = exporter.build_day_runs(conn, [day])[day]
    assert row["own_key"]["owner"] == "lklimek" and row["own_key"]["lanes"] > 0
    with tx(conn):
        conn.execute("UPDATE runs SET status='running', finished_at=NULL WHERE id=?", (rid,))
    from reviewsys.db import now_dt

    (active,) = exporter.build_active_runs(conn, owned, now_dt())
    assert active["own_key"] == row["own_key"]
    assert "own_key_owner" not in active
