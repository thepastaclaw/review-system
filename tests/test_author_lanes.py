"""Per-author priority lanes: a key owner's endpoint runs the GPT lanes of a priority review
(box ticked) of a PR by one of the owner's logins; everything else stays on the shared pool."""

from __future__ import annotations

import dataclasses
import gzip
import json
import logging
import os
import sqlite3
import stat
from pathlib import Path

import pytest

from reviewsys import author_lanes, degraded, exporter, lanepool, privacy, status, worker
from reviewsys import lane as lane_mod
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


HDR_VALUE = "local-image-extension"


def _owner_file(directory: Path, name: str = "lklimek", **fields: object) -> Path:
    """lklimek's sub2api endpoint (a Responses API behind a bearer token and a header)."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(directory, 0o700)
    data: dict[str, object] = {
        "logins": ["lklimek", "Claudius-Maginificent"],
        "base_url": "https://sub2api.manago.cloud/v1",
        "model_catalog_url": "https://sub2api.manago.cloud/v1/models",
        "wire_api": "responses",
        "requires_openai_auth": False,
        "bearer_token": KEY,
    }
    data.update(fields)
    headers = data.pop("headers", {"x-openai-actor-authorization": HDR_VALUE})
    models = data.pop("models", {})
    lines = [f"{k} = {json.dumps(v)}" for k, v in data.items() if v is not None]
    for table, values in (("headers", headers), ("models", models)):
        if values:
            lines.append(f"[{table}]")
            lines += [f"{json.dumps(k)} = {json.dumps(v)}" for k, v in dict(values).items()]
    p = directory / f"{name}.toml"
    p.write_text("\n".join(lines) + "\n")
    os.chmod(p, 0o600)
    return p


def _settings(cfg, tmp_path):
    relay = tmp_path / "relay"
    relay.mkdir(mode=0o700, exist_ok=True)
    key = relay / "client-key"
    key.write_text(RELAY_KEY + "\n")
    os.chmod(key, 0o600)
    return dataclasses.replace(
        cfg.author_lanes,
        dir=tmp_path / "author-lanes",
        cooldown_minutes=15,
        relay_url="http://127.0.0.1:8329",
        relay_key_file=key,
        relay_config=relay / "config.yaml",
    )


def _load(tmp_path, cfg):
    return author_lanes.load_config(_settings(cfg, tmp_path))


@pytest.fixture
def owned(cfg, tmp_path):
    """A config whose author-lanes dir holds lklimek's file (his sub2api endpoint)."""
    settings = _settings(cfg, tmp_path)
    _owner_file(settings.dir)
    return dataclasses.replace(cfg, author_lanes=settings)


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


def test_owner_file_loads_logins_case_insensitively_and_hides_its_keys(cfg, tmp_path):
    _owner_file(tmp_path / "author-lanes")
    owners = _load(tmp_path, cfg)
    assert owners.problems == ()
    (o,) = owners.owners
    assert owners.for_author("claudius-maginificent") is o
    assert owners.for_author("LKLIMEK") is o
    assert owners.for_author("someone-else") is None
    assert o.pool == "author-lklimek" and o.model("gpt-6.2-sol") == "lklimek/gpt-6.2-sol"
    assert (o.kind, o.wire_api, o.requires_openai_auth) == ("responses", "responses", False)
    assert o.base_url == "https://sub2api.manago.cloud/v1"
    assert o.model_catalog_url == "https://sub2api.manago.cloud/v1/models"
    assert "x-openai-actor-authorization" in o.describe()
    for text in (repr(o), o.describe(), repr(owners)):
        assert KEY not in text and RELAY_KEY not in text and HDR_VALUE not in text


def test_a_directory_others_can_read_is_not_used(cfg, tmp_path):
    d = tmp_path / "author-lanes"
    _owner_file(d)
    os.chmod(d, 0o755)
    owners = _load(tmp_path, cfg)
    assert owners.owners == ()
    assert "chmod 700" in owners.problems[0]


def test_a_file_others_can_read_is_skipped(cfg, tmp_path):
    p = _owner_file(tmp_path / "author-lanes")
    os.chmod(p, 0o644)
    owners = _load(tmp_path, cfg)
    assert owners.owners == () and "chmod 600" in owners.problems[0]


def test_a_broken_file_is_reported_without_quoting_it(cfg, tmp_path):
    d = tmp_path / "author-lanes"
    _owner_file(d)
    bad = d / "broken.toml"
    bad.write_text(f'bearer_token = "{KEY}\nlogins = [\n')
    os.chmod(bad, 0o600)
    owners = _load(tmp_path, cfg)
    assert [o.name for o in owners.owners] == ["lklimek"]
    assert owners.problems and all(KEY not in p for p in owners.problems)


@pytest.mark.parametrize(
    ("fields", "why"),
    [
        ({"kind": "anthropic"}, "kind"),
        ({"logins": []}, "logins"),
        ({"base_url": "sub2api.manago.cloud/v1"}, "base_url"),
        ({"model_catalog_url": "nope"}, "model_catalog_url"),
        ({"bearer_token": ""}, "bearer_token"),
        ({"wire_api": "chat"}, "wire_api"),
        ({"requires_openai_auth": "no"}, "requires_openai_auth"),
        ({"headers": {"Authorization": "x"}}, "not allowed"),
        ({"headers": {"bad header": "x"}}, "not allowed"),
        ({"models": {"glm-5": "x"}}, "models"),
        ({"base_url": "https://user:pw@sub2api.example/v1"}, "credentials"),
        ({"enabled": "no"}, "enabled"),
    ],
)
def test_an_invalid_owner_is_skipped_with_the_reason(cfg, tmp_path, fields, why):
    _owner_file(tmp_path / "author-lanes", **fields)
    owners = _load(tmp_path, cfg)
    assert owners.owners == () and why in owners.problems[0]
    assert all(KEY not in p for p in owners.problems)


def test_defaults_are_openai_with_a_bearer_and_no_extras(cfg, tmp_path):
    _owner_file(
        tmp_path / "author-lanes",
        base_url=None,
        model_catalog_url=None,
        wire_api=None,
        requires_openai_auth=None,
        headers={},
    )
    (o,) = _load(tmp_path, cfg).owners
    assert o.base_url == "https://api.openai.com/v1" and o.headers == ()
    assert o.wire_api == "responses" and not o.requires_openai_auth


def test_a_responses_owner_needs_the_relay_key(cfg, tmp_path):
    settings = _settings(cfg, tmp_path)
    _owner_file(settings.dir)
    settings.relay_key_file.unlink()
    owners = author_lanes.load_config(settings)
    assert owners.owners == () and "relay" in owners.problems[0]
    settings.relay_key_file.write_text(RELAY_KEY)
    os.chmod(settings.relay_key_file, 0o644)
    owners = author_lanes.load_config(settings)
    assert any("chmod 600" in p for p in owners.problems)


def test_an_owner_name_must_be_a_prefix(cfg, tmp_path):
    _owner_file(tmp_path / "author-lanes", name="L Klimek")
    owners = _load(tmp_path, cfg)
    assert owners.owners == () and "file name" in owners.problems[0]


def test_a_login_two_owners_claim_stays_with_the_first(cfg, tmp_path):
    d = tmp_path / "author-lanes"
    _owner_file(d, "a-owner")
    _owner_file(
        d,
        "b-owner",
        logins=["lklimek", "other"],
        kind="cliproxy",
        base_url="http://127.0.0.1:9",
        api_key="cpa_b",
        bearer_token=None,
        headers={},
    )
    owners = _load(tmp_path, cfg)
    assert owners.for_author("lklimek").name == "a-owner"
    assert owners.for_author("other").name == "b-owner"
    assert any("already belongs to a-owner" in p for p in owners.problems)


def test_a_disabled_owner_and_a_missing_directory_are_no_owners(cfg, tmp_path):
    assert _load(tmp_path, cfg) == author_lanes.Owners()
    _owner_file(tmp_path / "author-lanes", enabled=False)
    assert _load(tmp_path, cfg).owners == ()


def test_the_lane_environment_carries_each_kind_of_key(cfg, tmp_path):
    proxy = author_lanes.Owner(
        name="x",
        logins=frozenset({"x"}),
        kind="cliproxy",
        base_url="http://proxy",
        model_prefix="",
        path=Path("x.toml"),
        api_key="cpa_x",
    )
    env = dict(proxy.env())
    assert env["ANTHROPIC_API_KEY"] == env["ANTHROPIC_AUTH_TOKEN"] == "cpa_x"
    assert env["ANTHROPIC_BASE_URL"] == "http://proxy" and "ANTHROPIC_CUSTOM_HEADERS" not in env
    assert env["CLAUDE_CODE_MAX_RETRIES"] == author_lanes.MAX_RETRIES
    _owner_file(tmp_path / "author-lanes")
    (o,) = _load(tmp_path, cfg).owners
    env = dict(o.env())
    assert env["ANTHROPIC_BASE_URL"] == "http://127.0.0.1:8329"
    assert env["ANTHROPIC_API_KEY"] == RELAY_KEY
    assert env["ANTHROPIC_CUSTOM_HEADERS"].splitlines() == [
        f"X-Reviewsys-Owner-Authorization: Bearer {KEY}",
        f"X-Reviewsys-Hdr-x-openai-actor-authorization-Authorization: {HDR_VALUE}",
    ]
    assert set(o.secrets) == {KEY, RELAY_KEY, HDR_VALUE}


def test_the_relay_config_routes_each_owner_and_holds_no_owner_secret(cfg, tmp_path):
    settings = _settings(cfg, tmp_path)
    _owner_file(settings.dir, models={"gpt-6.2-sol": "gpt-5.5-codex"})
    owners = author_lanes.load_config(settings)
    path = author_lanes.write_relay_config(owners, settings)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    text = path.read_text()
    assert KEY not in text and HDR_VALUE not in text
    conf = json.loads(text.split("\n", 1)[1])  # JSON is YAML: the relay reads it as is
    assert conf["api-keys"] == [RELAY_KEY] and conf["force-model-prefix"] is True
    assert conf["request-log"] is False and (conf["host"], conf["port"]) == ("127.0.0.1", 8329)
    (entry,) = conf["codex-api-key"]
    assert entry["prefix"] == "lklimek"
    assert entry["base-url"] == "https://sub2api.manago.cloud/v1"
    assert entry["headers"] == {
        "Authorization": "$X-Reviewsys-Owner-Authorization",
        "x-openai-actor-authorization": "$X-Reviewsys-Hdr-x-openai-actor-authorization-Authorization",
    }
    assert entry["models"] == [{"name": "gpt-5.5-codex", "alias": "gpt-6.2-sol"}]
    assert entry["disable-cooling"] is True


def test_the_catalog_is_read_with_the_owners_token_and_headers(cfg, tmp_path, monkeypatch):
    _owner_file(tmp_path / "author-lanes")
    (o,) = _load(tmp_path, cfg).owners
    seen = {}

    class Answer:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return json.dumps({"data": [{"id": "gpt-6.2-sol"}, {"id": "gpt-6.2-astra"}]}).encode()

    def fake_urlopen(req, timeout):
        seen["url"] = req.full_url
        seen["headers"] = {k.lower(): v for k, v in req.header_items()}
        return Answer()

    monkeypatch.setattr(author_lanes.urllib.request, "urlopen", fake_urlopen)
    ids, why = author_lanes.catalog(o)
    assert ids == ["gpt-6.2-sol", "gpt-6.2-astra"] and why == ""
    assert seen["url"] == "https://sub2api.manago.cloud/v1/models"
    assert seen["headers"]["authorization"] == f"Bearer {KEY}"
    assert seen["headers"]["x-openai-actor-authorization"] == HDR_VALUE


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
    assert all(s.model.startswith("lklimek/") and s.pool == "author-lklimek" for s in gpt)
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
    assert not conn.execute("SELECT 1 FROM lanes WHERE model LIKE 'lklimek/%'").fetchone()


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
    lanes.dead_models = {"lklimek/gpt-6-astra", "lklimek/gpt-5.6-sol"}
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
    lanes.dead_models = {"lklimek/gpt-6-astra"}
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
        (
            LaneResult(exit_code=1, stdout="", stderr="", duration_s=1, subtype="error_max_turns"),
            False,
        ),
        (
            LaneResult(
                exit_code=1, stdout="", stderr="", duration_s=1, subtype="error_during_execution"
            ),
            True,
        ),
        (
            LaneResult(
                exit_code=1,
                stdout="",
                stderr="",
                duration_s=1,
                subtype="error_during_execution",
                result_text="API Error: 502 Bad Gateway",
            ),
            True,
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
    secrets = (KEY, RELAY_KEY, HDR_VALUE)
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


def _scheduled_run(cfg, conn):
    _pr(conn)
    with tx(conn):
        enqueue_head(conn, cfg, "dashpay/platform", 1, HEAD, Trigger.PRIORITY_REQUEST)
    (rid,) = schedule(conn, cfg, spawn=False)
    owner = author_lanes.owner_for_run(cfg, conn, "dashpay/platform", 1)
    assert owner is not None
    return rid, owner


def _spec(tmp_path, model="gpt-6-astra"):
    return LaneSpec(
        role="general",
        agent="phase2-reviewer",
        model=model,
        effort="high",
        prompt="review",
        cwd=tmp_path,
        add_dir=tmp_path,
        timeout_seconds=60,
        claude_bin="claude",
    )


def test_a_failed_correction_turn_reruns_the_whole_lane_on_the_shared_pool(owned, conn, tmp_path):
    """The owner's error in a correction turn never reaches the caller (whose quota check
    would pause the shared pool): the lane runs again on the shared pool."""
    rid, owner = _scheduled_run(owned, conn)
    calls = []

    def runner(spec, artifact_dir, worktree):
        calls.append(spec)
        if spec.pool == owner.pool:
            quota = LaneResult(
                exit_code=1,
                stdout="",
                stderr="",
                duration_s=1,
                result_text="API Error: 429 You exceeded your current quota",
            )
            return LaneResult(exit_code=0, stdout="{}", stderr="", duration_s=1, followups=[quota])
        return LaneResult(exit_code=0, stdout="{}", stderr="", duration_s=1)

    art = tmp_path / "art"
    art.mkdir()
    (art / "stdout.json").write_text("{}")
    routed = author_lanes.routed(runner, lambda: conn, owned, rid, owner, eligible=lambda: True)
    res = routed(_spec(tmp_path), art, tmp_path)
    assert [s.pool for s in calls] == [owner.pool, None]
    assert res.ok and not res.followups
    assert (art / author_lanes.OWN_ATTEMPT_DIR / "stdout.json").exists()
    assert author_lanes.down_until(conn, "lklimek")
    run = conn.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
    assert (run["own_key_lanes"], run["own_key_fallbacks"]) == (0, 1)
    assert not conn.execute("SELECT 1 FROM events WHERE kind='author_lanes.used'").fetchone()
    fell = conn.execute("SELECT detail FROM events WHERE kind='author_lanes.fallback'").fetchone()
    assert "429" in fell[0]


def test_a_model_the_endpoint_does_not_serve_is_the_recorded_fallback_reason(owned, conn, tmp_path):
    """Claude Code reports a model the endpoint lacks as a 404 with no "API Error" prefix and
    only its own diagnostic on stderr: the reason says HTTP 404 and why, not "exit 1"."""
    rid, owner = _scheduled_run(owned, conn)
    envelope = {
        "type": "result",
        "subtype": "success",
        "is_error": True,
        "api_error_status": 404,
        "result": "There's an issue with the selected model (lklimek/gpt-6-astra). "
        "It may not exist or you may not have access to it.",
    }
    missing = LaneResult(
        exit_code=1,
        stdout=json.dumps(envelope),
        stderr='[claude-code:unrecognized_model] {"model":"lklimek/gpt-6-astra"}\n',
        duration_s=1,
    )
    lane_mod._extract_result(missing)
    assert missing.api_error_status == 404 and not missing.api_error

    def runner(spec, artifact_dir, worktree):
        if spec.pool == owner.pool:
            return missing
        return LaneResult(exit_code=0, stdout="{}", stderr="", duration_s=1)

    routed = author_lanes.routed(runner, lambda: conn, owned, rid, owner, eligible=lambda: True)
    assert routed(_spec(tmp_path), tmp_path, tmp_path).ok
    fell = conn.execute("SELECT detail FROM events WHERE kind='author_lanes.fallback'").fetchone()
    assert "HTTP 404: There's an issue with the selected model" in fell[0]
    run = conn.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()
    assert run["own_key_fallback_reason"].startswith("HTTP 404: There's an issue")
    assert exporter.own_key(run)["fallback_reason"] == "HTTP 404 (model not served)"


@pytest.mark.parametrize(
    ("why", "shown"),
    [
        (
            "HTTP 404: There's an issue with the selected model (lklimek/x)",
            "HTTP 404 (model not served)",
        ),
        ("API Error: 401 Incorrect API key provided: sk-...wxyz", "HTTP 401 (key refused)"),
        ("API Error: 503 upstream sub2api.example at 10.0.0.1 down", "HTTP 503 (endpoint error)"),
        ("HTTP 418", "HTTP 418"),
        ("connect to http://127.0.0.1:8329 refused for ops@example.com", "endpoint error"),
        ("exit 1", "endpoint error"),
    ],
)
def test_the_public_fallback_reason_is_fixed_vocabulary(why, shown):
    assert author_lanes.public_reason(why) == shown


def test_a_public_export_never_quotes_the_endpoints_error(owned, conn, tmp_path):
    rid, _ = _scheduled_run(owned, conn)
    with tx(conn):
        privacy.record(conn, "dashpay/platform", False)
        conn.execute(
            "UPDATE runs SET status='done', finished_at=started_at, own_key_owner='lklimek', "
            "own_key_fallbacks=1, own_key_fallback_reason=? WHERE id=?",
            ("API Error: 401 bad key sk-...wxyz for ops@example.com at sub2api.example", rid),
        )
    day = conn.execute("SELECT substr(finished_at,1,10) FROM runs WHERE id=?", (rid,)).fetchone()[0]
    (row,) = exporter.build_day_runs(conn, [day])[day]
    assert row["own_key"]["fallback_reason"] == "HTTP 401 (key refused)"
    text = json.dumps(exporter.build_export(conn, owned), default=str) + json.dumps(row)
    assert not any(s in text for s in ("wxyz", "ops@example.com", "sub2api.example"))


@pytest.mark.parametrize(
    ("res", "why"),
    [
        (LaneResult(1, "", "", 1, result_text="API Error: 429 quota"), "API Error: 429 quota"),
        (LaneResult(1, "", "", 1, api_error_status=503), "HTTP 503"),
        (LaneResult(1, "", "relay down\n", 1), "relay down"),
        (LaneResult(1, "", "[claude-code:x] y\n", 1), "exit 1"),
    ],
)
def test_the_fallback_reason_is_the_best_error_claude_code_gave(res, why):
    assert author_lanes.failure_reason(res) == why


def test_a_rereview_of_a_head_whose_box_was_ticked_stays_on_the_shared_pool(owned, conn):
    _pr(conn)
    with tx(conn):
        enqueue_head(conn, owned, "dashpay/platform", 1, HEAD, Trigger.NORMAL_REQUEST)
        conn.execute("UPDATE heads SET priority=1, priority_box=1, status='done'")
    (head_id,) = conn.execute("SELECT id FROM heads").fetchone()
    assert author_lanes.box_ticked(conn, head_id)
    with tx(conn):
        got = enqueue_head(conn, owned, "dashpay/platform", 1, HEAD, Trigger.MANUAL)
    assert got == "requeued"
    assert not author_lanes.box_ticked(conn, head_id)


def test_an_owner_lane_counts_in_its_own_pool_and_hides_its_owner_in_a_private_run(
    owned, conn, tmp_path
):
    lane_dir = tmp_path / "run" / "attempts" / "phase2-general-x"
    lane_dir.mkdir(parents=True)
    (lane_dir / lanepool.LANE_STATE).write_text(
        json.dumps(
            {
                "state": "running",
                "since": "2026-12-11T00:00:00Z",
                "pool": "author-lklimek",
                "role": "general",
                "model": "lklimek/gpt-6-astra",
                "effort": "high",
            }
        )
    )
    from reviewsys.db import now_dt

    cfg = dataclasses.replace(owned, lane_pools={**owned.lane_pools, "author-lklimek": 3})
    live = exporter._live_lanes(str(tmp_path / "run"), tmp_path / "slots", now_dt())
    pools = {
        p["pool"]: p["running"]
        for p in exporter.build_lane_pools(conn, cfg, [{"live_lanes": live}])
    }
    assert (pools["author-lklimek"], pools["gpt"]) == (1, 0)
    private = exporter._private_run({"live_lanes": live})
    (lane,) = private["live_lanes"]
    assert (lane["pool"], lane["model"]) == ("gpt", "gpt-6-astra")
    assert "lklimek" not in json.dumps(private)


def test_a_saved_transcript_keeps_no_secret(tmp_path, monkeypatch):
    sid = "0b3c5f8e-3a7e-4d0c-9a59-6f3a8f1e2d10"
    projects = tmp_path / "projects"
    (projects / "slug" / sid / "subagents").mkdir(parents=True)
    line = json.dumps({"type": "user", "message": f"env says ANTHROPIC_API_KEY={KEY}"}) + "\n"
    (projects / "slug" / f"{sid}.jsonl").write_text(line)
    (projects / "slug" / sid / "subagents" / "a.jsonl").write_text(line)
    monkeypatch.setattr(lane_mod, "claude_projects_dir", lambda: projects)
    art = tmp_path / "art"
    art.mkdir()
    lane_mod.save_transcript(sid, art, (KEY,))
    for path in (art / lane_mod.TRANSCRIPT, art / lane_mod.SUBAGENT_TRANSCRIPTS / "a.jsonl.gz"):
        text = gzip.decompress(path.read_bytes()).decode()
        assert KEY not in text and lane_mod.REDACTED in text


class _Waiting:
    """A GPT lane of a priority-eligible run, gated by the real pool code while every shared
    gpt slot is taken by other runs; `tick` stands for the box being ticked."""

    def __init__(self, cfg, conn, tmp_path, inner=None):
        import threading

        from reviewsys.db import connect

        self.rid, owner = _scheduled_run(cfg, conn)
        self.slots = cfg.work_dir / "lane-slots"
        self.slots.mkdir(parents=True, exist_ok=True)
        n = lanepool.limit(conn, cfg, "gpt") or 1
        self.held = [lanepool._try_slots(self.slots, "gpt", range(i, i + 1)) for i in range(n)]
        self.tick = threading.Event()
        self.calls: list[str | None] = []
        local = threading.local()

        def conn_here():
            if not hasattr(local, "c"):
                local.c = connect(cfg.db_path)
            return local.c

        def ran(spec, artifact_dir, worktree):
            self.calls.append(spec.pool)
            return LaneResult(exit_code=0, stdout="", stderr="", duration_s=0, result_text="ok")

        gated = lanepool.gated(
            inner or ran,
            conn_here,
            cfg,
            run_stopped=lambda: False,
            queue="priority",
            run_id=self.rid,
        )
        self.routed = author_lanes.routed(
            gated, conn_here, cfg, self.rid, owner, eligible=self.tick.is_set
        )
        self.result: list[LaneResult] = []
        self.thread = threading.Thread(
            target=lambda: self.result.append(
                self.routed(_spec(tmp_path), tmp_path / "a", tmp_path)
            )
        )

    def start_and_wait_in_line(self):
        import time

        self.thread.start()
        deadline = time.monotonic() + 10
        while not lanepool.waiting_line(self.slots, "gpt"):
            assert time.monotonic() < deadline, "the lane never lined up"
            time.sleep(0.01)

    def free_shared_slots(self):
        for fd in self.held:
            if fd is not None:
                lanepool.release(fd)
        self.held = []

    def finish(self) -> LaneResult:
        self.thread.join(10)
        self.free_shared_slots()
        assert not self.thread.is_alive()
        (res,) = self.result
        return res


def test_a_gpt_lane_waiting_for_a_shared_slot_moves_to_the_owner_when_the_box_is_ticked(
    owned, conn, tmp_path, monkeypatch
):
    """tenderdash#1711/#1715: a normal review's Phase 2 GPT lane waits in the shared gpt line;
    the author ticks the box: it leaves the line and runs on the owner's endpoint."""
    monkeypatch.setattr(author_lanes, "REROUTE_SECONDS", 0.0)
    lane = _Waiting(owned, conn, tmp_path)
    lane.start_and_wait_in_line()
    lane.tick.set()
    res = lane.finish()
    assert res.ok and lane.calls == ["author-lklimek"]
    assert not lanepool.waiting_line(lane.slots, "gpt"), "its shared ticket is gone"
    (detail,) = conn.execute(
        "SELECT detail FROM events WHERE kind='author_lanes.promoted' AND run_id=?", (lane.rid,)
    ).fetchone()
    assert detail == "lklimek general: left the shared line for the owner's endpoint"
    run = conn.execute("SELECT * FROM runs WHERE id=?", (lane.rid,)).fetchone()
    assert (run["own_key_owner"], run["own_key_lanes"]) == ("lklimek", 1)


def test_a_waiting_lane_stays_in_the_shared_line_while_the_owner_cools_down(
    owned, conn, tmp_path, monkeypatch
):
    monkeypatch.setattr(author_lanes, "REROUTE_SECONDS", 0.0)
    lane = _Waiting(owned, conn, tmp_path)
    author_lanes._cool(conn, owned, "lklimek")
    lane.start_and_wait_in_line()
    lane.tick.set()
    import time

    time.sleep(0.2)  # many polls: it may not leave while the owner is down
    assert lane.thread.is_alive() and not lane.calls
    lane.free_shared_slots()
    res = lane.finish()
    assert res.ok and lane.calls == [None]
    assert not conn.execute("SELECT 1 FROM events WHERE kind='author_lanes.promoted'").fetchone()


def test_a_promoted_lane_the_owner_fails_reruns_on_the_shared_pool(
    owned, conn, tmp_path, monkeypatch
):
    monkeypatch.setattr(author_lanes, "REROUTE_SECONDS", 0.0)
    holder: list[_Waiting] = []

    def flaky(spec, artifact_dir, worktree):
        holder[0].calls.append(spec.pool)
        if spec.pool == "author-lklimek":
            holder[0].free_shared_slots()  # the shared pool has room by the time it falls back
            return LaneResult(
                exit_code=1, stdout="", stderr="", duration_s=0, result_text="API Error: 502 bad"
            )
        return LaneResult(exit_code=0, stdout="", stderr="", duration_s=0, result_text="ok")

    lane = _Waiting(owned, conn, tmp_path, inner=flaky)
    holder.append(lane)
    lane.start_and_wait_in_line()
    lane.tick.set()
    res = lane.finish()
    assert res.ok and lane.calls == ["author-lklimek", None]
    assert author_lanes.down_until(conn, "lklimek") is not None


def test_a_gpt_lane_already_running_on_the_shared_pool_is_left_alone(
    owned, conn, tmp_path, monkeypatch
):
    """A box ticked while the lane runs moves nothing: it finishes in its shared slot."""
    monkeypatch.setattr(author_lanes, "REROUTE_SECONDS", 0.0)
    holder: list[_Waiting] = []

    def running(spec, artifact_dir, worktree):
        import time

        holder[0].calls.append(spec.pool)
        holder[0].tick.set()  # ticked mid-lane
        time.sleep(0.1)
        return LaneResult(exit_code=0, stdout="", stderr="", duration_s=0, result_text="ok")

    lane = _Waiting(owned, conn, tmp_path, inner=running)
    holder.append(lane)
    lane.free_shared_slots()  # a shared slot is free: the lane starts at once
    lane.thread.start()
    res = lane.finish()
    assert res.ok and lane.calls == [None]
    assert not conn.execute("SELECT 1 FROM events WHERE kind='author_lanes.promoted'").fetchone()


def _gated(cfg, conn, inner, *, stopped=lambda: False):
    return lanepool.gated(inner, lambda: conn, cfg, run_stopped=stopped, queue="priority", run_id=1)


def test_a_lane_stopped_as_it_would_leave_the_line_comes_back_cancelled(owned, conn, tmp_path):
    """A run cancelled while its waiting lane is being moved: the lane is stopped, not moved."""
    slots = owned.work_dir / "lane-slots"
    slots.mkdir(parents=True, exist_ok=True)
    n = lanepool.limit(conn, owned, "gpt") or 1
    held = [lanepool._try_slots(slots, "gpt", range(i, i + 1)) for i in range(n)]
    calls = iter((False,))  # not stopped when the lane asks to leave, stopped right after

    try:
        spec = dataclasses.replace(_spec(tmp_path), leave_line=lambda: True)
        res = _gated(
            owned,
            conn,
            lambda *_: pytest.fail("never runs"),
            stopped=lambda: next(calls, True),
        )(spec, tmp_path / "a", tmp_path)
    finally:
        for fd in held:
            if fd is not None:
                lanepool.release(fd)
    assert res.cancelled and not res.left_line and not res.started


def test_leave_line_is_never_asked_once_the_lane_has_its_slot(owned, conn, tmp_path):
    asked: list[bool] = []

    def leave() -> bool:
        asked.append(True)
        return True

    spec = dataclasses.replace(_spec(tmp_path), leave_line=leave)
    ok = LaneResult(exit_code=0, stdout="", stderr="", duration_s=0, result_text="ok")
    res = _gated(owned, conn, lambda *_: ok)(spec, tmp_path / "a", tmp_path)
    assert res.ok and res.started and not asked
