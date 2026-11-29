"""A missing test never blocks on its own, and an unnatural one is not asked for.

Regression case: dashpay/dash#8269, finding c28cd61bf9c2 (review comment 4724176399). A
performance commit made assumevalid skip the asset-unlock signature check; the final verifier
posted a blocker asking for a test that the `check_sigs=false` path accepts a bad signature.
The maintainer refused: the only way to run it is to force the chain to accept a malformed
block under assumevalid, and optimizations are not tested like that."""

from __future__ import annotations

import pytest

from reviewsys import converse, prompts
from reviewsys.contract import parse_verifier_output
from reviewsys.db import tx
from reviewsys.models import RunStatus
from tests.test_late import (
    _round,
    statuses,  # noqa: F401  (fixture)
)
from tests.test_v11_prompts import v11_prompts
from tests.test_worker_e2e import _blocking, _run, _verifier, fake_git  # noqa: F401

DASH_8269 = {
    "file": "src/evo/assetlocktx.cpp",
    "line_start": 147,
    "line_end": 147,
    "severity": "blocking",
    "confidence": 0.9,
    "category": "test-coverage",
    "title": "No regression test verifies that assumevalid skips only the withdrawal signature check",
    "impact": "For nodes syncing below a buried assumevalid block, CI would not catch a regression "
    "that restores the BLS verification cost or skips the quorum-recency or height-window checks "
    "along with it.",
    "body": "Add a focused test of the chain-aware validation path that shows an otherwise valid "
    "withdrawal with an incorrect quorum signature is rejected with checks on and accepted with "
    "checks off.",
}


def _parse(findings):
    raw = {**_verifier(findings), "review_phase": "final"}
    return parse_verifier_output(raw, expected_phase="final", expected_coderabbit_ids=[])


def test_the_dash_8269_test_request_is_published_as_a_suggestion():
    out = _parse([DASH_8269, _blocking()])
    test_req, bug = out.findings
    assert test_req.hash == "c28cd61bf9c2"  # the posted marker: severity is not in the hash
    assert test_req.severity == "suggestion"
    assert bug.severity == "blocking"
    assert out.blocker_count == 1
    assert out.normalized == [
        f"test-coverage finding {DASH_8269['title']!r} blocking -> suggestion"
    ]


def test_a_review_whose_only_blocker_is_a_test_request_does_not_request_changes(
    cfg, conn, gh, lanes
):
    lanes.reviewer["default"] = {"summary": "ok", "findings": [], "out_of_scope_findings": []}
    lanes.verifier["preliminary"] = _verifier([DASH_8269])
    lanes.verifier["final"] = _verifier([DASH_8269])
    _rid, status = _run(cfg, conn, gh, lanes)
    assert status == RunStatus.DONE
    assert gh.posted_reviews[-1]["event"] != "REQUEST_CHANGES"


@pytest.mark.usefixtures("statuses")
def test_a_test_request_posted_as_a_blocker_before_the_rule_no_longer_holds_the_verdict(
    cfg, conn, gh, lanes
):
    """The dash#8269 thread itself was posted as blocking. Prior findings load with the cap,
    so a later round neither carries it as a blocker nor withholds approval over a dispute or
    re-adds it over an untracked deferral (all read the prior's severity)."""
    lanes.reviewer["default"] = {"summary": "ok", "findings": [], "out_of_scope_findings": []}
    lanes.verifier["preliminary"] = _verifier([])
    lanes.verifier["final"] = _verifier([DASH_8269])
    _run(cfg, conn, gh, lanes)
    with tx(conn):  # as the old pipeline recorded it
        conn.execute(
            "UPDATE findings SET severity='blocking' WHERE hash='c28cd61bf9c2' AND stage='posted'"
        )
    lanes.calls.clear()
    recon = [{"finding_hash": "c28cd61bf9c2", "status": "STILL_VALID", "reason": "still"}]
    carried = {**DASH_8269, "finding_hash": "c28cd61bf9c2"}
    _round(cfg, conn, gh, lanes, "c" * 40, [carried], recon)
    # the reviewers' prior checklist (verifier prompts also quote the reviewers' raw output)
    shown = [
        c.prompt
        for c in lanes.calls
        if c.prompt.startswith("# Code Review Agent") and "c28cd61bf9c2" in c.prompt
    ]
    assert shown and all('"severity": "blocking"' not in p for p in shown)
    assert all('"severity": "suggestion"' in p for p in shown)
    assert gh.posted_reviews[-1]["event"] != "REQUEST_CHANGES"


def test_every_lane_that_sets_severity_is_told_the_rule(cfg):
    rule = prompts.TEST_REQUESTS
    assert "never `blocking` on its own" in rule
    assert "assumevalid" in rule and "performance optimization" in rule
    rendered = {
        k: v
        for k, v in v11_prompts(prompts, cfg).items()
        if k.split("-")[0] in {"reviewer", "verifier"}
    }
    rendered["confirmation"] = prompts.confirmation_prompt(
        cfg,
        repo="dashpay/dash",
        number=8269,
        head_sha="a" * 40,
        meta={"title": "t", "body": "b"},
        coverage_from="b" * 40,
        reported=[],
    )
    rendered["converse"] = converse.prompt(
        repo="dashpay/dash",
        number=8269,
        head_sha="a" * 40,
        meta={},
        project_skill="",
        review_skill="",
        threads={},
        fetched_commits=[],
        unfetched_commits=[],
        standing_verdict=None,
        evidence={},
    )
    for name, text in rendered.items():
        assert rule in text, name
    assert "`invalid` when the test it asks for" in rendered["confirmation"]
    assert "WITHDRAW the finding" in rendered["converse"]
