"""The backport tracker's view of a backport PR, as review evidence (dashpay/dash#8260)."""

import json
import os
import time

from reviewsys import prompts, tracker, worker

# the tracker's own words for dashpay/dash#8260's bitcoin#26008 (data/map.json, 2026-11-29)
PARTIAL = (
    "bitcoin/bitcoin#27920 — remaining commits 1d207e3931 (wallet: do not allow loading "
    "descriptor with an invalid ID), 6a9510d2da (always use apostrophe for spkm descriptor ID) "
    "and 5df988b534 (test coverage); Dash has only 97a965d98f via dashpay/dash#6240"
)
MAP = {
    "generated_at": "2026-11-29T17:33:04Z",
    "nodes": [
        {
            "repo": "bitcoin/bitcoin",
            "number": 26008,
            "status": "done",
            "sheet_status": "Done (Merged to dashpay)",
            "reason": "merged in dashpay/dash#8260",
            "batch": {"dash_pr": 8260},
        },
        {
            "repo": "bitcoin/bitcoin",
            "number": 27920,
            "status": "done",
            "sheet_status": "",
            "reason": "backport marker already on develop",
            "batch": None,
        },
        {
            "repo": "bitcoin/bitcoin",
            "number": 25970,
            "status": "skipped",
            "sheet_status": "DNM (Did Not Merge)",
            "reason": "sheet: DNM (Did Not Merge)",
        },
        {"repo": "bitcoin-core/gui", "number": 26008, "status": "skipped"},
    ],
    "edges": [
        {"from": 26008, "to": 27920, "kind": "adapt", "evidence": PARTIAL},
        {"from": 26008, "to": 27920, "kind": "file", "evidence": "touches walletdb.cpp"},
        {"from": 26008, "to": 25970, "kind": "adapt", "evidence": "headers sync"},
        {"from": 29471, "to": 24914, "kind": "adapt", "evidence": "x"},
    ],
}
TITLE = "backport: bitcoin#26008, bitcoin#29471, bitcoin#26762"


def test_mentioned_reads_upstream_refs_only():
    text = (
        f"{TITLE}\nsee https://github.com/bitcoin/bitcoin/pull/27920 and "
        "bitcoin/bitcoin#26008 again; supersedes dashpay/dash#8199, gui#119"
    )
    assert tracker.mentioned(text) == [26008, 29471, 26762, 27920]


def test_the_partial_and_dnm_prerequisites_reach_the_evidence():
    ev = tracker.evidence(MAP, TITLE, "u")
    assert ev is not None and ev["source"] == "u"
    [pr26008, pr29471, pr26762] = ev["prs"]
    assert pr26008["status"] == "done" and pr26008["dash_pr"] == "dashpay/dash#8260"
    [p27920, p25970] = pr26008["prerequisites"]  # one entry per upstream PR
    assert p27920["pr"] == "bitcoin#27920" and "Dash has only 97a965d98f" in p27920["note"]
    assert "touches walletdb.cpp" in p27920["note"]  # every edge's note is kept
    assert "dnm" not in p27920
    assert p25970["dnm"] is True and p25970["status"] == "skipped"
    assert pr29471["prerequisites"][0]["status"] == "not in the tracker"
    assert pr26762 == {"pr": "bitcoin#26762", "status": "not in the tracker"}
    assert tracker.evidence(MAP, "fix: no upstream here", "u") is None


def test_batch_titles_and_commit_subjects_name_every_upstream_pr():
    """Opus review: Dash's batch titles name one PR per bitcoin# and the rest bare."""
    title = "backport: bitcoin#29251, #29254, #29327, partial #29228 (dashpay/dash#8199)"
    assert tracker.mentioned(title) == [29251, 29254, 29327, 29228]
    subjects = "Merge bitcoin/bitcoin#26008: wallet: cache IsMine\nfix: #12 is a local issue"
    assert tracker.mentioned(subjects) == [26008]
    assert tracker.mentioned("see https://github.com/bitcoin/bitcoin/issues/99") == []
    # a bare number elsewhere on the line is not an upstream PR
    assert tracker.mentioned("Backports bitcoin#26008. Closes #8100") == [26008]
    assert tracker.mentioned("Merge bitcoin/bitcoin#26008: wallet: x (#1234)") == [26008]
    assert tracker.mentioned("bitcoin#1 and #2, finish #3") == [1, 2, 3]


def test_the_map_is_cached_and_a_failed_fetch_falls_back(tmp_path):
    src = tmp_path / "map.json"
    src.write_text(json.dumps(MAP))
    cache = tracker.cache_path(tmp_path / "cache", src.as_uri())
    assert cache != tracker.cache_path(tmp_path / "cache", "https://other/map.json")
    assert tracker.load(src.as_uri(), cache)["generated_at"] == MAP["generated_at"]
    assert cache.exists()
    src.unlink()  # the source is gone: a fresh cache answers, then a stale one
    assert tracker.load(src.as_uri(), cache) is not None
    old = cache.stat().st_mtime - 2 * tracker.CACHE_S
    os.utime(cache, (old, old))
    assert tracker.load(src.as_uri(), cache)["nodes"]
    assert tracker.load(src.as_uri(), tmp_path / "none.json") is None
    # a stale copy that answered for a dead source is good for another hour (no refetch storm)
    assert time.time() - cache.stat().st_mtime < 60


def test_a_bad_payload_never_replaces_the_good_copy(tmp_path):
    src = tmp_path / "map.json"
    src.write_text(json.dumps(MAP))
    cache = tracker.cache_path(tmp_path / "cache", src.as_uri())
    tracker.load(src.as_uri(), cache)
    old = cache.stat().st_mtime - 2 * tracker.CACHE_S
    os.utime(cache, (old, old))
    src.write_text("[1, 2]")  # valid JSON, not a map
    assert tracker.load(src.as_uri(), cache)["nodes"]
    assert json.loads(cache.read_text())["nodes"]
    assert tracker.load("ftp://x/map.json", tmp_path / "x.json") is None


def test_the_thread_lane_judges_a_backport_with_the_tracker(cfg, skills_dir):
    (skills_dir / "prompts" / "v12" / "thread.md").write_text("{static_review}\n{issues}\n")
    text = prompts.thread_prompt(
        cfg,
        repo="dashpay/dash",
        number=8260,
        head_sha="a" * 40,
        meta={"title": TITLE},
        issues=[{"finding_hash": "abc"}],
        linked_commits="",
        evidence={"backport_tracker": tracker.evidence(MAP, TITLE, "u")},
        standing_verdict=None,
        same_sha=False,
        structured=False,
    )
    assert "## Backport tracker" in text and "Dash has only 97a965d98f" in text
    assert "not a missing hunk, never blocking" in text


def test_a_replay_sees_the_tracker_production_saw():
    from types import SimpleNamespace

    from reviewsys import replay

    assert "backport_tracker" in replay.REPLAYED_EVIDENCE
    ctx = SimpleNamespace(evidence={}, is_audit=False)
    ev = tracker.evidence(MAP, TITLE, "u")
    worker._replayed_context(ctx, {"backport_tracker": ev})
    assert ctx.evidence["backport_tracker"] == ev


def test_the_note_tells_the_reviewer_not_to_ask_for_dnm_or_partial_prerequisites():
    notes = prompts.context_notes({"backport_tracker": {"prs": []}})
    assert "never ask for it, as a prerequisite or otherwise" in notes
    assert "the rest is not owed by this pull request" in notes
    assert "only not planned by the tracker" in notes  # skipped is no DNM
    assert "the PR's base plus the pull request's own earlier commits" in notes
    assert "names that upstream PR among the ones it lands owes it" in notes
    assert "or one that only adds lines, is still owed" in notes
    assert "that the claim is inaccurate" in notes
    assert "a 'restore owed' section, say) neither makes it owed" in notes
    assert "unless this pull request lands them" in notes
    assert "1d207e3931" not in notes  # no #8260 anchor in the general rule
    assert "not a missing hunk, never blocking" in notes
    assert "git log -S" in notes
    assert prompts.BACKPORT_TRACKER_NOTE not in prompts.context_notes({})


def test_the_confirmation_lane_judges_a_backport_blocker_with_the_tracker(cfg):
    """dashpay/dash#8260 replay (2026-11-29): the late-blocker confirmation lane, which had no
    tracker, confirmed the #27920 check as a missing #26008 hunk."""
    ev = tracker.evidence(MAP, TITLE, "u")
    text = prompts.confirmation_prompt(
        cfg,
        repo="dashpay/dash",
        number=8260,
        head_sha="a" * 40,
        meta={"title": TITLE, "body": ""},
        coverage_from="b" * 40,
        reported=[{"id": "c1", "title": "x"}],
        tracker=ev,
    )
    assert "## Backport tracker" in text and "Dash has only 97a965d98f" in text
    assert "never blocking" in text
    assert "## Backport tracker" not in prompts.confirmation_prompt(
        cfg,
        repo="dashpay/dash",
        number=8260,
        head_sha="a" * 40,
        meta={"title": TITLE, "body": ""},
        coverage_from="b" * 40,
        reported=[{"id": "c1", "title": "x"}],
    )


def test_the_remaining_commits_note_survives_when_its_edge_comes_last():
    edges = list(reversed(MAP["edges"]))  # the `file` edge before the `adapt` one
    ev = tracker.evidence({**MAP, "edges": edges}, TITLE, "u")
    [p27920] = [p for p in ev["prs"][0]["prerequisites"] if p["pr"] == "bitcoin#27920"]
    note = p27920["note"]
    assert "Dash has only 97a965d98f" in note
