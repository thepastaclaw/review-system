"""The backport tracker's view of a backport PR, as review evidence (dashpay/dash#8260)."""

import json
import os

from reviewsys import prompts, tracker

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
    assert "dnm" not in p27920
    assert p25970["dnm"] is True and p25970["status"] == "skipped"
    assert pr29471["prerequisites"][0]["status"] == "not in the tracker"
    assert pr26762 == {"pr": "bitcoin#26762", "status": "not in the tracker"}
    assert tracker.evidence(MAP, "fix: no upstream here", "u") is None


def test_the_map_is_cached_and_a_failed_fetch_falls_back(tmp_path):
    src = tmp_path / "map.json"
    src.write_text(json.dumps(MAP))
    cache = tmp_path / "cache" / "map.json"
    assert tracker.load(src.as_uri(), cache)["generated_at"] == MAP["generated_at"]
    assert cache.exists()
    src.unlink()  # the source is gone: a fresh cache answers, then a stale one
    assert tracker.load(src.as_uri(), cache) is not None
    old = cache.stat().st_mtime - 2 * tracker.CACHE_S
    os.utime(cache, (old, old))
    assert tracker.load(src.as_uri(), cache)["nodes"]
    assert tracker.load(src.as_uri(), tmp_path / "none.json") is None


def test_the_note_tells_the_reviewer_not_to_ask_for_dnm_or_partial_prerequisites():
    notes = prompts.context_notes({"backport_tracker": {"prs": []}})
    assert "never ask for it, as a prerequisite or otherwise" in notes
    assert "deliberate partial backport" in notes
    assert "not a missing hunk and never blocking" in notes
    assert "git log -S" in notes
    assert prompts.BACKPORT_TRACKER_NOTE not in prompts.context_notes({})
