import pytest

from reviewsys.contract import Finding, VerifierOutput
from reviewsys.dedupe import (
    ExistingComment,
    collapse_same_root,
    find_duplicate,
    has_same_root_duplicates,
    thread_has_resolution_reply,
)
from reviewsys.publish import Provenance, ReviewModel, comment_body, map_comment, parse_diff, render


def f(title: str, **kw) -> Finding:
    d = {
        "file": "src/a.rs",
        "body": "body",
        "severity": "suggestion",
        "category": "bug",
        "line_start": 10,
        "line_end": 12,
    }
    d.update(kw)
    return Finding(title=title, **d)


def test_collapse_same_root_by_carry_forward_token():
    a = f("Null header (prior-2)", severity="nitpick")
    b = f(
        "Header can be null, see prior-2 discussion", severity="blocking", body="longer body here"
    )
    kept, collapsed = collapse_same_root([a, b])
    assert [k.title for k in kept] == [b.title]  # loudest wins
    assert collapsed[0].action == "deduped_same_batch_root"
    assert not has_same_root_duplicates(kept)


def test_distinct_findings_on_same_line_stay_distinct():
    kept, collapsed = collapse_same_root([f("Missing bounds check"), f("Off-by-one in loop")])
    assert len(kept) == 2 and not collapsed


def test_find_duplicate_by_hash_then_fuzzy():
    x = f("Fee estimation omits drainage costs")
    rec = ExistingComment.from_github(
        {
            "id": 1,
            "node_id": "n",
            "path": "src/a.rs",
            "line": 12,
            "html_url": "u",
            "body": f"<!-- thepastaclaw-review v1 finding={x.hash} dedupe=zz -->\n**🟡 Suggestion: {x.title}**\n\nbody",
        }
    )
    assert find_duplicate(x, [rec])[1] == "finding_hash"
    y = f("Fee estimation omits the drainage costs entirely")
    rec2 = ExistingComment.from_github(
        {
            "id": 2,
            "node_id": "n",
            "path": "src/a.rs",
            "line": 12,
            "body": "**🟡 Suggestion: Fee estimation omits drainage costs**\n\nbody",
        }
    )
    assert find_duplicate(y, [rec2])[1] == "same_line_similar_text"
    z = f("Completely unrelated thing about docs")
    assert find_duplicate(z, [rec, rec2]) == (None, None)


def test_dedupe_against_github_reuses_one_existing_root_per_head(monkeypatch):
    """Fuzzy aliases in one verifier result must not create multiple replies."""
    from reviewsys import publish as pub

    head = "a" * 40
    existing = {
        "id": 100,
        "node_id": "PRRC_root",
        "path": "src/a.rs",
        "line": 12,
        "html_url": "https://github.example/comment/100",
        "user": {"login": "thepastaclaw"},
        "body": "<!-- thepastaclaw-review v1 finding=old dedupe=old -->\n**🟡 Suggestion: Fee estimation omits drainage costs**\n\nold body",
    }
    thread = {"isResolved": True, "comments": {"nodes": []}}
    replies = []
    monkeypatch.setattr(pub.github, "inline_comments", lambda *args: [existing])
    monkeypatch.setattr(pub.github, "thread_for_comment", lambda *args: thread)
    monkeypatch.setattr(pub.github, "post_reply", lambda *args: replies.append(args[-1]))

    first = f("Fee estimation omits drainage costs", body="body one")
    second = f("Fee estimation omits drainage costs entirely", body="body two")
    kept, suppressed = pub.dedupe_against_github(
        None, "dashpay/dash", 1, head, [first, second], "thepastaclaw", dry_run=False
    )

    assert not kept
    assert len(replies) == 1
    assert "thread-reuse v1" in replies[0]
    assert [s.action for s in suppressed] == [
        "replied_to_resolved_thread",
        "deduped_same_batch_existing_thread",
    ]


def test_no_reuse_note_on_a_resolved_thread_whose_human_reply_awaits_an_answer(monkeypatch):
    """The reply is answered on its own; a reuse note would be a second comment and, posted
    after a reply the run never read, would bury it under a newer bot comment."""
    from reviewsys import publish as pub

    existing = {
        "id": 100,
        "node_id": "PRRC_root",
        "path": "src/a.rs",
        "line": 12,
        "html_url": "https://github.example/comment/100",
        "user": {"login": "thepastaclaw"},
        "body": "<!-- thepastaclaw-review v1 finding=old dedupe=old -->\n**🟡 Suggestion: Fee estimation omits drainage costs**\n\nold body",
    }
    nodes = [
        {"body": existing["body"], "author": {"login": "thepastaclaw"}},
        {"body": "Deferred. Please file a tracking issue.", "author": {"login": "QuantumExplorer"}},
    ]
    replies = []
    monkeypatch.setattr(pub.github, "inline_comments", lambda *args: [existing])
    monkeypatch.setattr(
        pub.github,
        "thread_for_comment",
        lambda *args: {"isResolved": True, "comments": {"nodes": nodes}},
    )
    monkeypatch.setattr(pub.github, "post_reply", lambda *args: replies.append(args[-1]))
    kept, suppressed = pub.dedupe_against_github(
        None,
        "dashpay/platform",
        1,
        "a" * 40,
        [f("Fee estimation omits drainage costs")],
        "thepastaclaw",
        dry_run=False,
    )
    assert not kept and not replies
    assert [s.action for s in suppressed] == ["deduped_existing_resolved_thread"]


def test_reintroduction_bypasses_the_withdrawn_root_only_until_it_has_its_own(monkeypatch):
    """A reworded reintroduction of settled `old` skips fuzzy dedupe onto the withdrawn root,
    but once its own comment is up (an earlier head) it carries onto that one."""
    from reviewsys import publish as pub

    def comment(cid, h, title):
        return {
            "id": cid,
            "node_id": f"PRRC_{cid}",
            "path": "src/a.rs",
            "line": 12,
            "html_url": f"https://github.example/comment/{cid}",
            "user": {"login": "thepastaclaw"},
            "body": f"<!-- thepastaclaw-review v1 finding={h} dedupe=x -->\n"
            f"**🟡 Suggestion: {title}**\n\nbody",
        }

    back = f(
        "Fee estimation omits drainage costs again", extra={"reintroduced_finding_hash": "0ddba11"}
    )
    inline = [comment(100, "0ddba11", "Fee estimation omits drainage costs")]
    monkeypatch.setattr(pub.github, "inline_comments", lambda *args: inline)
    monkeypatch.setattr(
        pub.github, "thread_for_comment", lambda *args: {"isResolved": False, "comments": {}}
    )
    monkeypatch.setattr(pub.github, "post_reply", lambda *args: None)

    def run():
        return pub.dedupe_against_github(
            None,
            "dashpay/dash",
            1,
            "a" * 40,
            [back],
            "thepastaclaw",
            dry_run=True,
            settled_hashes={"0ddba11"},
        )

    assert run()[0] == [back]
    inline.append(comment(200, back.hash, back.title))
    kept, suppressed = run()
    assert not kept and suppressed[0].comment_id == "200"


def test_resolution_reply_detection():
    t = {
        "comments": {
            "nodes": [{"author": {"login": "QuantumExplorer"}, "body": "Fixed in 614a123."}]
        }
    }
    assert thread_has_resolution_reply(t, "thepastaclaw")
    neg = {
        "comments": {"nodes": [{"author": {"login": "q"}, "body": "This isn't fixed in code yet."}]}
    }
    assert not thread_has_resolution_reply(neg, "thepastaclaw")
    own = {"comments": {"nodes": [{"author": {"login": "thepastaclaw"}, "body": "Fixed in abc."}]}}
    assert not thread_has_resolution_reply(own, "thepastaclaw")


DIFF = """diff --git a/src/a.rs b/src/a.rs
index 1..2 100644
--- a/src/a.rs
+++ b/src/a.rs
@@ -5,4 +5,6 @@
 a
+b
+c
 d
@@ -40,2 +42,3 @@
 x
+y
diff --git a/old.rs b/new.rs
rename from old.rs
rename to new.rs
--- a/old.rs
+++ b/new.rs
@@ -1 +1,2 @@
+z
"""


def test_parse_diff_and_map_comment():
    parsed = parse_diff(DIFF)
    assert parsed["src/a.rs"][0] == {"new_start": 5, "new_count": 6, "new_end": 10}
    assert parsed["old.rs"] is parsed["new.rs"]
    c = map_comment(f("T", line_start=6, line_end=8), parsed)
    assert c and c["line"] == 8 and c["start_line"] == 6 and c["path"] == "src/a.rs"
    assert map_comment(f("T", line_start=20, line_end=20), parsed) is None
    clamped = map_comment(f("T", line_start=1, line_end=8), parsed)
    assert clamped and clamped["start_line"] == 5


def test_comment_body_markers_are_legacy_compatible():
    x = f("Title here", suggestion="let x = 1;", source="phase1:general")
    body = comment_body(x)
    assert body.startswith(
        f"<!-- thepastaclaw-review v1 finding={x.hash} dedupe={x.dedupe_key} -->"
    )
    assert "**🟡 Suggestion: Title here**" in body and "```suggestion\nlet x = 1;\n```" in body
    assert "<sub>source: phase1:general</sub>" in body


def _model(phase: str, findings: list[Finding]) -> ReviewModel:
    v = VerifierOutput(
        summary="Solid PR.\nSource: bogus line that must be stripped\nOne concern remains.",
        review_action="COMMENT",
        findings=findings,
        dropped=[],
        out_of_scope=[{"title": "Refactor X", "body": "pre-existing"}],
        coderabbit_reactions=[],
        prerequisite_adjudications=[],
        adjudication_complete=True,
        review_phase=phase,
        raw={},
    )
    prov = Provenance(
        reviewers=[
            {
                "model": "glm-5.3-flash",
                "agent": "phase1-reviewer",
                "role": "general",
                "status": "completed",
                "phase": "phase1",
            }
        ],
        verifier={"model": "gpt-5.6-sol", "agent": "sol-verifier", "role": "verifier"},
        policy_fingerprint="3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f",
    )
    return ReviewModel(
        repo="dashpay/platform",
        number=1,
        head_sha="a" * 40,
        phase=phase,
        verified=v,
        provenance=prov,
        kept=findings,
        skipped=[],
        suppressed=[],
        comments=[],
    )


def test_render_preliminary_body_golden():
    m = _model("preliminary", [f("Fee estimation omits drainage costs", severity="blocking")])
    body = render(m)
    assert body.splitlines()[0] == "<!-- thepastaclaw-review v1 -->"
    assert (
        body.splitlines()[1]
        == "<!-- thepastaclaw-review-phase v1 phase=preliminary sha="
        + "a" * 40
        + " policy=3f3f3f3f3f3f3f3f -->"
    )
    assert "## Preliminary review — Phase 1 blocker gate" in body
    assert body.count("Source: ") == 1, "exactly one Source line"
    assert "bogus line" not in body
    assert (
        "Source: reviewer 1: `glm-5.3-flash` (agent: `phase1-reviewer`, role: `general`); final verifier: `gpt-5.6-sol` (agent: `sol-verifier`, role: `verifier`)"
        in body
    )
    assert "🔴 1 blocking" in body
    assert "Phase 2 reviewers: **not run (deferred by blocker gate)**" in body
    assert "🤖 Prompt for all review comments with AI agents" in body
    assert "- [BLOCKING] src/a.rs:10-12: Fee estimation omits drainage costs" in body
    assert "Out-of-scope follow-up suggestions (1)" in body
    for word in ("Codex", "Sonnet", "Opus"):
        assert word not in body
    # what the developer needs comes first; provenance is collapsed below it
    lines = body.splitlines()
    assert lines.index("🔴 1 blocking") < lines.index("<summary>Review provenance</summary>")
    prov = body.index("<summary>Review provenance</summary>")
    assert body.index("Source: reviewer 1") > prov and body.index("- Phase 1 reviewers:") > prov


def test_render_lists_unmapped_findings_in_full():
    blocker = f(
        "Recheck transition ownership",
        severity="blocking",
        file="App/Sync Monitor/Monitor.swift",
        line_start=558,
        line_end=562,
        body="The `.idle` check only protects the decision to enqueue.",
        suggestion="guard state.phase == .idle else { return }",
        source="`gemini-3.8-flash-high` (phase1-reviewer: general)",
    )
    m = _model("preliminary", [])
    m.skipped = [blocker]
    body = render(m)
    assert "### 1 finding(s) not shown inline (the PR's diff has no line to anchor them on)" in body
    assert "**🔴 Blocking: Recheck transition ownership**" in body
    assert "`App/Sync Monitor/Monitor.swift:558-562`" in body
    assert "The `.idle` check only protects the decision to enqueue." in body
    assert "```suggestion\nguard state.phase == .idle else { return }\n```" in body
    assert "omitted" not in body
    # the full finding precedes the collapsed provenance
    assert body.index("Recheck transition ownership") < body.index(
        "<summary>Review provenance</summary>"
    )


def test_parse_diff_strips_git_tab_after_paths_with_spaces():
    diff = (
        "diff --git a/App/Sync Monitor/Monitor.swift b/App/Sync Monitor/Monitor.swift\n"
        "--- a/App/Sync Monitor/Monitor.swift\t\n"
        "+++ b/App/Sync Monitor/Monitor.swift\t\n"
        "@@ -533,9 +533,35 @@ extension Monitor {\n"
    )
    parsed = parse_diff(diff)
    assert list(parsed) == ["App/Sync Monitor/Monitor.swift"]
    assert map_comment(
        f("T", file="App/Sync Monitor/Monitor.swift", line_start=558, line_end=562), parsed
    )


def test_render_final_no_findings_is_approve_when_requested():
    m = _model("final", [])
    m.verified.review_action = "APPROVE"
    assert m.canonical_event == "APPROVE"
    body = render(m)
    assert "## Final validation — Phase 1 + Phase 2" in body
    assert "\U0001f534" not in body and "1 blocking" not in body


def _lane(phase, role, model, agent):
    return {"phase": phase, "role": role, "model": model, "agent": agent, "status": "completed"}


LANES = [
    _lane("phase1", "general", "glm-5.3-flash", "phase1-reviewer"),
    _lane("phase1", "security-auditor", "glm-5.3-flash", "phase1-reviewer"),
    _lane("phase2", "general", "gpt-6-astra", "phase2-reviewer"),
    _lane("phase2", "security-auditor", "gpt-6-astra", "phase2-reviewer"),
]


def _verified(*findings):
    return VerifierOutput(
        summary="s",
        review_action="COMMENT",
        findings=list(findings),
        dropped=[],
        out_of_scope=[],
        coderabbit_reactions=[],
        prerequisite_adjudications=[],
        adjudication_complete=True,
        review_phase="final",
        raw={},
    )


def test_attribute_sources_names_the_lane_that_raised_the_finding():
    from reviewsys.publish import attribute_sources

    a = f("Race in flush", source="['claude']")
    b = f("Missing bounds check", source="['claude', 'codex']")
    c = f("Retitled by verifier", source="['codex']")
    d = f("CodeRabbit agreed", source="['codex', 'coderabbit']")
    e = f("No label at all", source="unknown")
    lanes = {
        "phase1:general": [f("Missing bounds check"), f("CodeRabbit agreed"), f("No label at all")],
        "phase1:security-auditor": [f("Missing bounds check")],
        "phase2:general": [f("Race in flush")],
        "phase2:security-auditor": [f("Missing bounds check")],
    }
    attribute_sources(_verified(a, b, c, d, e), LANES, lanes)
    assert a.source == "`gpt-6-astra` (phase2-reviewer: general)"
    assert b.source == (
        "`glm-5.3-flash` (phase1-reviewer: general, security-auditor); "
        "`gpt-6-astra` (phase2-reviewer: security-auditor)"
    )
    # verifier retitled it: no hash match, so every lane of that phase is named
    assert c.source == "`glm-5.3-flash` (phase1-reviewer: general, security-auditor)"
    assert d.source == "`glm-5.3-flash` (phase1-reviewer: general); coderabbit"
    # no usable label: attributed by hash alone
    assert e.source == "`glm-5.3-flash` (phase1-reviewer: general)"


def test_attribute_sources_ignores_phases_that_did_not_run():
    from reviewsys.publish import attribute_sources

    x = f("Only phase 2 ran", source="['codex']")
    y = f("Nothing known", source="unknown")
    p2 = [r for r in LANES if r["phase"] == "phase2"]
    attribute_sources(_verified(x, y), p2, {"phase2:general": []})
    # `codex` names Phase 1, which never ran (backlog mode): nothing to name, label kept
    assert x.source == "['codex']"
    # nothing at all: every lane that ran
    assert y.source == "`gpt-6-astra` (phase2-reviewer: general, security-auditor)"
    assert (
        "<sub>source: `gpt-6-astra` (phase2-reviewer: general, security-auditor)</sub>"
        in comment_body(y)
    )


def test_attribute_sources_reads_phase_labels():
    from reviewsys.publish import attribute_sources

    a = f("Race in flush", source="['phase2']")
    b = f("Missing bounds check", source="['phase1', 'phase2', 'coderabbit']")
    lanes = {
        "phase1:general": [f("Missing bounds check")],
        "phase2:general": [f("Race in flush"), f("Missing bounds check")],
    }
    attribute_sources(_verified(a, b), LANES, lanes)
    assert a.source == "`gpt-6-astra` (phase2-reviewer: general)"
    assert b.source == (
        "`glm-5.3-flash` (phase1-reviewer: general); "
        "`gpt-6-astra` (phase2-reviewer: general); coderabbit"
    )


# ---- findings with no line of their own are anchored inline (knst, 2026-12-17) ----

_ANCHOR_DIFF = """diff --git a/src/a.cpp b/src/a.cpp
--- a/src/a.cpp
+++ b/src/a.cpp
@@ -10,3 +10,4 @@ ctx
 x
+y
 z
@@ -40,2 +41,3 @@ ctx
 p
+q
diff --git a/src/b.cpp b/src/b.cpp
--- a/src/b.cpp
+++ b/src/b.cpp
@@ -5,2 +5,3 @@ ctx
 k
+l
"""


def _f(file, title="A thing", line=None, suggestion=None):
    return Finding(
        file=file,
        title=title,
        body="Why it matters.",
        severity="suggestion",
        line_start=line,
        line_end=line,
        suggestion=suggestion,
        source="test",
    )


@pytest.mark.parametrize(
    ("finding", "files", "where", "about"),
    [
        # a commit's finding: the first file that commit touches the PR still shows
        (
            _f("<commit:abc1234>", line=1),
            ["docs/x.md", "src/b.cpp"],
            ("src/b.cpp", 5),
            "this commit's first change",
        ),
        # a commit nothing of which is left in the PR's diff: the PR's first change
        (_f("<commit:abc1234>", line=1), ["docs/x.md"], ("src/a.cpp", 10), "the PR's first change"),
        # not a PR commit (commit_files says None): the PR's first change
        (_f("<commit:fff0000>", line=1), None, ("src/a.cpp", 10), "the PR's first change"),
        # a line outside the diff of a file the PR changes: that file's first change
        (_f("src/b.cpp", line=90), [], ("src/b.cpp", 5), "outside this PR's diff"),
        # a file the PR does not touch (a missing change): the PR's first change
        (_f("src/c.cpp", line=3), [], ("src/a.cpp", 10), "which this PR does not change"),
        # the PR description, no file at all
        (_f(""), [], ("src/a.cpp", 10), "the PR as a whole"),
    ],
)
def test_a_finding_without_a_line_is_anchored_inline(finding, files, where, about):
    from reviewsys.publish import parse_diff, place_comment

    asked = []

    def commit_files(sha):
        asked.append(sha)
        return files

    c = place_comment(finding, parse_diff(_ANCHOR_DIFF), commit_files)
    assert (c["path"], c["line"], c["side"]) == (*where, "RIGHT")
    assert about in c["body"] and "_About " in c["body"]
    assert asked == (
        ["abc1234"]
        if finding.file == "<commit:abc1234>"
        else ["fff0000"]
        if "fff" in finding.file
        else []
    )
    assert finding.title in c["body"] and finding.body in c["body"]


def test_an_anchored_finding_reads_back_as_where_it_is_about():
    """The marker records the finding's own file and lines: the thread and the dedupe record
    read as those, not as the anchor, so replies, dedupe and the ledger see the finding."""
    from reviewsys.dedupe import marker_location, with_marker_location
    from reviewsys.github import finding_threads
    from reviewsys.publish import parse_diff, place_comment

    f = _f("<commit:abc1234>", line=1, suggestion="feat: say what it does")
    c = place_comment(f, parse_diff(_ANCHOR_DIFF), lambda sha: ["src/b.cpp"])
    assert c["path"] == "src/b.cpp"
    # a suggestion block would offer to replace the anchor's unrelated line
    assert "```suggestion" not in c["body"] and "feat: say what it does" in c["body"]
    assert marker_location(c["body"]) == ("<commit:abc1234>", 1, 1)
    gh_comment = {**c, "id": 7, "user": {"login": "thepastaclaw"}}
    rec = ExistingComment.from_github(gh_comment)
    assert (rec.path, rec.line, rec.finding_hash) == ("<commit:abc1234>", 1, f.hash)
    # the next round's same finding dedupes onto it instead of opening a second thread
    match, _ = find_duplicate(f, [rec])
    assert match is rec
    # a human reply on the anchored thread is a reply to that finding, awaiting an answer
    thread = {
        "thread_id": "T1",
        "is_resolved": False,
        "path": "src/b.cpp",
        "line": 5,
        "comments": [
            {
                "id": 7,
                "author": "thepastaclaw",
                "body": c["body"],
                "created_at": "2026-12-17T10:00:00Z",
            },
            {
                "id": 8,
                "author": "knst",
                "body": "The message is fine as is.",
                "created_at": "2026-12-17T11:00:00Z",
            },
        ],
    }
    assert with_marker_location(thread, c["body"])["path"] == "<commit:abc1234>"
    ((h, t),) = finding_threads([thread], "thepastaclaw").items()
    assert (
        h == f.hash and t["awaiting_answer"] and t["path"] == "<commit:abc1234>" and t["line"] == 1
    )
    # a finding on its own line carries no location: GitHub's is the finding's
    own = place_comment(_f("src/a.cpp", line=11), parse_diff(_ANCHOR_DIFF))
    assert marker_location(own["body"]) is None and "_About" not in own["body"]


def test_a_diff_with_no_line_to_anchor_on_keeps_the_finding_in_the_body():
    from reviewsys.publish import parse_diff, place_comment

    deletions_only = "diff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -1,2 +0,0 @@\n-a\n-b\n"
    assert (
        place_comment(_f("<commit:abc1234>", line=1), parse_diff(deletions_only), lambda s: ["x"])
        is None
    )


def test_commit_files_reads_a_pr_commits_files_from_the_worktree(tmp_path):
    import subprocess
    from types import SimpleNamespace

    from reviewsys.worker import _commit_files

    def git(*a):
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", *a],
            cwd=tmp_path,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    (tmp_path / "base.txt").write_text("b\n")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    base = git("rev-parse", "HEAD")
    (tmp_path / "z.txt").write_text("z\n")
    (tmp_path / "a.txt").write_text("a\n")
    git("add", ".")
    git("commit", "-q", "-m", "two files")
    pr_commit = git("rev-parse", "HEAD")
    files = _commit_files(SimpleNamespace(worktree=tmp_path, merge_base=base, sha=pr_commit))
    assert files(pr_commit[:7]) == ["a.txt", "z.txt"]
    assert files(base[:7]) is None  # not one of the PR's commits
    assert (
        _commit_files(SimpleNamespace(worktree=None, merge_base=base, sha=pr_commit))(pr_commit)
        is None
    )


def test_a_renamed_files_anchor_uses_its_name_at_head():
    from reviewsys.publish import parse_diff, place_comment

    renamed = (
        "diff --git a/aaa.rs b/zzz.rs\nsimilarity index 90%\nrename from aaa.rs\nrename to zzz.rs\n"
        "--- a/aaa.rs\n+++ b/zzz.rs\n@@ -3,2 +3,3 @@ ctx\n x\n+y\n"
    )
    parsed = parse_diff(renamed)
    # git without -M, or a finding naming the old file: either way GitHub needs the new name
    by_commit = place_comment(_f("<commit:abcd>", line=1), parsed, lambda s: ["aaa.rs", "zzz.rs"])
    by_old_name = place_comment(_f("aaa.rs", line=90), parsed)
    assert (by_commit["path"], by_commit["line"]) == ("zzz.rs", 3)
    assert (by_old_name["path"], by_old_name["line"]) == ("zzz.rs", 3)


def test_a_pr_description_finding_reads_back_with_no_file():
    from reviewsys.dedupe import marker_location
    from reviewsys.publish import parse_diff, place_comment

    c = place_comment(_f(""), parse_diff(_ANCHOR_DIFF))
    assert marker_location(c["body"]) == ("", None, None)
    rec = ExistingComment.from_github({**c, "id": 1})
    assert (rec.path, rec.line) == ("", None)


def test_a_whole_file_finding_is_labelled_as_such():
    from reviewsys.publish import parse_diff, place_comment

    c = place_comment(_f("src/b.cpp"), parse_diff(_ANCHOR_DIFF))
    assert (c["path"], c["line"]) == ("src/b.cpp", 5)
    assert "`src/b.cpp`, as a whole" in c["body"]
