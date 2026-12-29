"""GitHub refuses an inline comment on a file whose diff is too large, and with it the whole
review (dashpay/dashwallet-ios#1790). The responses are GitHub's, verbatim."""

from __future__ import annotations

import json
import subprocess

import pytest

from reviewsys import github, publish
from reviewsys.contract import Finding, VerifierOutput
from reviewsys.gh import Gh
from reviewsys.models import FailKind, ReviewError

HEAD = "a" * 40
BIG = "DashWallet/Localizable.xcstrings"
DIFF = f"""diff --git a/{BIG} b/{BIG}
--- a/{BIG}
+++ b/{BIG}
@@ -100,3 +100,3 @@
 a
-b
+c
diff --git a/small.md b/small.md
--- a/small.md
+++ b/small.md
@@ -7,2 +7,3 @@
 a
+b
 c
"""


def _too_large(*paths: str) -> str:
    return " and ".join(f"Diff entry {p} diff is too large" for p in paths)


class FakeGitHub:
    """Refuses comments on `refuses` as GitHub does on each of the three ways to post one."""

    def __init__(self, *refuses: str) -> None:
        self.refuses = set(refuses)
        self.posted: list[dict] = []
        self.threads: list[dict] = []
        self.replies = 0
        self.submitted: list[dict] = []
        self.deleted = 0

    def __call__(self, argv, stdin, timeout):
        body = json.loads(stdin) if stdin else {}
        if "graphql" in argv:
            return self.graphql(argv, body)
        if argv[2].endswith("/reviews") and "POST" in argv:
            bad = [c["path"] for c in body["comments"] if c["path"] in self.refuses]
            if bad:
                out = {
                    "message": "Unprocessable Entity",
                    "errors": [_too_large(*bad)],
                    "status": "422",
                }
                return subprocess.CompletedProcess(
                    argv, 1, json.dumps(out), "gh: Unprocessable Entity (HTTP 422)\n"
                )
            self.posted.append(body)
            return self.ok(argv, {"id": 1})
        return self.ok(argv, {"user": {"login": "dev"}, "head": {"sha": HEAD}, "base": {}})

    @staticmethod
    def ok(argv, data):
        return subprocess.CompletedProcess(argv, 0, json.dumps(data), "")

    def graphql(self, argv, body):
        q = body.get("query") or " ".join(argv)
        inp = (body.get("variables") or {}).get("input") or {}
        if "addPullRequestReviewThreadReply(" in q:
            self.replies += 1
            return self.ok(argv, {"data": {"addPullRequestReviewThreadReply": {}}})
        if "addPullRequestReviewThread(" in q:
            if inp["path"] in self.refuses:
                return self.ok(argv, {"data": {"addPullRequestReviewThread": {"thread": None}}})
            self.threads.append(inp)
            return self.ok(argv, {"data": {"addPullRequestReviewThread": {"thread": {"id": "T"}}}})
        if "addPullRequestReview(" in q:
            bad = [t["path"] for t in inp.get("threads") or [] if t["path"] in self.refuses]
            if bad:
                message = _too_large(*bad)
                out = {
                    "data": {"addPullRequestReview": None},
                    "errors": [{"type": "UNPROCESSABLE", "message": message}],
                }
                return subprocess.CompletedProcess(argv, 1, json.dumps(out), f"gh: {message}\n")
            self.threads += inp.get("threads") or []
            return self.ok(
                argv, {"data": {"addPullRequestReview": {"pullRequestReview": {"id": "R"}}}}
            )
        if "submitPullRequestReview(" in q:
            self.submitted.append(inp)
            review = {"pullRequestReview": {"id": "R", "fullDatabaseId": "2"}}
            return self.ok(argv, {"data": {"submitPullRequestReview": review}})
        if "deletePullRequestReview(" in q:
            self.deleted += 1
            return self.ok(argv, {"data": {}})
        raise AssertionError(q)


def _finding(title: str, file: str, line: int, severity: str = "blocking") -> Finding:
    return Finding(
        file=file,
        line_start=line,
        line_end=line,
        severity=severity,
        confidence=0.9,
        category="correctness",
        title=title,
        body="It is wrong.",
    )


def _model(gh: Gh, monkeypatch, diff: str = DIFF, *findings: Finding) -> publish.ReviewModel:
    monkeypatch.setattr(publish, "dedupe_against_github", lambda *a, **k: (list(a[4]), []))
    return publish.build(
        gh,
        repo="o/r",
        number=1,
        head_sha=HEAD,
        phase="final",
        verified=VerifierOutput(
            findings=list(findings)
            or [_finding("Big one", BIG, 101), _finding("Small one", "small.md", 8)],
            summary="S",
            review_action="REQUEST_CHANGES",
            dropped=[],
            out_of_scope=[],
            coderabbit_reactions=[],
            prerequisite_adjudications=[],
            adjudication_complete=True,
            review_phase="final",
            raw={},
        ),
        provenance=publish.Provenance(
            reviewers=[], verifier={"model": "m", "agent": "a", "role": "r"}, policy_fingerprint="p"
        ),
        bot_login="bot",
        diff_text=diff,
        dry_run=False,
    )


@pytest.fixture(autouse=True)
def pr_state(monkeypatch):
    monkeypatch.setattr(github, "pr_review_state", lambda *a: ("PR", []))


def _where(comments: list[dict]) -> list[tuple[str, int]]:
    return [(c["path"], c["line"]) for c in comments]


def test_the_error_keeps_what_github_put_in_the_response():
    gh = Gh(runner=FakeGitHub(BIG))
    with pytest.raises(github.DiffRefused) as exc:
        github.post_review(gh, "o/r", 1, {"comments": [{"path": BIG, "line": 1}]})
    assert "HTTP 422" in exc.value.message
    assert _too_large(BIG) in exc.value.message
    assert exc.value.kind == FailKind.CONTRACT


def test_every_refused_file_of_one_error_is_read():
    gh = Gh(runner=FakeGitHub(BIG, "b c.json"))
    comments = [{"path": p, "line": 1} for p in (BIG, "b c.json", "small.md")]
    with pytest.raises(github.DiffRefused) as exc:
        github.post_review(gh, "o/r", 1, {"comments": comments})
    assert exc.value.paths == {BIG, "b c.json"}


def test_a_refused_comment_moves_and_the_review_is_posted(monkeypatch):
    fake = FakeGitHub(BIG)
    gh = Gh(runner=fake)
    publish.publish(gh, _model(gh, monkeypatch), bot_login="bot", dry_run=False)
    (review,) = fake.posted
    assert _where(review["comments"]) == [("small.md", 7), ("small.md", 8)]
    assert f"`{BIG}:101`, where GitHub takes no inline comment" in review["comments"][0]["body"]
    assert review["event"] == "REQUEST_CHANGES"


def test_a_pr_with_no_other_file_gets_the_finding_in_the_body(monkeypatch):
    fake = FakeGitHub(BIG)
    gh = Gh(runner=fake)
    only_big = DIFF.split("diff --git a/small.md")[0]
    m = _model(gh, monkeypatch, only_big, _finding("Big one", BIG, 101))
    publish.publish(gh, m, bot_login="bot", dry_run=False)
    (review,) = fake.posted
    assert review["comments"] == []
    assert "1 finding(s) not shown inline (GitHub takes no inline comment" in review["body"]
    assert "Big one" in review["body"]


def _batch(gh: Gh) -> publish.ReviewBatch:
    batch = publish.ReviewBatch(gh, "o/r", 1, "bot")
    batch.queue_reply(comment_id=5, thread_id="T5", body="answered")
    return batch


def test_a_batch_opened_with_a_refused_comment_is_opened_again(monkeypatch):
    fake = FakeGitHub(BIG)
    gh = Gh(runner=fake)
    publish.publish(gh, _model(gh, monkeypatch), bot_login="bot", dry_run=False, batch=_batch(gh))
    assert _where(fake.threads) == [("small.md", 7), ("small.md", 8)]
    assert (len(fake.submitted), fake.replies) == (1, 1)


def test_a_null_thread_in_an_open_batch_is_moved_not_lost(monkeypatch):
    fake = FakeGitHub(BIG)
    gh = Gh(runner=fake)
    m = _model(
        gh, monkeypatch, DIFF, _finding("Small one", "small.md", 8), _finding("Big one", BIG, 101)
    )
    batch = _batch(gh)
    batch.stage_replies()
    publish.publish(gh, m, bot_login="bot", dry_run=False, batch=batch)
    assert _where(fake.threads) == [("small.md", 8), ("small.md", 7)]
    assert (len(fake.submitted), fake.replies, fake.deleted) == (1, 1, 0)


def test_a_verdict_update_moves_a_refused_comment(monkeypatch):
    fake = FakeGitHub(BIG)
    gh = Gh(runner=fake)
    m = _model(gh, monkeypatch, DIFF, _finding("Big one", BIG, 101))
    result = publish.publish_verdict_update(
        gh,
        repo="o/r",
        number=1,
        head_sha=HEAD,
        phase="final",
        verified=m.verified,
        provenance=m.provenance,
        previous_event="APPROVED",
        lifted_blockers=[],
        bot_login="bot",
        inline=m,
    )
    assert _where(fake.posted[0]["comments"]) == [("small.md", 7)]
    assert result.comments == fake.posted[0]["comments"]


def test_files_that_are_all_refused_end_in_the_body_after_a_few_tries(monkeypatch):
    names = [f"f{i}.txt" for i in range(40)]
    diff = "".join(
        f"diff --git a/{n} b/{n}\n--- a/{n}\n+++ b/{n}\n@@ -1 +1 @@\n-a\n+b\n" for n in names
    )
    fake = FakeGitHub(*names)
    calls = []
    gh = Gh(runner=lambda *a: calls.append(a) or fake(*a))
    m = _model(gh, monkeypatch, diff, _finding("One", "f0.txt", 1))
    publish.publish(gh, m, bot_login="bot", dry_run=False)
    assert fake.posted[0]["comments"] == []
    assert len(calls) <= publish.MAX_REFUSALS + 3


def test_any_other_refusal_still_fails(monkeypatch):
    def runner(argv, stdin, timeout):
        if argv[2].endswith("/reviews"):
            out = json.dumps({"errors": ["Line could not be resolved"]})
            return subprocess.CompletedProcess(argv, 1, out, "gh: HTTP 422")
        return FakeGitHub()(argv, stdin, timeout)

    gh = Gh(runner=runner)
    with pytest.raises(ReviewError, match="Line could not be resolved") as exc:
        publish.publish(gh, _model(gh, monkeypatch), bot_login="bot", dry_run=False)
    assert not isinstance(exc.value, github.DiffRefused)


def _many(n: int) -> str:
    return "".join(
        f"diff --git a/{p} b/{p}\n--- a/{p}\n+++ b/{p}\n@@ -1,2 +1,2 @@\n-a\n+b\n c\n"
        for p in ("ok.txt", *(f"f{i}.txt" for i in range(n)))
    )


def test_comments_an_open_batch_took_stay_when_later_ones_are_refused(monkeypatch):
    n = publish.MAX_REFUSALS + 1
    fake = FakeGitHub(*(f"f{i}.txt" for i in range(n)))
    gh = Gh(runner=fake)
    findings = [_finding(f"Finding {i}", f"f{i}.txt", 1) for i in range(n)]
    m = _model(gh, monkeypatch, _many(n), _finding("Fine", "ok.txt", 2), *findings)
    batch = _batch(gh)
    batch.stage_replies()
    result = publish.publish(gh, m, bot_login="bot", dry_run=False, batch=batch)
    posted = "\n".join(t["body"] for t in fake.threads)
    listed = result.body.split("finding(s) not shown inline")[1].split("<details>")[0]
    for title in ("Fine", *(f.title for f in findings)):
        assert posted.count(f"{title}**") + listed.count(f"{title}**") == 1, title
    assert len(result.comments) == len(fake.threads)


def test_a_null_thread_leaves_the_files_comments_already_taken(monkeypatch):
    fake = FakeGitHub()
    gh = Gh(runner=fake)
    m = _model(
        gh, monkeypatch, _many(1), _finding("Good", "f0.txt", 1), _finding("Bad", "f0.txt", 2)
    )
    real = fake.graphql

    def refuse_line_2(argv, body):
        inp = (body.get("variables") or {}).get("input") or {}
        fake.refuses = {"f0.txt"} if (inp.get("path"), inp.get("line")) == ("f0.txt", 2) else set()
        return real(argv, body)

    monkeypatch.setattr(fake, "graphql", refuse_line_2)
    batch = _batch(gh)
    batch.stage_replies()
    publish.publish(gh, m, bot_login="bot", dry_run=False, batch=batch)
    assert _where(fake.threads) == [("f0.txt", 1), ("ok.txt", 1)]


def test_a_verdict_update_lists_what_github_takes_nowhere(monkeypatch):
    fake = FakeGitHub(BIG)
    gh = Gh(runner=fake)
    only_big = DIFF.split("diff --git a/small.md")[0]
    m = _model(gh, monkeypatch, only_big, _finding("Big one", BIG, 101, "suggestion"))
    result = publish.publish_verdict_update(
        gh,
        repo="o/r",
        number=1,
        head_sha=HEAD,
        phase="final",
        verified=m.verified,
        provenance=m.provenance,
        previous_event="CHANGES_REQUESTED",
        lifted_blockers=[],
        bot_login="bot",
        inline=m,
    )
    assert fake.posted[0]["comments"] == []
    assert "1 finding(s) not shown inline" in result.body


def test_two_findings_with_one_hash_keep_a_comment_each(monkeypatch):
    fake = FakeGitHub("f0.txt")
    gh = Gh(runner=fake)
    diff = _many(1).replace("@@ -1,2 +1,2 @@", "@@ -1,60 +1,60 @@", 1)
    same = [_finding("Same", "ok.txt", line) for line in (2, 50)]
    assert same[0].hash == same[1].hash
    m = _model(gh, monkeypatch, diff, same[0], _finding("Big", "f0.txt", 1), same[1])
    batch = _batch(gh)
    batch.stage_replies()
    result = publish.publish(gh, m, bot_login="bot", dry_run=False, batch=batch)
    assert _where(fake.threads) == [("ok.txt", 2), ("ok.txt", 1), ("ok.txt", 50)]
    assert _where(result.comments) == _where(fake.threads)
