"""PR-level GitHub reads/writes used by the worker (evidence, reviews, comments, gate comment)."""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from .db import now
from .dedupe import FINDING_MARKER_RE, with_marker_location
from .gh import Gh
from .models import FailKind, ReviewError

GATE_MARKER = "<!-- thepastaclaw-gate v1 -->"
IN_PROGRESS = "🔍 Review in progress"
# on a running normal review's gate comment; queue_status.promote_running honours the tick
RUNNING_PRIORITY_BOX = (
    "- [ ] **Request priority review** — click to give the rest of this review priority."
)
REVIEW_MARKER = "<!-- thepastaclaw-review v1 -->"
# stand-in models were in use; prefixes gate comments, queue comments and review titles
DEGRADED_BADGE = "⚠️ DEGRADED"
CODERABBIT_USER = "coderabbitai[bot]"
ISSUE_URL_RE = re.compile(r"https://github\.com/[\w.-]+/[\w.-]+/issues/\d+")

NON_ACTIONABLE_CR = (
    "confirmed as addressed",
    "this is addressed",
    "already addressed",
    "thanks for the update",
    "thanks for addressing",
    "looks good now",
    "no further action needed",
    "resolving this thread",
    "muted this thread",
    "notification settings",
)

THREADS_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) { pullRequest(number: $number) {
    reviewThreads(first: 100, after: $cursor) {
      pageInfo { hasNextPage endCursor }
      nodes { id isResolved isOutdated path line
        comments(first: 50) { nodes { databaseId body author { login } createdAt authorAssociation } } }
    } } } }
"""


@dataclass(slots=True)
class PrMeta:
    title: str
    body: str
    base_ref: str
    head_sha: str
    author: str
    state: str
    is_draft: bool
    url: str
    merged: bool
    base_sha: str = ""
    repo: str = ""  # its name now: reads of a renamed repo's old name are redirected

    def as_dict(self) -> dict[str, Any]:
        return {
            "title": self.title,
            "body": self.body,
            "baseRefName": self.base_ref,
            "baseRefOid": self.base_sha,
            "headRefOid": self.head_sha,
            "author": self.author,
            "state": self.state,
            "isDraft": self.is_draft,
            "url": self.url,
        }


def pr_meta(gh: Gh, repo: str, number: int) -> PrMeta:
    d = gh.api(f"repos/{repo}/pulls/{number}")
    if not isinstance(d, dict):
        raise ReviewError(FailKind.CONTRACT, "pulls endpoint returned non-object")
    return PrMeta(
        title=str(d.get("title") or ""),
        body=str(d.get("body") or ""),
        base_ref=str((d.get("base") or {}).get("ref") or ""),
        base_sha=str((d.get("base") or {}).get("sha") or ""),
        head_sha=str((d.get("head") or {}).get("sha") or ""),
        author=str((d.get("user") or {}).get("login") or ""),
        state=str(d.get("state") or ""),
        is_draft=bool(d.get("draft")),
        url=str(d.get("html_url") or ""),
        merged=bool(d.get("merged")),
        repo=str(((d.get("base") or {}).get("repo") or {}).get("full_name") or ""),
    )


def review_threads(gh: Gh, repo: str, number: int) -> list[dict[str, Any]]:
    owner, name = repo.split("/", 1)
    out: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(10):
        v: dict[str, Any] = {"owner": owner, "name": name, "number": number}
        if cursor:
            v["cursor"] = cursor
        data = gh.graphql(THREADS_QUERY, v) or {}
        conn = ((data.get("repository") or {}).get("pullRequest") or {}).get("reviewThreads") or {}
        for n in conn.get("nodes") or []:
            comments = [
                {
                    "id": c.get("databaseId"),
                    "author": (c.get("author") or {}).get("login"),
                    "body": c.get("body") or "",
                    "created_at": c.get("createdAt"),
                    "association": c.get("authorAssociation"),
                }
                for c in (n.get("comments") or {}).get("nodes") or []
            ]
            # a finding anchored away from its own place reads back as where it is about
            thread = {
                "thread_id": n.get("id"),
                "is_resolved": bool(n.get("isResolved")),
                "is_outdated": bool(n.get("isOutdated")),
                "path": n.get("path"),
                "line": n.get("line"),
                "comments": comments,
            }
            out.append(with_marker_location(thread, comments[0]["body"] if comments else ""))
        if not conn.get("pageInfo", {}).get("hasNextPage"):
            break
        cursor = conn["pageInfo"]["endCursor"]
    return out


def issue_comments(gh: Gh, repo: str, number: int) -> list[dict[str, Any]]:
    rows = gh.api(f"repos/{repo}/issues/{number}/comments?per_page=100", paginate=True) or []
    return [r for r in rows if isinstance(r, dict)]


def inline_comments(gh: Gh, repo: str, number: int) -> list[dict[str, Any]]:
    rows = gh.api(f"repos/{repo}/pulls/{number}/comments?per_page=100", paginate=True) or []
    return [r for r in rows if isinstance(r, dict)]


def reviews(gh: Gh, repo: str, number: int) -> list[dict[str, Any]]:
    rows = gh.api(f"repos/{repo}/pulls/{number}/reviews?per_page=100", paginate=True) or []
    return [r for r in rows if isinstance(r, dict)]


def pr_diff(gh: Gh, repo: str, number: int) -> str | None:
    """Unified diff, or None when GitHub refuses it as too large (body-only fallback).

    Git can emit non-UTF-8 blob bytes in text hunks (including small binary files).
    Only hunk headers/paths are used for inline placement; replace undecodable bytes
    rather than losing the whole diff. Valid Unicode is preserved.
    """
    try:
        return gh.run("pr", "diff", str(number), "--repo", repo, timeout=300, errors="replace")
    except ReviewError as exc:
        msg = exc.message.lower()
        if "too_large" in msg or "exceeded the maximum number of lines" in msg:
            return None
        raise


def _is_bot(comment: dict[str, Any], bot_login: str) -> bool:
    """True when a review-thread comment was authored by us."""
    return str(comment.get("author") or "").lower() == bot_login.lower()


def _is_other_bot(comment: dict[str, Any]) -> bool:
    """A GitHub App or another review bot: part of the thread, but never someone waiting on
    an answer from us (answering it would start a bot-to-bot loop)."""
    login = str(comment.get("author") or "").lower()
    return login.endswith("[bot]") or login == CODERABBIT_USER.removesuffix("[bot]")


def evidence_bundle(
    gh: Gh, repo: str, number: int, meta: PrMeta, bot_login: str, *, include_coderabbit: bool
) -> dict[str, Any]:
    """PR discussion evidence for prompts: metadata, human issue comments, review threads.
    Bot-authored (our own) review bodies and CodeRabbit content are filtered unless requested."""
    threads = review_threads(gh, repo, number)
    comments = issue_comments(gh, repo, number)

    def keep_author(login: str | None) -> bool:
        login = (login or "").lower()
        if login == bot_login.lower():
            return False
        return include_coderabbit or login != CODERABBIT_USER

    ev_threads = []
    for t in threads:
        cs = [c for c in t["comments"] if keep_author(c.get("author"))]
        if not cs:
            continue
        root = t["comments"][0]
        if _is_bot(root, bot_login):
            # a human replied under one of our findings (keep_author dropped the root): the
            # reply only makes sense with the finding it answers, so keep it in this thread only
            cs = [root, *cs]
        ev_threads.append({**t, "comments": cs})
    ev_comments = [
        {
            "author": (c.get("user") or {}).get("login"),
            "body": str(c.get("body") or "")[:4000],
            "created_at": c.get("created_at"),
        }
        for c in comments
        if keep_author((c.get("user") or {}).get("login"))
        and GATE_MARKER not in str(c.get("body") or "")
    ]
    return {"pr": meta.as_dict(), "issue_comments": ev_comments, "review_threads": ev_threads}


def ci_checks(gh: Gh, repo: str, sha: str) -> dict[str, Any]:
    """The head's CI as reviewers need it: check runs and commit statuses, one line each,
    as of `fetched_at` (the run's later lanes read it hours on). Every check run (a large
    matrix passes 100; ci.py must not miss a pending or failed one past the first page) and
    the first 100 statuses; `truncated` says when GitHub has more. Best effort: lanes can
    still ask `gh pr checks` themselves, so a failed read only notes the error instead of
    failing the run."""
    fetched_at = now()
    try:
        pages = gh.api(f"repos/{repo}/commits/{sha}/check-runs?per_page=100", paginate=True)
        status = gh.api(f"repos/{repo}/commits/{sha}/status?per_page=100") or {}
    except Exception as exc:  # evidence only, never the run's problem
        return {"error": str(exc)[:300]}
    pages = [p for p in (pages if isinstance(pages, list) else [pages]) if isinstance(p, dict)]
    checks = [
        {
            "name": r.get("name"),
            "status": r.get("status"),
            "conclusion": r.get("conclusion"),
            "url": r.get("html_url") or r.get("details_url"),
        }
        for p in pages
        for r in (p.get("check_runs") or [])
        if isinstance(r, dict)
    ]
    checks += [
        {
            "name": st.get("context"),
            "status": "completed" if st.get("state") != "pending" else "in_progress",
            "conclusion": st.get("state"),
            "url": st.get("target_url"),
        }
        for st in (status.get("statuses") or [])
        if isinstance(st, dict)
    ]
    runs_total = max((int(p.get("total_count") or 0) for p in pages), default=0)
    total = runs_total + int(status.get("total_count") or 0)
    return {
        "head_sha": sha,
        "fetched_at": fetched_at,
        "checks": checks,
        "truncated": total > len(checks),
    }


def finding_threads(
    threads: list[dict[str, Any]], bot_login: str, *, with_resolved: bool = False
) -> dict[str, dict[str, Any]]:
    """finding_hash -> thread facts for every unresolved bot finding thread, and with
    `with_resolved` for the resolved ones too (`resolved`; an open thread of the same finding
    wins).

    `awaiting_answer` is True when the newest human reply is newer than the bot's newest
    answer in that thread (someone is waiting on us). A resolved thread gets no comment of
    its own from the bot unless it awaits an answer: replying and then resolving is how
    authors hand a thread back (the bot cannot resolve on every repo), and resolving must not
    lose what the thread settled."""
    out: dict[str, dict[str, Any]] = {}
    for t in threads:
        cs = t.get("comments") or []
        if not cs:
            continue
        root = cs[0]
        if not _is_bot(root, bot_login):
            continue
        body = str(root.get("body") or "")
        m = FINDING_MARKER_RE.search(body)
        if not m:
            continue
        t = with_marker_location(t, body)
        # `transcript` is the whole exchange after the root, our own earlier answers included,
        # so a reviewer can see what it already said and never repeat itself; `replies` is the
        # human side only and drives the awaiting/answered bookkeeping
        transcript = [
            {
                "id": c.get("id"),
                "author": c.get("author"),
                "association": c.get("association"),
                "body": str(c.get("body") or "")[:4000],
                "created_at": c.get("created_at"),
                "is_bot": _is_bot(c, bot_login),
            }
            for c in cs[1:]
        ]
        replies = [
            {k: v for k, v in c.items() if k != "is_bot"}
            for c in transcript
            if not c["is_bot"] and not _is_other_bot(c)
        ]
        last_bot = max(
            (str(c.get("created_at") or "") for c in cs[1:] if _is_bot(c, bot_login)),
            default="",
        )
        awaiting = bool(replies) and str(replies[-1].get("created_at") or "") > last_bot
        resolved = bool(t.get("is_resolved"))
        if resolved and (not with_resolved or m.group(1) in out):
            continue
        severity, title = _finding_title(body)
        out[m.group(1)] = {
            "comment_id": root.get("id"),
            "thread_id": t.get("thread_id"),
            "awaiting_answer": awaiting,
            "resolved": resolved,
            "latest_reply_id": replies[-1].get("id") if replies else None,
            # Keep the bot's own answers so publishing can make open-thread reconciliation
            # idempotent across new heads.  A thread can remain open when the resolve mutation
            # races with a reply; that must not cause the same status note to be posted again.
            "bot_answers": [
                {
                    "id": c.get("id"),
                    "body": str(c.get("body") or "")[:4000],
                    "created_at": c.get("created_at"),
                }
                for c in cs[1:]
                if _is_bot(c, bot_login)
                and "<!-- thepastaclaw-thread-answer v1" in str(c.get("body") or "")
            ],
            "path": t.get("path"),
            "line": t.get("line"),
            "severity": severity,
            "title": title,
            "body": body,
            "replies": replies,
            "transcript": transcript,
        }
    return out


def _finding_title(body: str) -> tuple[str, str]:
    """(severity, title) from a posted finding comment's bold headline."""
    for line in body.splitlines():
        s = line.strip()
        if not (s.startswith("**") and s.endswith("**")):
            continue
        label, _, title = s.strip("*").partition(":")
        low = label.lower()
        if "blocking" in low:
            severity = "blocking"
        elif "suggestion" in low:
            severity = "suggestion"
        else:
            severity = "nitpick"
        return severity, (title or label).strip()
    return "nitpick", ""


def coderabbit_context(threads: list[dict[str, Any]]) -> dict[str, Any]:
    """Active CodeRabbit inline findings with concrete comment ids (port of coderabbit_context.py)."""
    findings = []
    for t in threads:
        if t.get("is_resolved"):
            continue
        root = (t.get("comments") or [None])[0]
        if not root or (root.get("author") or "").lower() != CODERABBIT_USER:
            continue
        body = str(root.get("body") or "")
        if any(p in body.lower() for p in NON_ACTIONABLE_CR):
            continue
        replies = t["comments"][1:]
        findings.append(
            {
                "comment_id": root.get("id"),
                "thread_id": t.get("thread_id"),
                "path": t.get("path"),
                "line": t.get("line"),
                "body": body[:6000],
                "replies": [
                    {"author": r.get("author"), "body": str(r.get("body") or "")[:2000]}
                    for r in replies
                ],
                "is_outdated": t.get("is_outdated"),
            }
        )
    return {"findings": findings, "count": len(findings)}


def existing_review_for_sha(
    gh: Gh, repo: str, number: int, sha: str, phase: str, bot_login: str
) -> dict[str, Any] | None:
    marker = f"phase={phase} sha={sha}"
    for r in reviews(gh, repo, number):
        if (r.get("user") or {}).get("login") == bot_login and marker in str(r.get("body") or ""):
            return r
    return None


class DiffRefused(ReviewError):
    """GitHub takes no inline comment on `paths`, though the PR changes them."""

    def __init__(self, kind: FailKind, message: str, paths: set[str]) -> None:
        super().__init__(kind, message)
        self.paths = paths


_DIFF_TOO_LARGE_RE = re.compile(r"Diff entry (.+?) diff is too large")


@contextlib.contextmanager
def _diff_refusals() -> Iterator[None]:
    """One comment on a file whose diff is too large fails the whole review; the error names
    every such file. The files API cannot tell beforehand: it leaves out the patch of files
    that do take comments."""
    try:
        yield
    except ReviewError as exc:
        paths = set(_DIFF_TOO_LARGE_RE.findall(exc.message))
        if not paths:
            raise
        raise DiffRefused(exc.kind, exc.message, paths) from exc


def post_review(gh: Gh, repo: str, number: int, payload: dict[str, Any]) -> dict[str, Any]:
    with _diff_refusals():
        d = gh.api(f"repos/{repo}/pulls/{number}/reviews", method="POST", body=payload, timeout=300)
    if not isinstance(d, dict) or not d.get("id"):
        raise ReviewError(
            FailKind.INFRA, f"review POST returned unexpected payload: {json.dumps(d)[:200]}"
        )
    return d


def find_gate_comment(gh: Gh, repo: str, number: int, bot_login: str) -> dict[str, Any] | None:
    for c in issue_comments(gh, repo, number):
        if (c.get("user") or {}).get("login") == bot_login and GATE_MARKER in str(
            c.get("body") or ""
        ):
            return c
    return None


def upsert_gate_comment(gh: Gh, repo: str, number: int, bot_login: str, body: str) -> int | None:
    """Write the gate comment; returns its id (None if GitHub did not say)."""
    existing = find_gate_comment(gh, repo, number, bot_login)
    if existing:
        if str(existing.get("body") or "") == body:
            return int(existing["id"])
        gh.api(
            f"repos/{repo}/issues/comments/{existing['id']}", method="PATCH", body={"body": body}
        )
        return int(existing["id"])
    created = gh.api(f"repos/{repo}/issues/{number}/comments", method="POST", body={"body": body})
    return int(created["id"]) if isinstance(created, dict) and created.get("id") else None


DASHBOARD_URL = "https://thepastaclaw.github.io/review-system/"
# why a run reviewed with Phase 2 alone (RunContext.phase1_skipped starts with one of these)
PHASE1_BACKLOG = "skipped for throughput:"
PHASE1_FAILED = "failed on every model; its output was dropped"
PHASE1_REPO_OFF = "disabled for this repository"


def phase2_only_label(phase1_skipped: str) -> str:
    """Short label for a Phase-2-only review, for titles and the gate comment."""
    if phase1_skipped.startswith(PHASE1_BACKLOG):
        return "queue backlog"
    if phase1_skipped == PHASE1_FAILED:
        return "Phase 1 failed"
    if phase1_skipped == PHASE1_REPO_OFF:
        return "no Phase 1 for this repository"
    return "Phase 1 not run"


def gate_body(
    status: str,
    sha: str,
    *,
    phase: str | None = None,
    blocker_count: int | None = None,
    reason: str | None = None,
    tier: str | None = None,
    phase2_skipped: str | None = None,
    phase1_skipped: str | None = None,
    adhoc: bool = False,
    degraded: bool = False,
    points: int | None = None,
    block_above: int | None = None,
    run_id: int | None = None,
    carried_from: str | None = None,
    priority: bool | None = None,
) -> str:
    s = sha[:8]
    t = f" · triage: {tier}" if tier else ""
    if phase1_skipped:
        t += f" · Phase 2 only ({phase2_only_label(phase1_skipped)})"
    if adhoc:
        t += " · ad hoc (no repo skill)"
    if degraded:
        t += " · stand-in models (primary models out of quota)"
    # the degraded badge replaces the status icon so the line reads as one warning
    warn = f"{DEGRADED_BADGE} —" if degraded else ""
    if status == "in_progress":
        link = f" · [live progress]({DASHBOARD_URL}#run={run_id})" if run_id is not None else ""
        line = f"{GATE_MARKER}\n{IN_PROGRESS} (commit {s}){link}"
        if priority:
            return f"{line} · priority"
        if priority is False:  # a normal review: its author may still upgrade it
            return f"{line}\n\n{RUNNING_PRIORITY_BOX}"
        return line
    if status == "done":
        if phase == "preliminary":
            # the score is only passed when the points gate deferred Phase 2
            what = (
                "Phase-1 findings over the gate"
                if points is not None and not blocker_count
                else "Blockers found"
            )
            score = (
                f" · gate points: {points} (Phase 2 deferred above {block_above})"
                if points is not None and block_above is not None
                else ""
            )
            return f"{GATE_MARKER}\n{warn or '⛔'} {what} — Phase 2 deferred (commit {s}){t}\n_Canonical validated blockers: {blocker_count or 0}{score}_"
        n = blocker_count or 0
        head = warn or ("⛔" if n else "✅")
        scope = " — Phase 1 only" if phase2_skipped else ""
        return f"{GATE_MARKER}\n{head} Final review complete{scope} — {'no blockers' if not n else f'{n} blocking finding(s)'} (commit {s}){t}"
    if status == "carried":  # the push left the PR's diff as reviewed (worker._carry)
        return (
            f"{GATE_MARKER}\n♻️ No change to this PR's diff since commit {(carried_from or '')[:8]} "
            f"(an empty commit, a merge of the base or a rebase onto it): that review stands"
            f" — {reason or 'see it above'} (commit {s})"
        )
    if status == "held":  # the last review stepped back and asked for a decision (worker._hold)
        return (
            f"{GATE_MARKER}\n⏸️ Automatic re-review is paused: the review of commit "
            f"{(carried_from or '')[:8]} stepped back and asked for a decision before more "
            f"rounds, and its request for changes stands — {reason or 'see it above'} "
            f"(commit {s})"
        )
    if status == "closed":  # the PR closed or merged before its review finished
        return f"{GATE_MARKER}\n⏹️ Not reviewed — {reason or 'the PR is closed'} (commit {s})"
    if status == "failed":
        return f"{GATE_MARKER}\n{warn or '⚠️'} Automated review could not complete (commit {s})\n_Reason: {reason or 'unknown'}_"
    head = f"{warn} " if warn else ""
    return f"{GATE_MARKER}\n{head}{status} (commit {s})"


def post_reply(gh: Gh, repo: str, number: int, comment_id: int, body: str) -> None:
    gh.api(
        f"repos/{repo}/pulls/{number}/comments/{comment_id}/replies",
        method="POST",
        body={"body": body},
    )


PENDING_REVIEW_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $author: String!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      id
      reviews(last: 20, states: [PENDING], author: $author) {
        nodes { id }
      }
    }
  }
}
"""


def _draft_thread(comment: dict[str, Any]) -> dict[str, Any]:
    """Convert a REST inline review comment dict to GraphQL thread input fields."""
    thread: dict[str, Any] = {
        "path": comment["path"],
        "line": int(comment["line"]),
        "side": str(comment.get("side") or "RIGHT"),
        "body": str(comment["body"]),
    }
    if comment.get("start_line") is not None:
        thread["startLine"] = int(comment["start_line"])
        thread["startSide"] = str(comment.get("start_side") or thread["side"])
    return thread


def pr_review_state(gh: Gh, repo: str, number: int, bot_login: str) -> tuple[str, list[str]]:
    """Return `(pr_node_id, pending_review_node_ids)` for `bot_login` on this PR."""
    owner, name = repo.split("/", 1)
    data = (
        gh.graphql(
            PENDING_REVIEW_QUERY,
            {"owner": owner, "name": name, "number": number, "author": bot_login},
        )
        or {}
    )
    pr = (data.get("repository") or {}).get("pullRequest") or {}
    pr_id = str(pr.get("id") or "")
    if not pr_id:
        raise ReviewError(
            FailKind.INFRA,
            f"pr_review_state returned no pullRequest id: {json.dumps(data)[:200]}",
        )
    pending = [
        str(n["id"])
        for n in ((pr.get("reviews") or {}).get("nodes") or [])
        if isinstance(n, dict) and n.get("id")
    ]
    return pr_id, pending


def delete_pending_review(gh: Gh, review_node_id: str) -> None:
    gh.graphql(
        "mutation($input: DeletePullRequestReviewInput!) { "
        "deletePullRequestReview(input: $input) { pullRequestReview { id } } }",
        {"input": {"pullRequestReviewId": review_node_id}},
    )


def start_pending_review(
    gh: Gh,
    pr_node_id: str,
    *,
    commit_oid: str | None = None,
    comments: list[dict[str, Any]] | None = None,
    timeout: int = 300,
) -> str:
    """Open a PENDING review (omitting `event`, so nothing is visible and no notification
    fires until `submit_pending_review`). Returns its GraphQL node id."""
    inp: dict[str, Any] = {"pullRequestId": pr_node_id}
    if commit_oid:
        inp["commitOID"] = commit_oid
    if comments:
        inp["threads"] = [_draft_thread(c) for c in comments]
    with _diff_refusals():
        data = gh.graphql(
            "mutation($input: AddPullRequestReviewInput!) { "
            "addPullRequestReview(input: $input) { pullRequestReview { id state } } }",
            {"input": inp},
            timeout=timeout,
        )
    prr = ((data or {}).get("addPullRequestReview") or {}).get("pullRequestReview") or {}
    rid = str(prr.get("id") or "")
    if not rid:
        raise ReviewError(
            FailKind.INFRA,
            f"addPullRequestReview returned unexpected payload: {json.dumps(data)[:200]}",
        )
    return rid


def add_pending_thread(gh: Gh, review_node_id: str, comment: dict[str, Any]) -> None:
    """Attach a new inline comment thread to an open PENDING review. A comment GitHub refuses
    here is no error: the mutation succeeds with a null thread."""
    with _diff_refusals():
        data = gh.graphql(
            "mutation($input: AddPullRequestReviewThreadInput!) { "
            "addPullRequestReviewThread(input: $input) { thread { id } } }",
            {"input": {"pullRequestReviewId": review_node_id, **_draft_thread(comment)}},
        )
    if not ((data or {}).get("addPullRequestReviewThread") or {}).get("thread"):
        path = str(comment["path"])
        raise DiffRefused(
            FailKind.CONTRACT, f"GitHub made no thread on {path}:{comment.get('line')}", {path}
        )


def add_pending_reply(gh: Gh, review_node_id: str, thread_id: str, body: str) -> None:
    """Attach a reply to an existing review thread as part of an open PENDING review."""
    gh.graphql(
        "mutation($input: AddPullRequestReviewThreadReplyInput!) { "
        "addPullRequestReviewThreadReply(input: $input) { comment { id } } }",
        {
            "input": {
                "pullRequestReviewId": review_node_id,
                "pullRequestReviewThreadId": thread_id,
                "body": body,
            }
        },
    )


def submit_pending_review(
    gh: Gh,
    review_node_id: str,
    *,
    event: str,
    body: str | None = None,
    timeout: int = 300,
) -> dict[str, Any]:
    """Submit a PENDING review once, publishing every attached thread and reply together."""
    inp: dict[str, Any] = {"pullRequestReviewId": review_node_id, "event": event}
    if body:
        inp["body"] = body
    data = gh.graphql(
        "mutation($input: SubmitPullRequestReviewInput!) { "
        "submitPullRequestReview(input: $input) { "
        "pullRequestReview { id fullDatabaseId url state } } }",
        {"input": inp},
        timeout=timeout,
    )
    prr = ((data or {}).get("submitPullRequestReview") or {}).get("pullRequestReview") or {}
    raw_id = prr.get("fullDatabaseId") or prr.get("databaseId")
    if not raw_id:
        raise ReviewError(
            FailKind.INFRA,
            f"submitPullRequestReview returned unexpected payload: {json.dumps(data)[:200]}",
        )
    return {
        "id": int(raw_id),
        "node_id": str(prr.get("id") or review_node_id),
        "html_url": str(prr.get("url") or ""),
        "state": str(prr.get("state") or ""),
    }


def open_issues_matching(
    gh: Gh, repo: str, terms: str, *, state: str = "open"
) -> list[dict[str, Any]]:
    """Issues in `repo` (`state`: open, closed or all) whose title matches the search
    `terms`: [{number, title, url, state, stateReason}]."""
    rows = gh.json(
        "issue",
        "list",
        "-R",
        repo,
        "--state",
        state,
        "--search",
        f"{terms} in:title",
        "--json",
        "number,title,url,state,stateReason",
        "--limit",
        "20",
    )
    return [r for r in rows or [] if isinstance(r, dict)]


def create_issue(gh: Gh, repo: str, title: str, body: str) -> str:
    """Open an issue in `repo`; returns its URL. The body goes in on stdin (no argv limit)."""
    out = gh.run("issue", "create", "-R", repo, "--title", title, "--body-file", "-", stdin=body)
    m = ISSUE_URL_RE.search(out)
    if not m:  # it exited 0, so the issue may well exist: not a clean refusal
        raise ReviewError(FailKind.INFRA, f"gh issue create printed no issue URL: {out[:200]}")
    return m.group(0)


def edit_review_comment(gh: Gh, repo: str, comment_id: int, body: str) -> None:
    gh.api(f"repos/{repo}/pulls/comments/{comment_id}", method="PATCH", body={"body": body})


def edit_review(gh: Gh, node_id: str, body: str) -> None:
    """Replace the body of one of our own reviews. GraphQL, not REST: on dashpay/dash
    `PUT …/pulls/<n>/reviews/<id>` answered 404 for the bot's own review (while it had
    triage access), while `updatePullRequestReview` succeeds."""
    gh.graphql(
        "mutation($id: ID!, $body: String!) { updatePullRequestReview(input: "
        "{pullRequestReviewId: $id, body: $body}) { pullRequestReview { id } } }",
        {"id": node_id, "body": body},
    )


def dismiss_review(gh: Gh, node_id: str, message: str) -> None:
    """Dismiss one of our own reviews. GraphQL, as `edit_review`: the REST review endpoints
    answer 404 for the bot's own review on dashpay/dash."""
    gh.graphql(
        "mutation($id: ID!, $message: String!) { dismissPullRequestReview(input: "
        "{pullRequestReviewId: $id, message: $message}) { pullRequestReview { id state } } }",
        {"id": node_id, "message": message},
    )


def react(gh: Gh, repo: str, comment_id: int, content: str) -> None:
    gh.api(
        f"repos/{repo}/pulls/comments/{comment_id}/reactions",
        method="POST",
        body={"content": content},
    )


def resolve_thread(gh: Gh, thread_id: str) -> None:
    gh.graphql(
        "mutation($id: ID!) { resolveReviewThread(input: {threadId: $id}) { thread { id isResolved } } }",
        {"id": thread_id},
    )


def thread_for_comment(gh: Gh, node_id: str) -> dict[str, Any] | None:
    if not node_id:
        return None
    q = "query($id: ID!) { node(id: $id) { ... on PullRequestReviewComment { pullRequestReviewThread { id isResolved comments(first: 50) { nodes { body author { login } } } } } } }"
    try:
        data = gh.graphql(q, {"id": node_id}) or {}
    except ReviewError:
        return None
    node = data.get("node") or {}
    t = node.get("pullRequestReviewThread")
    return t if isinstance(t, dict) else None


def viewer_login(gh: Gh) -> str:
    d = gh.api("user")
    return str((d or {}).get("login") or "")
