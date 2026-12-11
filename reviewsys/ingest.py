"""Ingest: poll open PRs into `prs`/`heads`, poll notifications into `inbox`."""

from __future__ import annotations

import logging
import re
import sqlite3
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from . import stepback
from .config import Config
from .db import event, fmt_ts, kv_get, kv_set, now, now_dt, parse_ts, tx
from .gh import Gh
from .models import HeadStatus, Trigger

log = logging.getLogger(__name__)

OPEN_PRS_QUERY = """
query($owner: String!, $name: String!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(first: 100, states: OPEN, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number headRefOid isDraft title updatedAt author { login }
        labels(first: 50) { nodes { name } }
      }
    }
  }
}
"""

IGNORED_AUTHORS = frozenset(
    {"dependabot", "dependabot[bot]", "renovate", "renovate[bot]", "github-actions[bot]"}
)


@dataclass(slots=True)
class OpenPr:
    number: int
    head_sha: str
    is_draft: bool
    title: str
    author: str
    updated_at: str
    labels: tuple[str, ...] = ()


def fetch_open_prs(gh: Gh, repo: str) -> list[OpenPr]:
    owner, name = repo.split("/", 1)
    out: list[OpenPr] = []
    cursor: str | None = None
    for _ in range(20):
        variables: dict[str, Any] = {"owner": owner, "name": name}
        if cursor:
            variables["cursor"] = cursor
        data = gh.graphql(OPEN_PRS_QUERY, variables)
        conn = (data or {}).get("repository", {}).get("pullRequests") or {}
        for n in conn.get("nodes") or []:
            out.append(
                OpenPr(
                    number=int(n["number"]),
                    head_sha=str(n["headRefOid"]),
                    is_draft=bool(n.get("isDraft")),
                    title=str(n.get("title") or ""),
                    author=str((n.get("author") or {}).get("login") or ""),
                    updated_at=str(n.get("updatedAt") or ""),
                    labels=label_names(n),
                )
            )
        if not conn.get("pageInfo", {}).get("hasNextPage"):
            break
        cursor = conn["pageInfo"]["endCursor"]
    return out


def label_names(node: dict[str, Any]) -> tuple[str, ...]:
    """Label names of a GraphQL PR node (`labels { nodes { name } }`)."""
    return tuple(
        str(n["name"]) for n in (node.get("labels") or {}).get("nodes") or [] if n and n.get("name")
    )


def skip_label(cfg: Config, labels: tuple[str, ...]) -> str | None:
    """The first of the PR's labels that turns automatic reviews off (`skip_labels`), or None."""
    return next((name for name in labels if name.lower() in cfg.skip_labels), None)


# a head ingest closed because the PR carries a skip label; re-opened when the label goes
SKIP_LABEL_REASON = "pr_skip_label"
DRAFT_REASON = "pr_draft"
# heads the ingest pass creates on its own; every other trigger is someone asking for a review
AUTOMATIC_TRIGGERS = frozenset({Trigger.NEW_PR.value, Trigger.NEW_PUSH.value})
# what a skip label refuses: the heads nobody asked for (a new PR or push, a CI check)
SKIPPABLE_TRIGGERS = AUTOMATIC_TRIGGERS | {Trigger.CI_FAILED.value}


# a PR label anyone who may label the PR adds to have its current head reviewed now, without
# the push debounce, like the gate comment's "Request normal review" box (lklimek,
# 2026-11-27: agents that know they are done); labels.release_review_now takes it off once
# that review ended, so the next push waits out the debounce again
REVIEW_NOW_LABEL = "pastaclaw:review-now"


def review_now_key(repo: str, number: int) -> str:
    """kv: the commit the PR's review-now label already asked a review of."""
    return f"review_now:{repo}#{number}"


def _review_now_due(conn: sqlite3.Connection, repo: str, number: int, sha: str) -> bool:
    """The review-now label asks for `sha`: nothing was asked under it yet, or the commit it
    asked for was pushed over before its review ended. Once that review ended the label only
    waits to come off (labels.release_review_now): a push in between waits out the debounce,
    as one after the label is gone, and so does every push while a label stays that the bot
    cannot remove."""
    asked = kv_get(conn, review_now_key(repo, number))
    if asked is None:
        return True
    if asked == sha:
        return False
    row = conn.execute(
        "SELECT status FROM heads WHERE repo=? AND number=? AND sha=? AND queue='live'",
        (repo, number, asked),
    ).fetchone()
    return row is None or row["status"] in (
        HeadStatus.QUEUED,
        HeadStatus.RUNNING,
        HeadStatus.SUPERSEDED,
    )


def skip_noted_key(repo: str, number: int) -> str:
    """kv: the commit whose gate comment last got the skip-label note (queue_status.py)."""
    return f"queue.skip_noted:{repo}#{number}"


def _has_skip_label(conn: sqlite3.Connection, repo: str, number: int) -> bool:
    row = conn.execute(
        "SELECT skip_label FROM prs WHERE repo=? AND number=?", (repo, number)
    ).fetchone()
    return bool(row and row["skip_label"])


# what always re-opens an already-reviewed commit: a reply under a finding, an operator,
# either gate-comment box. A mention or review request (`ASKING`) does so only when the
# router found it a fresh, explicit ask (`rereview`); otherwise it changes nothing there
REOPENING = frozenset(
    {Trigger.REVIEW_REPLY, Trigger.MANUAL, Trigger.PRIORITY_REQUEST, Trigger.NORMAL_REQUEST}
)
# a gate-comment box ticked by hand: always a review of the commit, whatever would skip it
# (a draft, a skip label, a head left superseded by a force-push back to this commit).
# Pasta, 2026-11-26: "The manual tick on a PR always overrides"
BOX_TRIGGERS = frozenset({Trigger.PRIORITY_REQUEST, Trigger.NORMAL_REQUEST})
# ...except on a commit nothing reviewed itself (its review is carried over, `carried_from`,
# or its review failed or ended without a verdict)
ASKING = frozenset({Trigger.MENTION, Trigger.REVIEW_REQUESTED})
# what a priority author's PR (`[scheduling] priority_authors`) promotes to priority: the
# automatic heads and the normal box
PRIORITY_AUTHOR_TRIGGERS = AUTOMATIC_TRIGGERS | {Trigger.NORMAL_REQUEST.value}


def _by_priority_author(conn: sqlite3.Connection, cfg: Config, repo: str, number: int) -> bool:
    if not cfg.priority_authors:
        return False
    row = conn.execute(
        "SELECT author FROM prs WHERE repo=? AND number=?", (repo, number)
    ).fetchone()
    return bool(row) and str(row["author"]).lower() in cfg.priority_authors


def _has_review(conn: sqlite3.Connection, repo: str, number: int, sha: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM reviews WHERE repo=? AND number=? AND sha=? LIMIT 1", (repo, number, sha)
        ).fetchone()
        is not None
    )


def carried_from(conn: sqlite3.Connection, repo: str, number: int, sha: str) -> str | None:
    """The earlier commit whose review stands for `sha` (worker._carry), or None. A review of
    `sha` itself, once there is one, takes over."""
    row = conn.execute(
        "SELECT carried_from FROM heads WHERE repo=? AND number=? AND sha=? AND queue='live'",
        (repo, number, sha),
    ).fetchone()
    if not row or not row["carried_from"]:
        return None
    own = conn.execute(
        "SELECT 1 FROM reviews WHERE repo=? AND number=? AND sha=? LIMIT 1", (repo, number, sha)
    ).fetchone()
    return None if own else str(row["carried_from"])


def reviewed_sha(conn: sqlite3.Connection, repo: str, number: int, sha: str) -> str:
    """The commit whose review stands for `sha`: `sha` itself unless it is carried over."""
    return carried_from(conn, repo, number, sha) or sha


def enqueue_head(
    conn: sqlite3.Connection,
    cfg: Config,
    repo: str,
    number: int,
    sha: str,
    trigger: Trigger,
    *,
    ts: str | None = None,
    rereview: bool = False,
) -> str:
    """Create a queued head for (repo, number, sha), superseding any older active head.

    Returns one of: created, promoted (an existing head got priority, or a normal request
    took over a debounced one), requeued (a finished head re-opened), noop. Caller holds a
    transaction.

    `Trigger.CI_FAILED` (a check failed after the head's APPROVE, ci.py) only ever re-opens
    a finished head for the light CI-check run: it never creates a head or takes one over.
    A person asking for anything on a head whose CI check is waiting gets their run instead
    (the CI check is re-queued by its watch if still needed), or, while it runs, right after.

    `rereview`: a mention or review request (`ASKING`) that the router found to be a fresh,
    explicit ask re-opens a commit that was already reviewed, as the gate-comment boxes do.
    Without it such a trigger on a reviewed commit is a no-op: GitHub repeats those
    notifications for every later update of the pull request.
    """
    ts = ts or now()
    labelled = _has_skip_label(conn, repo, number)
    if labelled and trigger in SKIPPABLE_TRIGGERS:
        return "noop"
    if trigger in ASKING and stepback.asked_on_paused(conn, repo, number, sha):
        event(
            conn,
            "stepback.released",
            repo=repo,
            number=number,
            detail=f"asked for on {sha[:8]}: the next push is reviewed",
        )
    existing = conn.execute(
        "SELECT id, status, priority, queue, trigger, reason FROM heads WHERE repo=? AND number=? AND sha=?",
        (repo, number, sha),
    ).fetchone()
    # closed only while a skip label or the draft state kept it from review: whatever reaches
    # it now (ingest once the PR is ready and unlabelled, or someone asking) re-opens it
    skip_closed = (
        existing is not None
        and existing["status"] == HeadStatus.CLOSED
        and existing["reason"] in (SKIP_LABEL_REASON, DRAFT_REASON)
    )
    if (
        labelled
        and trigger == Trigger.REVIEW_REPLY
        and (existing is None or existing["status"] in (HeadStatus.CLOSED, HeadStatus.SUPERSEDED))
    ):
        # an answer under a finding of an older commit ("fixed in ...") asks for no review of
        # this one; on a labelled PR it only reaches a commit that was (being) reviewed
        return "noop"
    if existing and existing["queue"] == "audit":
        return "noop"  # the PR merged: its head belongs to the audit queue now
    if trigger == Trigger.CI_FAILED:
        # a reviewed head only, at the front of the line like any same-sha follow-up
        if existing is None or existing["status"] != HeadStatus.DONE:
            return "noop"
        return _requeue(conn, existing["id"], repo, number, sha, trigger, ts)
    # a priority author's own commits are wanted as soon as they land, not after the debounce
    by_priority_author = (
        not trigger.priority
        and trigger in PRIORITY_AUTHOR_TRIGGERS
        and _by_priority_author(conn, cfg, repo, number)
    )
    priority = 1 if trigger.priority or by_priority_author else 0
    # the push debounce waits for pushes to settle; someone asking says they have
    eligible = (
        ts
        if priority or trigger == Trigger.NORMAL_REQUEST
        else fmt_ts(parse_ts(ts) + timedelta(minutes=cfg.debounce_minutes))
    )
    if existing and (
        skip_closed or (trigger in BOX_TRIGGERS and existing["status"] == HeadStatus.SUPERSEDED)
    ):
        # the label is gone or the draft is ready (ingest), someone asked, or a box was ticked
        # on a commit a force-push brought back
        supersede_other_heads(conn, repo, number, sha, ts)
        return _requeue(
            conn,
            existing["id"],
            repo,
            number,
            sha,
            trigger,
            ts,
            priority=priority,
            eligible=eligible,
        )
    reopens = trigger in REOPENING or (rereview and trigger in ASKING)
    if existing and existing["trigger"] == Trigger.CI_FAILED.value and reopens:
        taken = _take_over_ci_check(conn, existing, trigger, ts)
        if taken:
            return taken
    if existing:
        if (
            existing["status"] in (HeadStatus.QUEUED, HeadStatus.RUNNING)
            and priority
            and (
                not existing["priority"]
                # already priority (a priority author's, or promoted for waiting long,
                # scheduler.age_heads) but automatic: a fresh ask (the router's `rereview`;
                # a repeated notification alone asks nothing) still makes it a review of its own
                or (rereview and trigger in ASKING and existing["trigger"] in AUTOMATIC_TRIGGERS)
            )
            # a running head is already reviewed: the author alone asks for nothing more
            and not (by_priority_author and existing["status"] == HeadStatus.RUNNING)
        ):
            conn.execute(
                "UPDATE heads SET priority=1, trigger=?, eligible_at=? WHERE id=?",
                (trigger.value, ts, existing["id"]),
            )
            if existing["status"] == HeadStatus.RUNNING and carried_from(conn, repo, number, sha):
                # its run carried an earlier review and is finishing: review it right after
                _rereview_after_run(conn, existing["id"])
            return "promoted"
        if (
            trigger == Trigger.NORMAL_REQUEST
            and existing["status"] == HeadStatus.RUNNING
            and existing["trigger"] in AUTOMATIC_TRIGGERS
        ):
            # asked for while its automatic run is under way: no longer automatic, so the run
            # reviews it rather than carrying an earlier review (worker._carry re-reads the
            # trigger), and one that carried already is reviewed right after
            conn.execute("UPDATE heads SET trigger=? WHERE id=?", (trigger.value, existing["id"]))
            if carried_from(conn, repo, number, sha):
                _rereview_after_run(conn, existing["id"])
            return "promoted"
        if (
            trigger == Trigger.NORMAL_REQUEST
            and existing["status"] == HeadStatus.QUEUED
            and existing["trigger"] in AUTOMATIC_TRIGGERS
        ):
            # asked for on a head still in its push debounce: it is no longer only automatic
            # (a draft keeps it), and it waits in line from now, without jumping ahead
            conn.execute(
                "UPDATE heads SET trigger=?, eligible_at=MIN(eligible_at, ?) WHERE id=?",
                (trigger.value, ts, existing["id"]),
            )
            return "promoted"
        if reopens and existing["status"] in (
            HeadStatus.DONE,
            HeadStatus.FAILED,
            HeadStatus.CLOSED,
        ):
            # same commit, already reviewed: a human answered a finding (or an operator asked),
            # so review it again with the threads in context and answer on them; the normal
            # box re-opens it at the back of the line, everything else at the front
            return _requeue(conn, existing["id"], repo, number, sha, trigger, ts, priority=priority)
        if (
            trigger in ASKING
            and existing["status"] in (HeadStatus.FAILED, HeadStatus.DONE)
            and (carried_from(conn, repo, number, sha) or not _has_review(conn, repo, number, sha))
        ):
            # nothing reviewed this commit itself (its review is carried, or the review gave
            # up): someone asking gets a review. A commit with its own review, failed
            # re-review or not, takes a fresh explicit ask (`rereview`) above
            return _requeue(conn, existing["id"], repo, number, sha, trigger, ts)
        return "noop"
    supersede_other_heads(conn, repo, number, sha, ts)
    conn.execute(
        "INSERT INTO heads (repo, number, sha, trigger, priority, status, queued_at, eligible_at) VALUES (?,?,?,?,?,?,?,?)",
        (repo, number, sha, trigger.value, priority, HeadStatus.QUEUED.value, ts, eligible),
    )
    event(
        conn,
        "head.queued",
        repo=repo,
        number=number,
        detail=f"{sha[:8]} trigger={trigger.value} priority={priority}",
    )
    return "created"


def supersede_other_heads(
    conn: sqlite3.Connection,
    repo: str,
    number: int,
    sha: str,
    ts: str,
    *,
    triggers: frozenset[str] | None = None,
) -> None:
    """End the PR's queued and running live heads for commits other than `sha` (only those
    with one of `triggers`, when given)."""
    for row in conn.execute(
        "SELECT id, trigger FROM heads WHERE repo=? AND number=? AND sha<>? AND status IN ('queued','running') AND queue='live'",
        (repo, number, sha),
    ).fetchall():
        if triggers is not None and row["trigger"] not in triggers:
            continue
        conn.execute(
            "UPDATE heads SET status='superseded', superseded_at=?, finished_at=?, reason=? WHERE id=?",
            (ts, ts, f"new head {sha[:8]}", row["id"]),
        )
        event(
            conn,
            "head.superseded",
            repo=repo,
            number=number,
            detail=f"head {row['id']} superseded by {sha[:8]}",
        )


def _requeue(
    conn: sqlite3.Connection,
    head_id: int,
    repo: str,
    number: int,
    sha: str,
    trigger: Trigger,
    ts: str,
    *,
    priority: int = 1,
    eligible: str | None = None,
) -> str:
    """Re-open a finished head, by default at the front of the line."""
    conn.execute(
        "UPDATE heads SET status='queued', priority=?, priority_box=0, trigger=?, queued_at=?, eligible_at=?, finished_at=NULL, superseded_at=NULL, reason=NULL, attempts=0 WHERE id=?",
        (priority, trigger.value, ts, eligible or ts, head_id),
    )
    event(
        conn,
        "head.requeued",
        repo=repo,
        number=number,
        detail=f"{sha[:8]} re-opened by {trigger.value}",
    )
    return "requeued"


def _take_over_ci_check(
    conn: sqlite3.Connection, existing: sqlite3.Row, trigger: Trigger, ts: str
) -> str | None:
    """Someone re-opened (`REOPENING`) a head whose CI-check run is queued or running: the CI
    check must not swallow the request. A queued one becomes their run (the watch queues the
    CI check again after it, if still needed). A running one hands them the head: a retry of
    it is their run, and once it ends a re-review is queued (`scheduler.finish_run`); a reply
    is the exception, which the router holds until the head finishes and then queues as a
    conversation."""
    if existing["status"] == HeadStatus.QUEUED:
        conn.execute(
            "UPDATE heads SET trigger=?, eligible_at=? WHERE id=?",
            (trigger.value, ts, existing["id"]),
        )
        return "promoted"
    if (
        existing["status"] == HeadStatus.RUNNING
        and trigger != Trigger.REVIEW_REPLY
        and _rereview_after_run(conn, existing["id"])
    ):
        conn.execute("UPDATE heads SET trigger=? WHERE id=?", (trigger.value, existing["id"]))
        return "promoted"
    return None


def _rereview_after_run(conn: sqlite3.Connection, head_id: int) -> bool:
    """Queue a re-review of the head once its running run ends (`scheduler.finish_run`).
    False when no run of it is running."""
    run = conn.execute(
        "SELECT id FROM runs WHERE head_id=? AND status IN ('spawned','running') ORDER BY id DESC LIMIT 1",
        (head_id,),
    ).fetchone()
    if run:
        kv_set(conn, f"rereview.after_run:{run['id']}", "1")
    return run is not None


def close_pr_heads(
    conn: sqlite3.Connection,
    repo: str,
    number: int,
    reason: str,
    *,
    ts: str | None = None,
    keep_requested_sha: str | None = None,
) -> int:
    """Close the PR's queued and running heads. A head for `keep_requested_sha` that someone
    asked for (not a new PR/push head) stays open."""
    ts = ts or now()
    rows = conn.execute(
        "SELECT id, sha, trigger FROM heads WHERE repo=? AND number=? AND status IN ('queued','running') AND queue='live'",
        (repo, number),
    ).fetchall()
    rows = [
        r
        for r in rows
        if not (r["sha"] == keep_requested_sha and r["trigger"] not in AUTOMATIC_TRIGGERS)
    ]
    for row in rows:
        conn.execute(
            "UPDATE heads SET status='closed', finished_at=?, reason=? WHERE id=?",
            (ts, reason, row["id"]),
        )
        event(conn, "head.closed", repo=repo, number=number, detail=reason)
    return len(rows)


def skip_pr_heads(conn: sqlite3.Connection, repo: str, number: int, sha: str, *, ts: str) -> int:
    """The PR carries a skip label: end the reviews nobody asked for. Automatic heads of other
    commits are superseded (as a push would), a new PR/push head of `sha` closes (re-opened
    when the label goes), and a queued or running CI check goes back to the review it
    re-opened, its watch ended. A review someone asked for runs on, whatever its commit: the
    poll can lag the router, so `sha` may be older than the request's. Returns how many heads
    of `sha` ended."""
    from . import ci  # ci imports this module

    supersede_other_heads(conn, repo, number, sha, ts, triggers=SKIPPABLE_TRIGGERS)
    n = 0
    for row in conn.execute(
        "SELECT id, trigger FROM heads WHERE repo=? AND number=? AND sha=? AND status IN ('queued','running') AND queue='live'",
        (repo, number, sha),
    ).fetchall():
        if row["trigger"] == Trigger.CI_FAILED.value:
            conn.execute(
                "UPDATE heads SET status='done', finished_at=?, reason=? WHERE id=?",
                (ts, SKIP_LABEL_REASON, row["id"]),
            )
            ci.release(conn, repo, number, sha, judged=[], pending=False)
        elif row["trigger"] in AUTOMATIC_TRIGGERS:
            conn.execute(
                "UPDATE heads SET status='closed', finished_at=?, reason=? WHERE id=?",
                (ts, SKIP_LABEL_REASON, row["id"]),
            )
        else:
            continue
        n += 1
    return n


def push_trigger(conn: sqlite3.Connection, repo: str, number: int) -> Trigger:
    """The automatic trigger of the PR's next commit: a new PR, or a push to a known one."""
    prior = conn.execute(
        "SELECT 1 FROM heads WHERE repo=? AND number=? LIMIT 1", (repo, number)
    ).fetchone()
    return Trigger.NEW_PUSH if prior else Trigger.NEW_PR


def ingest_repo(
    conn: sqlite3.Connection, cfg: Config, gh: Gh, repo: str, prs: list[OpenPr]
) -> dict[str, int]:
    """Reconcile one repo's open PR set into the DB. Pure DB work; PRs already fetched."""
    stats = {
        "created": 0,
        "promoted": 0,
        "requeued": 0,
        "noop": 0,
        "closed": 0,
        "draft": 0,
        "skipped": 0,
        "ignored": 0,
    }
    ts = now()
    open_numbers = {p.number for p in prs}
    with tx(conn):
        for p in prs:
            label = skip_label(cfg, p.labels)
            if not label and _has_skip_label(conn, repo, p.number):
                # label removed: a later one gets its note again (queue_status.py)
                conn.execute("DELETE FROM kv WHERE key=?", (skip_noted_key(repo, p.number),))
            conn.execute(
                "INSERT INTO prs (repo, number, head_sha, title, author, is_draft, skip_label, state, updated_at) VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(repo, number) DO UPDATE SET head_sha=excluded.head_sha, title=excluded.title, author=excluded.author, is_draft=excluded.is_draft, skip_label=excluded.skip_label, state='open', updated_at=excluded.updated_at",
                (
                    repo,
                    p.number,
                    p.head_sha,
                    p.title,
                    p.author,
                    int(p.is_draft),
                    int(bool(label)),
                    "open",
                    p.updated_at or ts,
                ),
            )
            if p.author.lower() in IGNORED_AUTHORS:
                stats["ignored"] += 1
                continue
            if REVIEW_NOW_LABEL in (n.lower() for n in p.labels) and _review_now_due(
                conn, repo, p.number, p.head_sha
            ):
                # an explicit request, as the normal box: no debounce, and the draft and skip
                # label rules below leave it running
                res = enqueue_head(
                    conn, cfg, repo, p.number, p.head_sha, Trigger.NORMAL_REQUEST, ts=ts
                )
                kv_set(conn, review_now_key(repo, p.number), p.head_sha)
                event(
                    conn,
                    "head.review_now",
                    repo=repo,
                    number=p.number,
                    detail=f"{p.head_sha[:8]} {res}",
                )
            if label:
                # checked before the draft rule: a labelled draft gets no draft comment either
                if skip_pr_heads(conn, repo, p.number, p.head_sha, ts=ts):
                    stats["skipped"] += 1
                    event(conn, "head.skip_label", repo=repo, number=p.number, detail=label)
                continue
            if p.is_draft:
                # drafts are not reviewed on their own, but a review requested on the draft's
                # current commit (its gate comment's boxes) runs to the end: closing it here
                # cancelled it minutes after it started (dashpay/platform#5285, 2026-10-05)
                if close_pr_heads(
                    conn, repo, p.number, DRAFT_REASON, ts=ts, keep_requested_sha=p.head_sha
                ):
                    stats["draft"] += 1
                continue
            trigger = push_trigger(conn, repo, p.number)
            stats[enqueue_head(conn, cfg, repo, p.number, p.head_sha, trigger, ts=ts)] += 1
        # PRs we knew as open that are no longer in the open set
        known = conn.execute(
            "SELECT number FROM prs WHERE repo=? AND state='open'", (repo,)
        ).fetchall()
        for row in known:
            if row["number"] not in open_numbers:
                conn.execute(
                    "UPDATE prs SET state='closed', updated_at=? WHERE repo=? AND number=?",
                    (ts, repo, row["number"]),
                )
                stats["closed"] += close_pr_heads(conn, repo, row["number"], "pr_closed", ts=ts)
    return stats


def ingest_prs(conn: sqlite3.Connection, cfg: Config, gh: Gh) -> dict[str, dict[str, int]]:
    """Poll every enabled repo. Network happens outside any transaction."""
    results: dict[str, dict[str, int]] = {}
    errors = 0
    for repo in cfg.enabled_repos:
        try:
            prs = fetch_open_prs(gh, repo)
        except Exception as exc:
            errors += 1
            log.warning("ingest %s failed: %s", repo, exc)
            with tx(conn):
                event(conn, "ingest.error", repo=repo, detail=str(exc))
            continue
        results[repo] = ingest_repo(conn, cfg, gh, repo, prs)
    with tx(conn):
        streak = int(kv_get(conn, "ingest.error_streak", "0") or 0)
        kv_set(conn, "ingest.error_streak", str(streak + 1 if errors and not results else 0))
        kv_set(conn, "ingest.last_at", now())
    return results


# ---- notifications -> inbox ----

INBOX_INSERT = (
    "INSERT OR IGNORE INTO inbox (source_id, kind, repo, number, actor, body, occurred_at, seen_at)"
    " VALUES (?,?,?,?,?,?,?,?)"
)


def _poll_cursor(conn: sqlite3.Connection, key: str) -> str:
    """Stored poll cursor for `key`, seeded on first run to just-now rather than replaying
    weeks of history through the router."""
    since = kv_get(conn, key)
    if since is None:
        since = fmt_ts(now_dt() - timedelta(minutes=10))
        with tx(conn):
            kv_set(conn, key, since)
    return since


def ingest_notifications(conn: sqlite3.Connection, cfg: Config, gh: Gh) -> int:
    """Pull GitHub notifications since the stored cursor into `inbox`. Returns rows added."""
    since = _poll_cursor(conn, "notify.cursor")
    endpoint = f"/notifications?all=true&per_page=100&since={since}"
    rows = gh.api(endpoint, paginate=True) or []
    added = 0
    newest = since
    with tx(conn):
        for n in rows:
            if not isinstance(n, dict):
                continue
            subj = n.get("subject") or {}
            if subj.get("type") != "PullRequest":
                continue
            repo = str((n.get("repository") or {}).get("full_name") or "")
            url = str(subj.get("url") or "")
            number = int(url.rsplit("/", 1)[-1]) if url.rsplit("/", 1)[-1].isdigit() else None
            updated = str(n.get("updated_at") or now())
            source_id = f"{n.get('id')}:{updated}"
            cur = conn.execute(
                INBOX_INSERT,
                (
                    source_id,
                    str(n.get("reason") or ""),
                    repo,
                    number,
                    None,
                    str(subj.get("latest_comment_url") or ""),
                    updated,
                    now(),
                ),
            )
            added += cur.rowcount
            if newest is None or updated > newest:
                newest = updated
        if newest:
            kv_set(conn, "notify.cursor", newest)
        kv_set(conn, "notify.last_at", now())
    return added


# ---- review-comment replies -> inbox ----

REPLY_OVERLAP = timedelta(minutes=2)


def ingest_review_replies(conn: sqlite3.Connection, cfg: Config, gh: Gh) -> int:
    """Pull inline review comments updated since the cursor for every repo we have posted on,
    and put replies (comments with `in_reply_to_id`) from non-bot users into `inbox` as kind
    `review_reply`. Notifications do not carry the comment URL for these, so this is the only
    reliable way to notice that someone answered one of our findings. Returns rows added."""
    repos = [
        r["repo"]
        for r in conn.execute("SELECT DISTINCT repo FROM posted_findings ORDER BY repo").fetchall()
    ]
    added = 0
    for repo in repos:
        # one cursor per repo so a repo that stops answering only stalls itself; the cursor
        # trails the poll start by REPLY_OVERLAP so a comment that becomes listable late is
        # still seen (dedupe is by comment id, so re-listing is free)
        key = f"replies.cursor:{repo}"
        since = kv_get(conn, key) or _poll_cursor(conn, "replies.cursor")
        poll_start = now_dt()
        try:
            rows = (
                gh.api(
                    f"repos/{repo}/pulls/comments?sort=updated&direction=asc&since={since}&per_page=100",
                    paginate=True,
                )
                or []
            )
        except Exception as exc:
            log.warning("reply ingest %s failed: %s", repo, exc)
            continue
        with tx(conn):
            for c in rows:
                if not isinstance(c, dict):
                    continue
                actor = str((c.get("user") or {}).get("login") or "")
                if not c.get("in_reply_to_id") or actor.lower() == cfg.bot_login.lower():
                    continue
                pr_url = str(c.get("pull_request_url") or "")
                tail = pr_url.rsplit("/", 1)[-1]
                if not tail.isdigit():
                    continue
                cur = conn.execute(
                    INBOX_INSERT,
                    (
                        f"reply:{c.get('id')}",
                        "review_reply",
                        repo,
                        int(tail),
                        actor,
                        str(c.get("url") or ""),
                        str(c.get("created_at") or now()),
                        now(),
                    ),
                )
                added += cur.rowcount
            kv_set(conn, key, fmt_ts(poll_start - REPLY_OVERLAP))
    with tx(conn):
        kv_set(conn, "replies.last_at", now())
    return added


# ---- top-level PR comments -> inbox ----


# router.ALLOWED_BOTS (router imports this module)
ALLOWED_BOT_LOGINS = frozenset({"coderabbitai", "coderabbitai[bot]"})


def _reviewed_open_pr(conn: sqlite3.Connection, cfg: Config, repo: str, number: int) -> bool:
    row = conn.execute(
        "SELECT author FROM prs WHERE repo=? AND number=? AND state='open'", (repo, number)
    ).fetchone()
    return row is not None and str(row["author"] or "").lower() != cfg.bot_login.lower()


def ingest_pr_comments(conn: sqlite3.Connection, cfg: Config, gh: Gh) -> int:
    """Pull the top-level PR comments of every watched repo updated since the cursor into
    `inbox`, one row per comment (kind `mention` when it mentions the bot, else `comment`).
    A notification names only the PR's latest comment, so a comment followed by another
    before the next poll (often the bot's own) got no row of its own: dashpay/dash#8159
    (2026-11-26), where a maintainer's dispute quoting a finding was hidden by the job
    runner's acknowledgement 35 s later. Only open PRs ingest knows that are not the bot's
    own get rows (every route but the own-PR batch needs an open PR, and that batch keeps
    coming from notifications), and never for the bot's own comments. Returns rows added."""
    mention = re.compile(rf"@{re.escape(cfg.bot_login)}\b", re.IGNORECASE)
    added = 0
    for repo in cfg.enabled_repos:
        key = f"comments.cursor:{repo}"
        # seeded per repo: a repo enabled later starts from then, not from the first deploy
        since = kv_get(conn, key) or _poll_cursor(conn, key)
        poll_start = now_dt()
        try:
            rows = (
                gh.api(
                    f"repos/{repo}/issues/comments?sort=updated&direction=asc&since={since}&per_page=100",
                    paginate=True,
                )
                or []
            )
        except Exception as exc:
            log.warning("comment ingest %s failed: %s", repo, exc)
            continue
        with tx(conn):
            for c in rows:
                if not isinstance(c, dict) or "/pull/" not in str(c.get("html_url") or ""):
                    continue
                actor = str((c.get("user") or {}).get("login") or "").lower()
                tail = str(c.get("issue_url") or "").rsplit("/", 1)[-1]
                if actor == cfg.bot_login.lower() or not tail.isdigit():
                    continue
                # an edit of an older comment is listed again, but asks for nothing new
                created = str(c.get("created_at") or "")
                if not created or parse_ts(created) < parse_ts(since):
                    continue
                body = str(c.get("body") or "")
                kind = "mention" if mention.search(body) else "comment"
                # a comment that does not mention the bot is routed only as a quoted dispute
                # by a human: no quote, or a bot's comment, cannot lead anywhere
                if kind == "comment" and (
                    actor.endswith("[bot]")
                    or actor in ALLOWED_BOT_LOGINS
                    or not any(ln.lstrip().startswith(">") for ln in body.splitlines())
                ):
                    continue
                if not _reviewed_open_pr(conn, cfg, repo, int(tail)):
                    continue
                cur = conn.execute(
                    INBOX_INSERT,
                    (
                        f"comment:{c.get('id')}",
                        kind,
                        repo,
                        int(tail),
                        None,
                        str(c.get("url") or ""),
                        str(c.get("created_at") or now()),
                        now(),
                    ),
                )
                added += cur.rowcount
            kv_set(conn, key, fmt_ts(poll_start - REPLY_OVERLAP))
    with tx(conn):
        kv_set(conn, "comments.last_at", now())
    return added
