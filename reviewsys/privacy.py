"""Which repositories are public, as GitHub says: what the public outputs may name.

The status page (exporter.py), deferral tracking issues filed across repositories
(worker._tracking_issue) and post-merge audit reports leave the PR's own repository; a
private repository's PR must never show up in them. GitHub's own `private` flag for every
repository the database knows is kept in kv (`repo.private:<owner/name>`, lower case),
refreshed by the daemon (`refresh`). It fails closed: a repository GitHub was never asked
about, could not answer for, or was last answered for too long ago counts as private."""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime, timedelta

from .db import fmt_ts, kv_get, kv_set, now_dt, parse_ts, tx
from .gh import Gh
from .models import FailKind, ReviewError

log = logging.getLogger(__name__)

KEY_PREFIX = "repo.private:"
# a recorded answer older than this is asked again; a repository made private in between is
# hidden by then (until then its PRs show as they did while it was public)
REFRESH_AFTER = timedelta(hours=1)
# an answer this old (the refresh stopped, or GitHub kept failing) no longer counts
EXPIRES_AFTER = timedelta(hours=24)
# repositories one refresh pass asks GitHub about (the rest wait for the next pass)
MAX_ASKS_PER_PASS = 20
# what the public outputs say instead of a private repository's name
PRIVATE_REPO = "private repository"


def _key(repo: str) -> str:
    return KEY_PREFIX + repo.lower()


def record(conn: sqlite3.Connection, repo: str, private: bool | None) -> None:
    """GitHub's answer for `repo` (None: it could not say). Caller holds a transaction."""
    kv_set(conn, _key(repo), json.dumps({"private": private, "checked_at": fmt_ts(now_dt())}))


def _parse(raw: str | None) -> tuple[bool | None, datetime | None]:
    """(private flag, when it was asked) of a kv value; (None, None) when unreadable."""
    try:
        value = json.loads(raw) if raw else None
        if not isinstance(value, dict):
            return None, None
        private = value.get("private")
        return (private if isinstance(private, bool) else None), parse_ts(str(value["checked_at"]))
    except (ValueError, KeyError, TypeError):
        return None, None


def _public(raw: str | None) -> bool:
    private, checked = _parse(raw)
    return private is False and checked is not None and now_dt() - checked < EXPIRES_AFTER


def is_public(conn: sqlite3.Connection, repo: str | None) -> bool:
    """True only when GitHub said `repo` is public, recently; anything else counts as private."""
    return bool(repo) and _public(kv_get(conn, _key(str(repo))))


def public_repos(conn: sqlite3.Connection) -> frozenset[str]:
    """Every repository GitHub recently said is public, lower case."""
    return frozenset(
        str(key).removeprefix(KEY_PREFIX)
        for key, raw in conn.execute(
            "SELECT key, value FROM kv WHERE key LIKE ?", (KEY_PREFIX + "%",)
        )
        if _public(raw)
    )


def _ask(gh: Gh, repo: str) -> bool | None:
    """GitHub's `private` flag for `repo`; None when it will not say (gone, no access). A
    transient failure raises: the answer recorded before stands until the next pass."""
    try:
        data = gh.api(f"repos/{repo}")
    except ReviewError as exc:
        if exc.kind is FailKind.INFRA:
            raise
        log.warning("visibility of %s unknown (treated as private): %s", repo, exc)
        return None
    private = data.get("private") if isinstance(data, dict) else None
    return private if isinstance(private, bool) else None


def check(conn: sqlite3.Connection, gh: Gh, repo: str) -> bool:
    """`is_public`, asking GitHub first when no recent answer is recorded (a repository the
    database has never seen, e.g. where a maintainer asks for a tracking issue)."""
    _, checked = _parse(kv_get(conn, _key(repo)))
    if checked is None or now_dt() - checked >= REFRESH_AFTER:
        try:
            private = _ask(gh, repo.lower())
        except ReviewError as exc:
            log.warning("visibility of %s not refreshed: %s", repo, exc)
        else:
            with tx(conn):
                record(conn, repo, private)
    return is_public(conn, repo)


def known_repos(conn: sqlite3.Connection) -> list[str]:
    """Every repository the database holds a PR or a review head of."""
    return [
        str(r[0])
        for r in conn.execute("SELECT repo FROM prs UNION SELECT repo FROM heads ORDER BY 1")
        if r[0]
    ]


def refresh(conn: sqlite3.Connection, gh: Gh, repos: tuple[str, ...] = ()) -> dict[str, int]:
    """Ask GitHub (`GET repos/<repo>`, its `private` flag) about the repositories in `repos`
    and the database that have no answer younger than REFRESH_AFTER, the oldest answers
    first, at most MAX_ASKS_PER_PASS. Gone or inaccessible: recorded as unknown (private);
    a transient failure records nothing and ends the pass, so the next one asks again."""
    stale_before = now_dt() - REFRESH_AFTER
    due: list[tuple[str, str]] = []
    for repo in dict.fromkeys(r.lower() for r in (*repos, *known_repos(conn))):
        _, checked = _parse(kv_get(conn, _key(repo)))
        if checked is None or checked <= stale_before:
            due.append(("" if checked is None else fmt_ts(checked), repo))
    counts = {"public": 0, "private": 0, "unknown": 0, "failed": 0}
    for _, repo in sorted(due)[:MAX_ASKS_PER_PASS]:
        try:
            private = _ask(gh, repo)
        except ReviewError as exc:  # GitHub is down or limiting: the next pass asks again
            log.warning("visibility of %s not refreshed: %s", repo, exc)
            counts["failed"] += 1
            break
        with tx(conn):
            record(conn, repo, private)
        counts["unknown" if private is None else "private" if private else "public"] += 1
    return counts
