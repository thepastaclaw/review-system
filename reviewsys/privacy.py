"""Which repositories are public, as GitHub says: what the public outputs may name.

The status page (exporter.py) and the deferral tracking issues (worker._tracking_issue) are
public; a private repository's PR must never show up in either. GitHub's own `private` flag
for every repository the database knows is kept in kv (`repo.private:<owner/name>`, lower
case), refreshed by the daemon (`refresh`). It fails closed: a repository GitHub was never
asked about, or could not answer for, counts as private."""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import timedelta

from .db import fmt_ts, kv_get, kv_set, now_dt, parse_ts, tx
from .gh import Gh
from .models import ReviewError

log = logging.getLogger(__name__)

KEY_PREFIX = "repo.private:"
# a recorded answer older than this is asked again; a repository made private in between is
# hidden by then (until then its PRs show as they did while it was public)
REFRESH_AFTER = timedelta(hours=1)
# what the public outputs say instead of a private repository's name
PRIVATE_REPO = "private repository"


def _key(repo: str) -> str:
    return KEY_PREFIX + repo.lower()


def record(conn: sqlite3.Connection, repo: str, private: bool | None) -> None:
    """GitHub's answer for `repo` (None: it could not say). Caller holds a transaction."""
    kv_set(conn, _key(repo), json.dumps({"private": private, "checked_at": fmt_ts(now_dt())}))


def _stored(conn: sqlite3.Connection, repo: str) -> dict[str, object] | None:
    raw = kv_get(conn, _key(repo))
    try:
        value = json.loads(raw) if raw else None
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def is_public(conn: sqlite3.Connection, repo: str | None) -> bool:
    """True only when GitHub said `repo` is public; unknown counts as private."""
    if not repo:
        return False
    stored = _stored(conn, repo)
    return stored is not None and stored.get("private") is False


def public_repos(conn: sqlite3.Connection) -> frozenset[str]:
    """Every repository GitHub said is public, lower case."""
    out = set()
    for key, raw in conn.execute("SELECT key, value FROM kv WHERE key LIKE ?", (KEY_PREFIX + "%",)):
        try:
            value = json.loads(raw)
        except ValueError:
            continue
        if isinstance(value, dict) and value.get("private") is False:
            out.add(str(key).removeprefix(KEY_PREFIX))
    return frozenset(out)


def known_repos(conn: sqlite3.Connection) -> list[str]:
    """Every repository the database holds a PR or a review head of."""
    return [
        str(r[0])
        for r in conn.execute("SELECT repo FROM prs UNION SELECT repo FROM heads ORDER BY 1")
        if r[0]
    ]


def refresh(conn: sqlite3.Connection, gh: Gh, repos: tuple[str, ...] = ()) -> dict[str, int]:
    """Ask GitHub (`GET repos/<repo>`, its `private` flag) about every repository in `repos`
    and the database that has no answer younger than REFRESH_AFTER. A failed lookup is
    recorded as unknown (private) and asked again after the same interval."""
    stale_before = now_dt() - REFRESH_AFTER
    counts = {"public": 0, "private": 0, "unknown": 0}
    for repo in dict.fromkeys(r.lower() for r in (*repos, *known_repos(conn))):
        stored = _stored(conn, repo)
        checked = stored.get("checked_at") if stored else None
        try:
            if isinstance(checked, str) and parse_ts(checked) > stale_before:
                continue
        except ValueError:
            pass
        private: bool | None = None
        try:
            data = gh.api(f"repos/{repo}")
            if isinstance(data, dict) and isinstance(data.get("private"), bool):
                private = bool(data["private"])
        except ReviewError as exc:
            log.warning("visibility of %s unknown (treated as private): %s", repo, exc)
        with tx(conn):
            record(conn, repo, private)
        counts["unknown" if private is None else "private" if private else "public"] += 1
    return counts
