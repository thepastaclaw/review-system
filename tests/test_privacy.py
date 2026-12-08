"""Which repositories the public outputs may name: GitHub's answer, failing closed."""

from __future__ import annotations

import json
from datetime import timedelta

from reviewsys import privacy
from reviewsys.db import fmt_ts, kv_set, now_dt, tx


def test_refresh_asks_github_and_fails_closed(conn, gh):
    with tx(conn):
        conn.execute(
            "INSERT INTO heads (repo, number, sha, trigger, status, queued_at, eligible_at) "
            "VALUES ('acme/Thing', 1, 'a', 'new_pr', 'queued', 'x', 'x')"
        )
    gh.routes["repos/acme/thing"] = {"private": False}
    gh.routes["repos/acme/private-thing"] = {"private": True}
    gh.fail_next = ["gh: Not Found (HTTP 404)"]  # the first repository asked: acme/gone
    counts = privacy.refresh(conn, gh, ("acme/gone", "acme/private-thing"))
    assert counts == {"public": 1, "private": 1, "unknown": 1}
    assert privacy.is_public(conn, "acme/thing") and privacy.is_public(conn, "ACME/Thing")
    assert not privacy.is_public(conn, "acme/private-thing")
    assert not privacy.is_public(conn, "acme/gone"), "no answer counts as private"
    assert not privacy.is_public(conn, "acme/never-asked") and not privacy.is_public(conn, None)
    assert privacy.public_repos(conn) == frozenset({"acme/thing"})

    calls = len(gh.calls)
    assert privacy.refresh(conn, gh, ("acme/gone",)) == {"public": 0, "private": 0, "unknown": 0}
    assert len(gh.calls) == calls, "fresh answers are not asked again"
    stale = fmt_ts(now_dt() - privacy.REFRESH_AFTER - timedelta(minutes=1))
    with tx(conn):
        kv_set(conn, "repo.private:acme/thing", json.dumps({"private": False, "checked_at": stale}))
    gh.routes["repos/acme/thing"] = {"private": True}  # made private since
    assert privacy.refresh(conn, gh)["private"] == 1
    assert privacy.public_repos(conn) == frozenset()
