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
    assert counts == {"public": 1, "private": 1, "unknown": 1, "failed": 0}
    assert privacy.is_public(conn, "acme/thing") and privacy.is_public(conn, "ACME/Thing")
    assert not privacy.is_public(conn, "acme/private-thing")
    assert not privacy.is_public(conn, "acme/gone"), "no answer counts as private"
    assert not privacy.is_public(conn, "acme/never-asked") and not privacy.is_public(conn, None)
    assert privacy.public_repos(conn) == frozenset({"acme/thing"})

    calls = len(gh.calls)
    assert privacy.refresh(conn, gh, ("acme/gone",)) == {
        "public": 0,
        "private": 0,
        "unknown": 0,
        "failed": 0,
    }
    assert len(gh.calls) == calls, "fresh answers are not asked again"
    stale = fmt_ts(now_dt() - privacy.REFRESH_AFTER - timedelta(minutes=1))
    with tx(conn):
        kv_set(conn, "repo.private:acme/thing", json.dumps({"private": False, "checked_at": stale}))
    with tx(conn):
        kv_set(conn, "repo.private:acme/other", json.dumps({"private": False, "checked_at": stale}))
    gh.fail_next = ["HTTP 503: Service Unavailable"]  # transient: the answer stands
    calls = len(gh.calls)
    assert privacy.refresh(conn, gh, ("acme/other",))["failed"] == 1
    assert privacy.is_public(conn, "acme/thing") and privacy.is_public(conn, "acme/other")
    assert len(gh.calls) == calls + 1, "the pass ends at the first transient failure"
    gh.routes["repos/acme/thing"] = {"private": True}  # made private since
    gh.routes["repos/acme/other"] = {"private": True}
    assert privacy.refresh(conn, gh, ("acme/other",))["private"] == 2
    assert privacy.public_repos(conn) == frozenset()


def test_an_answer_too_old_counts_as_private(conn):
    old = fmt_ts(now_dt() - privacy.EXPIRES_AFTER - timedelta(minutes=1))
    with tx(conn):
        kv_set(conn, "repo.private:acme/thing", json.dumps({"private": False, "checked_at": old}))
        kv_set(conn, "repo.private:acme/garbled", "not json")
    assert not privacy.is_public(conn, "acme/thing") and privacy.public_repos(conn) == frozenset()
    assert not privacy.is_public(conn, "acme/garbled")


def test_check_asks_about_a_repository_never_seen(conn, gh):
    gh.routes["repos/acme/new"] = {"private": False}
    assert privacy.check(conn, gh, "acme/New")
    calls = len(gh.calls)
    assert privacy.check(conn, gh, "acme/new") and len(gh.calls) == calls
