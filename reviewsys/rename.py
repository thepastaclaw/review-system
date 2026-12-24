"""Move a repository's history to its new name after GitHub renamed or transferred it.

GitHub redirects reads of the old name but refuses writes to it (HTTP 307), and every table
is keyed by name: without the move the open PRs lose their posted findings, their ledger and
their gate comment."""

from __future__ import annotations

import re
import sqlite3

from . import ci, privacy
from .db import event, tx


def rename_repo(conn: sqlite3.Connection, old: str, new: str) -> dict[str, int]:
    """Rows moved per table, all in one transaction. ValueError while a run of `old` is in
    flight; sqlite3.IntegrityError, with nothing moved, when `new` already has rows of its own
    that clash."""
    for name in (old, new):
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", name):
            raise ValueError(f"not an OWNER/REPO name: {name!r}")
    if old == new:
        raise ValueError("the names are the same")
    moved: dict[str, int] = {}
    with tx(conn):
        active = conn.execute(
            "SELECT COUNT(*) FROM runs r JOIN heads h ON h.id=r.head_id "
            "WHERE h.repo=? COLLATE NOCASE AND r.status IN ('spawned','running')",
            (old,),
        ).fetchone()[0]
        if active:
            raise ValueError(f"{active} run(s) of {old} are still active")
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        for table in tables:
            if not any(c["name"] == "repo" for c in conn.execute(f"PRAGMA table_info({table})")):
                continue
            n = conn.execute(
                f"UPDATE {table} SET repo=? WHERE repo=? COLLATE NOCASE", (new, old)
            ).rowcount
            if n:
                moved[table] = n
        # `<name>:<repo>`, `<name>:<repo>#<number>`, ...; a repo that only starts with `old` stays
        in_key = re.compile(rf"(?<=:){re.escape(old)}(?=$|[#:])", re.IGNORECASE)
        for (key,) in conn.execute("SELECT key FROM kv").fetchall():
            name = new.lower() if key.startswith(privacy.KEY_PREFIX) else new
            renamed = in_key.sub(name, key)
            if renamed != key:
                # a cursor or cached flag already kept under the new name gives way
                conn.execute("UPDATE OR REPLACE kv SET key=? WHERE key=?", (renamed, key))
                if key.startswith(ci.WATCH_PREFIX):  # read by the repo in its value
                    conn.execute(
                        "UPDATE kv SET value=json_set(value, '$.repo', ?) WHERE key=?",
                        (new, renamed),
                    )
                moved["kv"] = moved.get("kv", 0) + 1
        event(conn, "repo.renamed", repo=new, detail=f"from {old}")
    return moved
