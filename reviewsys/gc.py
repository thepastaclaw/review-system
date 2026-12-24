"""Garbage collection: stale worktrees, old run artifacts, old inbox and (optionally) events."""

from __future__ import annotations

import contextlib
import shutil
import sqlite3
import time
from datetime import timedelta
from pathlib import Path

from . import sister
from .config import Config
from .db import event, fmt_ts, now_dt, tx
from .lane import claude_projects_dir, project_slug

# a lane session (kept as the lane's transcript.jsonl.gz) is deleted when its lane ends;
# one a dead worker left behind goes once it is this old
SESSION_RETENTION_HOURS = 24
# how long a conversation "chose silence" marker outlives its PR's last queued head when run
# artifacts are kept forever (otherwise it follows the artifact retention)
SILENCE_RETENTION_DAYS = 14
# a pack git was still writing when it died; git itself never deletes the `.tmp-` ones
MIRROR_TEMP_HOURS = 6


def _dir_size(path: Path) -> int:
    total = 0
    for p in path.rglob("*"):
        try:
            if p.is_file() and not p.is_symlink():
                total += p.stat().st_size
        except OSError:
            pass
    return total


def _checkouts(worktrees_dir: Path) -> list[tuple[float, Path]]:
    """(mtime, path) of what gc may remove from the worktrees dir, oldest first: each run's
    worktree and, one level down, each shared sister checkout (sister.py), never the
    `sister/` directory as a whole. One that vanishes while listed (a worker removed or moved
    it) is left out."""
    paths: list[Path] = []
    for p in worktrees_dir.iterdir():
        if p.name == sister.SISTER_DIR and p.is_dir():
            paths += p.iterdir()
        else:
            paths.append(p)
    out = []
    for p in paths:
        with contextlib.suppress(OSError):
            out.append((p.stat().st_mtime, p))
    return sorted(out)


def _remove(
    conn: sqlite3.Connection, cfg: Config, path: Path, *, older_than: float | None = None
) -> bool:
    """Remove a run's worktree, or a shared sister checkout no active run uses (checked again
    under its repo's lock, see `sister.remove_unused`). True when it was removed."""
    if path.parent == sister.sister_root(cfg):
        return sister.remove_unused(cfg, conn, path, older_than=older_than)
    shutil.rmtree(path, ignore_errors=True)
    return True


def sweep_lane_sessions(conn: sqlite3.Connection) -> int:
    """Claude Code sessions of review lanes that their worker never deleted (it died
    mid-lane), and the project directories their deletion left empty. Only the project
    directories of this box's finished runs' worktrees are looked at (`<config dir>/projects/
    <slug of runs.worktree>`), never any other project; files there older than
    SESSION_RETENTION_HOURS go, and an emptied directory with them."""
    projects = claude_projects_dir()
    if not projects.is_dir():
        return 0
    ours = {
        project_slug(Path(str(r[0])))
        for r in conn.execute(
            # a run still in flight keeps its directory, however old its files look
            "SELECT DISTINCT worktree FROM runs WHERE worktree IS NOT NULL "
            "AND status NOT IN ('spawned','running')"
        )
    }
    cutoff = time.time() - SESSION_RETENTION_HOURS * 3600
    removed = 0
    for d in projects.iterdir():
        if d.name not in ours or not d.is_dir():
            continue
        for p in d.iterdir():
            with contextlib.suppress(OSError):
                if p.stat().st_mtime >= cutoff:
                    continue
                if p.is_dir():
                    shutil.rmtree(p, ignore_errors=True)
                else:
                    p.unlink()
                removed += 1
        with contextlib.suppress(OSError):
            d.rmdir()  # once empty
    return removed


def sweep_mirror_temps(cfg: Config) -> int:
    """Delete the temporary packs a dead git left in the mirrors."""
    cutoff = time.time() - MIRROR_TEMP_HOURS * 3600
    removed = 0
    for p in cfg.mirrors_dir.glob("*.git/objects/pack/*"):
        if p.name.startswith(("tmp_", ".tmp-")):
            with contextlib.suppress(OSError):
                if p.stat().st_mtime < cutoff:
                    p.unlink()
                    removed += 1
    return removed


def run(conn: sqlite3.Connection, cfg: Config) -> dict[str, int]:
    stats = {
        "worktrees_removed": 0,
        "runs_removed": 0,
        "events_pruned": 0,
        "inbox_pruned": 0,
        "silence_pruned": 0,
        "lane_sessions_removed": 0,
        "sister_leases_released": 0,
        "mirror_temps_removed": sweep_mirror_temps(cfg),
    }
    active_wts = {
        r["worktree"]
        for r in conn.execute(
            "SELECT worktree FROM runs WHERE status IN ('spawned','running') AND worktree IS NOT NULL"
        )
    }
    active_wts |= sister.paths_in_use(conn)  # shared checkouts a run in flight reads
    active_wts |= sister.leased_paths(cfg)  # ...and those a replay (policy eval, shadow) reads
    # 0 keeps run artifacts forever; the conversation silence markers below still expire
    keep_runs = cfg.artifact_retention_days <= 0
    cutoff = now_dt() - timedelta(days=cfg.artifact_retention_days or SILENCE_RETENTION_DAYS)
    # worktrees not tied to an active run and older than 24h (a sister checkout's mtime is
    # refreshed by every run that uses it)
    if cfg.worktrees_dir.exists():
        day_ago = time.time() - 24 * 3600
        for mtime, wt in _checkouts(cfg.worktrees_dir):
            removable = str(wt) not in active_wts and mtime < day_ago
            if removable and _remove(conn, cfg, wt, older_than=day_ago):
                stats["worktrees_removed"] += 1
        # budget enforcement (LRU)
        budget = cfg.worktree_budget_gb * 1024**3
        entries = [wt for _, wt in _checkouts(cfg.worktrees_dir) if str(wt) not in active_wts]
        total = _dir_size(cfg.worktrees_dir)
        while total > budget and entries:
            victim = entries.pop(0)
            size = _dir_size(victim)
            if _remove(conn, cfg, victim):
                total -= size
                stats["worktrees_removed"] += 1
    stats["lane_sessions_removed"] = sweep_lane_sessions(conn)
    if cfg.runs_dir.exists() and not keep_runs:
        for rd in cfg.runs_dir.iterdir():
            try:
                if now_dt() - timedelta(seconds=time.time() - rd.stat().st_mtime) < cutoff:
                    shutil.rmtree(rd, ignore_errors=True)
                    stats["runs_removed"] += 1
            except OSError:
                pass
    with tx(conn):
        # events are the history audits read; 0 keeps them forever
        if cfg.event_retention_days > 0:
            c = conn.execute(
                "DELETE FROM events WHERE ts < ?",
                (fmt_ts(now_dt() - timedelta(days=cfg.event_retention_days)),),
            )
            stats["events_pruned"] = c.rowcount
        c = conn.execute(
            "DELETE FROM inbox WHERE handled_at IS NOT NULL AND seen_at < ?",
            (fmt_ts(now_dt() - timedelta(days=30)),),
        )
        stats["inbox_pruned"] = c.rowcount
        # conversation-mode "chose silence" markers (kv `converse.silent:<repo>#<n>:<hash>`)
        # for PRs with no head queued in the retention window
        c = conn.execute(
            "DELETE FROM kv WHERE key LIKE 'converse.silent:%' AND NOT EXISTS ("
            "SELECT 1 FROM heads h WHERE key LIKE 'converse.silent:' || h.repo || '#' || h.number || ':%' "
            "AND h.queued_at >= ?)",
            (fmt_ts(cutoff),),
        )
        stats["silence_pruned"] = c.rowcount
        stats["sister_leases_released"] = sister.release_finished(conn)
        event(conn, "gc.run", detail=str(stats))
    return stats
