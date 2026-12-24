"""A full or filling work volume, and a repository renamed on GitHub."""

import dataclasses
import json
import os
import shutil
import sqlite3
import time
from types import SimpleNamespace

import pytest

from reviewsys import ci, cli, degraded, gc, github, worker
from reviewsys.daemon import Daemon, acquire_singleton_lock
from reviewsys.db import kv_get, kv_set, now, tx
from reviewsys.ingest import enqueue_head
from reviewsys.models import FailKind, ReviewError, Trigger
from reviewsys.rename import rename_repo
from reviewsys.steps import worktree as wt

OLD, NEW = "PastaPastaPasta/wallet", "dashpay/Desktop"


def test_git_never_writes_bitmaps():
    assert wt._git("config", "--get", "repack.writeBitmaps").strip() == "false"


def test_a_full_disk_is_infra_and_its_error_survives_the_progress_lines(tmp_path, monkeypatch):
    fake = tmp_path / "git"
    fake.write_text(
        "#!/bin/sh\n"
        "for i in $(seq 90); do printf 'Updating files:  %s%% (1/2)\\r' $i >&2; done\n"
        "echo 'fatal: cannot create directory: Disk quota exceeded' >&2\nexit 128\n"
    )
    fake.chmod(0o755)
    monkeypatch.setattr(wt, "_env", lambda: {"PATH": f"{tmp_path}:/usr/bin:/bin"})
    monkeypatch.setenv("PATH", f"{tmp_path}:/usr/bin:/bin")
    with pytest.raises(ReviewError) as e:
        wt._git("worktree", "add")
    assert e.value.kind is FailKind.INFRA
    assert e.value.message.endswith("Disk quota exceeded")
    assert not degraded.looks_like_provider_failure(e.value.message)
    assert degraded.looks_like_provider_failure("API Error: quota exceeded")
    assert "Updating files" not in e.value.message


def test_gc_deletes_only_old_temporary_packs(cfg, conn):
    pack = cfg.mirrors_dir / "dashpay__a.git" / "objects" / "pack"
    pack.mkdir(parents=True)
    stale = [".tmp-12-pack-ab.pack", ".tmp-12-pack-ab.rev", "tmp_idx_X", "tmp_pack_Y"]
    kept = ["pack-ab.pack", "pack-ab.idx", "pack-ab.promisor"]
    for name in [*stale, *kept]:
        (pack / name).write_text("x")
        os.utime(pack / name, (time.time() - 86400,) * 2)
    (pack / "tmp_pack_new").write_text("x")
    assert gc.run(conn, cfg)["mirror_temps_removed"] == len(stale)
    assert sorted(p.name for p in pack.iterdir()) == sorted([*kept, "tmp_pack_new"])


def test_low_disk_alerts_once_an_hour(cfg, conn, monkeypatch):
    sent = []
    notifier = SimpleNamespace(alert=sent.append)
    free = 5 * 1024**3
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=free))
    d = Daemon(dataclasses.replace(cfg, min_free_gb=20), conn, gh=None, notifier=notifier)
    d._check_disk()
    d._check_disk()
    assert sent == ["disk: only 5.0 GB free on the work volume"]
    with tx(conn):
        kv_set(conn, "alert.disk_at", "2026-01-01T00:00:00Z")
    free = 50 * 1024**3
    d._check_disk()
    assert len(sent) == 1


def test_a_renamed_repo_fails_before_any_lane_runs(gh):
    gh.pr["base"] = {"ref": "develop", "repo": {"full_name": "dashpay/desktop"}}
    live = github.pr_meta(gh, "dashpay/platform", 1)
    ctx = SimpleNamespace(repo="dashpay/platform", sha=live.head_sha, dry_run=False)
    with pytest.raises(ReviewError) as e:
        worker._require_live(ctx, live)
    assert e.value.kind is FailKind.FATAL and "is now dashpay/desktop" in e.value.message
    ctx.dry_run = True  # a replay posts nothing: redirected reads are enough
    worker._require_live(ctx, live)
    ctx.dry_run, ctx.repo = False, "DashPay/Desktop"  # GitHub ignores case
    worker._require_live(ctx, live)


def _history(conn, cfg):
    with tx(conn):
        for repo in (OLD, OLD + "-two"):
            conn.execute(
                "INSERT INTO prs (repo, number, head_sha, updated_at) VALUES (?, 1, ?, ?)",
                (repo, "a" * 40, now()),
            )
            conn.execute(
                "INSERT INTO posted_findings (repo, number, hash, sha, posted_at) "
                "VALUES (?, 1, 'h', 's', ?)",
                (repo, now()),
            )
        enqueue_head(conn, cfg, OLD, 1, "a" * 40, Trigger.NEW_PR)
        kv_set(conn, f"queue.comment_id:{OLD}#1", "77")
        kv_set(conn, f"comments.cursor:{OLD}", "c")
        kv_set(conn, f"queue.comment_id:{OLD}-two#1", "88")
        kv_set(conn, f"repo.private:{OLD.lower()}", "0")
        kv_set(conn, f"repo.private:{NEW.lower()}", "1")  # cached already: must not clash
        kv_set(conn, ci.watch_key(OLD, 1, "a" * 40), json.dumps({"repo": OLD, "number": 1}))


def test_rename_moves_the_history_and_leaves_a_similar_name_alone(cfg, conn):
    _history(conn, cfg)
    moved = rename_repo(conn, OLD, NEW)
    assert moved["prs"] == moved["posted_findings"] == moved["heads"] == 1 and moved["kv"] == 4
    assert [r[0] for r in conn.execute("SELECT repo FROM prs ORDER BY repo")] == [
        OLD + "-two",
        NEW,
    ]
    assert kv_get(conn, f"queue.comment_id:{NEW}#1") == "77"
    assert kv_get(conn, f"comments.cursor:{NEW}") == "c"
    assert kv_get(conn, f"queue.comment_id:{OLD}-two#1") == "88"
    assert kv_get(conn, f"repo.private:{NEW.lower()}") == "0"
    watch = json.loads(kv_get(conn, ci.watch_key(NEW, 1, "a" * 40)))
    assert watch == {"repo": NEW, "number": 1}


def test_rename_moves_nothing_on_a_clash_or_under_an_active_run(cfg, conn):
    _history(conn, cfg)
    with tx(conn):
        conn.execute(
            "INSERT INTO posted_findings (repo, number, hash, sha, posted_at) "
            "VALUES (?, 1, 'h', 's', ?)",
            (NEW, now()),
        )
    with pytest.raises(sqlite3.IntegrityError):
        rename_repo(conn, OLD, NEW)
    assert conn.execute("SELECT COUNT(*) FROM prs WHERE repo=?", (OLD,)).fetchone()[0] == 1
    with tx(conn):
        conn.execute("DELETE FROM posted_findings WHERE repo=?", (NEW,))
        hid = conn.execute("SELECT id FROM heads WHERE repo=?", (OLD,)).fetchone()[0]
        conn.execute(
            "INSERT INTO runs (head_id, attempt, status, token, started_at, deadline_at) "
            "VALUES (?, 1, 'running', 't', ?, ?)",
            (hid, now(), now()),
        )
    with pytest.raises(ValueError, match="still active"):
        rename_repo(conn, OLD, NEW)


def test_rename_repo_command(cfg, conn, tmp_path, capsys):
    _history(conn, cfg)
    base = ["--config", str(tmp_path / "config.toml"), "rename-repo"]
    assert cli.main([*base, OLD, OLD]) == 1
    daemon = acquire_singleton_lock(cfg.db_path.with_suffix(".daemon.lock"))
    with pytest.raises(SystemExit):
        cli.main([*base, OLD, NEW])
    daemon.close()
    assert cli.main([*base, OLD, NEW]) == 0
    assert '"prs": 1' in capsys.readouterr().out
