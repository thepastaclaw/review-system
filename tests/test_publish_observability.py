"""deploy/publish-observability.sh against a local remote: a lock a killed git left behind
does not stop the publish, a live git's lock is left alone, and gc stays in the foreground."""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "deploy" / "publish-observability.sh"
BRANCH = "observability-data"

FAKE_REVIEWSYS = """#!/bin/sh
while [ $# -gt 0 ]; do [ "$1" = --output ] && out=$2; shift; done
cp "$HOME/next-status.json" "$out/status.json"
"""


def _git(cwd: Path, *args: str, env: dict[str, str]) -> str:
    return subprocess.run(
        ["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=True
    ).stdout.strip()


@pytest.fixture
def box(tmp_path) -> dict:
    home = tmp_path / "home"
    base = home / ".reviewsys"
    data = base / "observability-data"
    remote = tmp_path / "remote.git"
    (base / "venv" / "bin").mkdir(parents=True)
    exe = base / "venv" / "bin" / "reviewsys"
    exe.write_text(FAKE_REVIEWSYS)
    exe.chmod(0o755)
    workflows = base / "src" / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "pages.yml").write_text((ROOT / ".github" / "workflows" / "pages.yml").read_text())
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(HOME=str(home), GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    files = ("-c", "init.defaultRefFormat=files")
    data.mkdir()
    _git(tmp_path, *files, "init", "-q", "--bare", str(remote), env=env)
    _git(data, *files, "init", "-q", env=env)
    _git(data, "checkout", "-q", "-b", BRANCH, env=env)
    _git(data, "remote", "add", "origin", str(remote), env=env)
    return {"home": home, "data": data, "remote": remote, "env": env}


def _publish(box: dict, content: str, **env: str):
    (box["home"] / "next-status.json").write_text(content)
    return subprocess.run(
        ["bash", str(SCRIPT)],
        capture_output=True,
        text=True,
        env={**box["env"], **env},
        timeout=120,
        check=False,
    )


def _published(box: dict) -> str:
    return _git(box["remote"], "show", f"{BRANCH}:status.json", env=box["env"])


def _lock(box: dict, age_seconds: int) -> Path:
    lock = box["data"] / ".git" / "refs" / "heads" / f"{BRANCH}.lock"
    lock.touch()
    then = time.time() - age_seconds
    os.utime(lock, (then, then))
    return lock


def test_a_stale_ref_lock_does_not_stop_the_publish(box):
    assert _publish(box, "one").returncode == 0
    lock = _lock(box, 3600)
    r = _publish(box, "two")
    assert r.returncode == 0, r.stderr
    assert _published(box) == "two"
    assert not lock.exists()


def test_a_live_gits_lock_is_left_alone(box):
    assert _publish(box, "one").returncode == 0
    lock = _lock(box, 0)
    r = _publish(box, "two")
    assert r.returncode != 0 and "cannot lock ref" in r.stderr
    assert lock.exists()
    assert _published(box) == "one"


def test_the_commit_never_detaches_its_gc(box):
    r = _publish(box, "one", GIT_TRACE="1")
    assert r.returncode == 0, r.stderr
    local = [
        line
        for line in r.stderr.splitlines()
        if "built-in: git maintenance run" in line and not line.startswith("remote:")
    ]
    assert local and all("--no-detach" in line for line in local), r.stderr
