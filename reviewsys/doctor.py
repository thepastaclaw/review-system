"""Environment checks: gh auth, claude launcher, skills repo, proxy model probes."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

from . import degraded, quota, status
from .config import Config
from .lane import (
    CLAUDE_SETTINGS,
    FIRST_REQUEST,
    TRANSCRIPT,
    FirstRequest,
    claude_projects_dir,
    exec_deny_profile,
    forget_session,
    new_session_id,
    sandbox_problem,
    save_transcript,
    session_files,
)

PROXY_URL = os.environ.get("REVIEWSYS_PROXY_URL", "http://127.0.0.1:8317")
LANE_PROBE_TIMEOUT_S = 180


def _ok(label: str, ok: bool, detail: str = "") -> bool:
    print(f"[{'ok' if ok else 'FAIL'}] {label}{(': ' + detail) if detail else ''}")
    return ok


def _first_line(r: subprocess.CompletedProcess[str]) -> str:
    """The first line a command said (stderr preferred), or "" when it said nothing."""
    said = (r.stderr or r.stdout).strip()
    return said.splitlines()[0] if said else ""


def _messages(model: str, key: str, *, stop: bool) -> tuple[int, bytes]:
    payload: dict[str, object] = {
        "model": model,
        "max_tokens": 8,
        "messages": [{"role": "user", "content": "say ok"}],
    }
    if stop:
        payload["stop_sequences"] = ["</block>"]
    req = urllib.request.Request(
        f"{PROXY_URL}/v1/messages",
        data=json.dumps(payload).encode(),
        headers={
            "x-api-key": key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=90) as resp:
            return int(resp.status), b""
    except urllib.error.HTTPError as exc:
        return int(exc.code), bytes(exc.read()[:4096])
    except (urllib.error.URLError, TimeoutError) as exc:
        return 0, str(exc).encode()


def probe_single_stop(model: str, key: str) -> tuple[bool, str]:
    """Reproducer for the 2026-08 CLIProxyAPI bug: a one-element stop_sequences array must be
    accepted. Some upstreams (Gemini via Antigravity, Meta) reject `stop` outright; Claude Code
    lanes never send one, so such a model passes if it answers a stop-free request."""
    status, err = _messages(model, key, stop=True)
    if status == 200:
        return True, "HTTP 200"
    lowered = err.lower()
    if b"stop" in lowered and b"not supported" in lowered:
        status, err = _messages(model, key, stop=False)
        if status == 200:
            return True, "HTTP 200 without stop (upstream rejects stop; lanes never send one)"
    return False, f"HTTP {status}: {err[:120]!r}"


# TODO(policy v12): these probes run neither `--json-schema` nor the isolated lane env
# (lane.LANE_ENV), so a v12 policy with `structured_output` / `lane_env_isolation` is not
# exercised here. Before flipping `structured_output`, add a probe per pool that answers
# through a small schema using `pattern`, `minimum` and `minItems` (schemas.py uses all
# three): whether cliproxy passes them through for Gemini, Muse and GLM, and whether those
# upstreams accept them, is unverified.
def probe_lane(model: str, claude_bin: str) -> tuple[bool, str]:
    """One real `claude --print` through the launcher: catches a model the launcher's
    allowlist rejects, which the HTTP probe cannot see."""
    argv = [
        claude_bin,
        "--bare",
        "--settings",
        CLAUDE_SETTINGS,
        "--permission-mode",
        "plan",
        "--model",
        model,
        "--effort",
        "low",
        "--output-format",
        "json",
        "--no-session-persistence",
        "--print",
        "Reply with exactly the word ok and nothing else.",
    ]
    env = {**os.environ, "GODEBUG": "netdns=go", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1"}
    try:
        r = subprocess.run(
            argv, capture_output=True, text=True, env=env, timeout=LANE_PROBE_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, str(exc)[:160]
    if r.returncode != 0:
        return False, _first_line(r)[:160] or f"exit {r.returncode}"
    try:
        out = json.loads(r.stdout)
    except json.JSONDecodeError:
        return False, "non-JSON output"
    if out.get("is_error"):
        return False, str(out.get("result"))[:160]
    return True, f"{out.get('duration_ms', '?')} ms"


def probe_resume(model: str, claude_bin: str) -> tuple[bool, str]:
    """Every lane keeps its session (`--session-id`) as its transcript, correction turns resume
    it (`--resume`), and a lane's opening turn keeps its first request: check all of it
    through the launcher, so a launcher that filters arguments or environment, a config dir
    the cleanup cannot see, or a Claude Code that stopped writing request bodies shows here,
    not as lanes silently missing their records."""
    sid = new_session_id()
    art = Path(tempfile.mkdtemp(prefix="reviewsys-doctor-"))
    first = FirstRequest(art)
    base = [
        claude_bin,
        "--bare",
        "--settings",
        CLAUDE_SETTINGS,
        "--permission-mode",
        "plan",
        "--model",
        model,
        "--effort",
        "low",
        "--output-format",
        "json",
    ]
    turns = (
        (["--session-id", sid], "Remember the word kumquat. Reply with exactly the word ok."),
        (["--resume", sid], "Which word did I ask you to remember? Reply with that word only."),
    )
    env = {**os.environ, "GODEBUG": "netdns=go", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1"}
    answer = ""
    try:
        for flags, prompt in turns:
            try:
                r = subprocess.run(
                    [*base, *flags, "--print", prompt],
                    capture_output=True,
                    text=True,
                    env={**env, **first.env} if flags[0] == "--session-id" else env,
                    timeout=LANE_PROBE_TIMEOUT_S,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                return False, f"{flags[0]}: {str(exc)[:140]}"
            if r.returncode != 0:
                return False, f"{flags[0]}: {_first_line(r)[:140] or f'exit {r.returncode}'}"
            try:
                answer = str(json.loads(r.stdout).get("result") or "")
            except (json.JSONDecodeError, AttributeError):
                return False, f"{flags[0]}: non-JSON output"
        if "kumquat" not in answer.lower():
            return False, f"resumed turn did not see the first one: {answer[:80]!r}"
        if not session_files(sid):
            # the launcher keeps sessions in a config dir the worker does not see: every
            # lane would leave its transcript behind, and gc could not find it either
            return False, f"session not under {claude_projects_dir()}: cleanup cannot see it"
        first.close()
        if not (art / FIRST_REQUEST).exists():
            return False, "no first request recorded (OTEL_LOG_RAW_API_BODIES, query_source sdk)"
        save_transcript(sid, art)
        if not (art / TRANSCRIPT).exists():
            return False, "transcript could not be saved"
        forget_session(sid)
        if session_files(sid):
            return False, "session could not be deleted"
        return True, "session kept, resumed, saved with its first request and deleted"
    finally:
        first.close()
        forget_session(sid)
        shutil.rmtree(art, ignore_errors=True)


def report_quota(cfg: Config, mgmt: quota.Management | None = None) -> bool:
    """One line per quota-gated Phase-1 rung: the account with the most left and its windows."""
    ok = True
    mgmt = mgmt or quota.Management()
    reserve = cfg.policy.quota_reserve
    for lm in cfg.policy.phase1_candidates:
        label = f"quota {lm.model}"
        ceiling = f"; used only up to {lm.use_up_to} effort" if lm.use_up_to else ""
        if lm.quota is None:
            _ok(label, True, "not gated (pay per token)" + ceiling)
            continue
        try:
            name = lm.quota.account or ""
            st = (
                quota.read_local(name, cfg.local_engines.get(name))
                if lm.quota.provider == "local"
                else quota.read(mgmt, lm.quota)
            )
        except quota.QuotaError as exc:
            ok &= _ok(label, False, str(exc) + ceiling)
            continue
        detail = f"{st.account}: {st.describe()}"
        if st.remaining < reserve:
            detail += f" (below the {round(reserve * 100)}% reserve; rung skipped)"
        _ok(label, True, detail + ceiling)
    return ok


def run(cfg: Config, *, probe_models: bool = True) -> bool:
    ok = True
    env = {**os.environ, "GODEBUG": "netdns=go"}
    r = subprocess.run(
        [cfg.gh_bin, "auth", "status"], capture_output=True, text=True, env=env, check=False
    )
    ok &= _ok("gh auth", r.returncode == 0, _first_line(r))
    r = subprocess.run(
        [cfg.gh_bin, "api", "rate_limit", "--jq", ".resources.core.remaining"],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
        check=False,
    )
    ok &= _ok(
        "gh api reachable",
        r.returncode == 0,
        f"remaining={r.stdout.strip()}" if r.returncode == 0 else r.stderr.strip()[:120],
    )
    ok &= _ok("claude launcher", Path(cfg.claude_bin).exists(), cfg.claude_bin)
    ok &= _ok("skills config", (cfg.skills_dir / "config.json").exists(), str(cfg.skills_dir))
    profile = exec_deny_profile(cfg.lane_deny_exec)
    if profile:
        problem = sandbox_problem(profile)
        ok &= _ok("lane sandbox", not problem, problem or f"{len(cfg.lane_deny_exec)} paths denied")
    else:
        _ok("lane sandbox", True, "off (deny_exec empty or no sandbox-exec): lanes may build")
    _ok(
        "review slots",
        True,
        f"{status.slots_summary(cfg, None)} (from config.toml)",
    )
    dp = cfg.policy.degraded
    if dp is None:
        _ok("degraded mode", True, "not configured: a primary-model outage fails runs")
    else:
        if dp.pauses:
            how = "pause mode: reviews pause while the primary models are out"
        else:
            subs = ", ".join(f"{k}->{v.model}" for k, v in dp.substitutes.items())
            how = f"stand-ins {subs}; phase1 effort cap {dp.phase1_effort_cap or 'none'}"
        if probe_models:
            exhausted, reason = degraded.probe(dp.sentinel)
            state = f"{'ACTIVE' if exhausted else 'inactive'} ({reason})"
        else:
            state = f"sentinel {dp.sentinel} not probed (--no-models)"
        _ok(
            "degraded mode",
            True,
            f"{state}; {how}",
        )
    if cfg.checks.enabled:
        from .checks import app_auth

        pem = cfg.checks.private_key
        mode = pem.stat().st_mode & 0o777 if pem.exists() else None
        ok &= _ok(
            "check runs App key",
            mode is not None and not mode & 0o077,
            f"{pem} mode {mode:o}" if mode is not None else f"{pem} missing",
        )
        try:
            app = app_auth(cfg).app()
            ok &= _ok("check runs App", True, f"{app.get('slug')} (id {app.get('id')})")
        except Exception as exc:
            ok &= _ok("check runs App", False, str(exc)[:200])
    else:
        _ok("check runs", True, "off ([checks] enabled = false)")
    from .shadow import doctor_line, export_root

    shadow = doctor_line(export_root())
    if shadow is not None:
        _ok("v12 shadow", True, shadow[1])  # informational: never fails production's doctor
    for rel in ("prompts/review-agent.md", "prompts/verifier-agent.md"):
        ok &= _ok(f"template {rel}", (cfg.skills_dir / rel).exists())
    for rc in cfg.repos:
        if rc.enabled:
            ok &= _ok(
                f"skill {rc.repo}",
                (cfg.skills_dir / rc.skill_path / "review.md").exists(),
                rc.skill_path,
            )
    for d in (cfg.work_dir, cfg.db_path.parent):
        try:
            d.mkdir(parents=True, exist_ok=True)
            ok &= _ok(f"writable {d}", os.access(d, os.W_OK))
        except OSError as exc:
            ok &= _ok(f"writable {d}", False, str(exc))
    if probe_models:
        key = degraded.client_key()
        if not key:
            ok &= _ok("proxy client key", False, "~/.cli-proxy-api/client-keys.json unreadable")
        else:
            models = {
                cfg.policy.phase1_reviewer.model,
                cfg.policy.phase1_verifier.model,
                cfg.policy.phase2_reviewer.model,
                cfg.policy.phase2_verifier.model,
                cfg.policy.repair_model,
                cfg.policy.selector_model,
            }
            if cfg.policy.triage:
                models.add(cfg.policy.triage.model)
            models.update(c.model for c in cfg.policy.phase1_candidates)
            models.update(t.phase2_model for t in cfg.policy.tiers.values() if t.phase2_model)
            if cfg.policy.degraded:
                models.update(s.model for s in cfg.policy.degraded.substitutes.values())
            if cfg.policy.comparison:
                models.add(cfg.policy.comparison.model)
            for m in sorted(models):
                good, detail = probe_single_stop(m, key)
                ok &= _ok(f"proxy model {m} (single stop_sequence)", good, detail)
        tier_models = {t.phase2_model for t in cfg.policy.tiers.values() if t.phase2_model}
        for m in sorted({cfg.policy.phase2_reviewer.model} | tier_models):
            good, detail = probe_resume(m, cfg.claude_bin)
            ok &= _ok(f"lane sessions ({m}: transcript, first request, resume)", good, detail)
        if cfg.policy.has_phase1_ladder:
            ok &= report_quota(cfg)
            for c in cfg.policy.phase1_candidates:
                good, detail = probe_lane(c.model, cfg.claude_bin)
                ok &= _ok(f"launcher lane {c.model}", good, detail)
    return bool(ok)
