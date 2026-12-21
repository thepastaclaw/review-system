"""Run one model lane via the `claude` CLI in a worktree and capture structured output."""

from __future__ import annotations

import contextlib
import dataclasses
import gzip
import hashlib
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .contract import parse_json_object
from .models import FailKind, ReviewError

log = logging.getLogger(__name__)

LaneRunner = Callable[["LaneSpec", Path, Path], "LaneResult"]
STRUCTURED_RETRIES_EXHAUSTED = "error_max_structured_output_retries"


class SchemaRetriesExhausted(ReviewError):
    """Claude Code gave up on a `--json-schema` answer: the model kept answering off-schema.
    Always a CONTRACT failure; its own type because the message quotes Claude Code's
    validation error, which may contain any word (`worker.LaneFailed` reads "exit" and "timed
    out" in a message as infrastructure)."""


STOP_POLL_SECONDS = 5  # how often a running lane checks `LaneSpec.should_stop`
PIPE_GRACE_SECONDS = 10  # after claude exits, how long a child may hold its pipes open
LANE_NICE = 10  # claude lanes run at low scheduling priority so CLIProxyAPI is never starved
# Plan mode otherwise enables Claude Code's separate LLM permission classifier.
# Scope the opt-out to Reviewsys; retain plan mode and ordinary permission rules.
CLAUDE_SETTINGS = json.dumps({"permissions": {"disableAutoMode": "disable"}})
# Sent on every request of a priority run's lanes (`[scheduling] fast_priority`): Claude Code
# adds ANTHROPIC_CUSTOM_HEADERS to each API call, and the box's CLIProxyAPI payload rule on
# this header sets OpenAI's `service_tier: priority` (Codex fast mode) for gpt models. Other
# providers ignore it. Fixed when the run starts, like the run's lane-pool rank.
FAST_TIER_ENV = {"ANTHROPIC_CUSTOM_HEADERS": "X-Reviewsys-Tier: priority"}
# a provider's content refusal, as Claude Code reports it ("API Error: 400 <this>"), lower case
REFUSAL_MARKERS = ("flagged for possible cybersecurity risk",)
# Every lane's environment: the proxied lanes resolve DNS in Go, and send no telemetry
BASE_LANE_ENV = {"GODEBUG": "netdns=go", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1"}
# Policy v12 lanes (`pipeline.lane_env_isolation`) add these. `--add-dir` re-enables CLAUDE.md
# discovery under `--bare`, which put the launcher's own global CLAUDE.md (commit/push rules
# for an implementation agent) plus git-status and commit-attribution reminders in front of
# every review prompt (~12k chars in the proxy request log, 2026-09-22). Lanes get exactly the
# context their prompt carries; the reviewed repo's CLAUDE.md reaches a prompt as evidence.
# Both names verified in the Claude Code 2.1.286 binary: DISABLE_CLAUDE_MDS (any non-empty
# value) skips managed, user, project, rules and nested CLAUDE.md loading; a true
# DISABLE_GIT_INSTRUCTIONS overrides the `includeGitInstructions` setting.
LANE_ENV = {"CLAUDE_CODE_DISABLE_CLAUDE_MDS": "1", "CLAUDE_CODE_DISABLE_GIT_INSTRUCTIONS": "1"}
SANDBOX_EXEC = "/usr/bin/sandbox-exec"
# A correction turn only re-emits an answer the lane already worked out: bounded well below
# the lane timeout, so two of them cannot triple a lane's wall clock
CORRECTION_TIMEOUT_SECONDS = 30 * 60
# (artifact dir, spec, "running" | None): how `run_with_corrections` tells the slot holder
# (lanepool.gated) that a correction turn started or ended abnormally, for the status page
TurnMark = Callable[[Path, "LaneSpec", str | None], None]
# What a lane leaves in its artifact dir beside prompt.md / stdout.json / lane-meta.json: its
# whole Claude Code session (`save_transcript`), any subagent sessions it ran, and the first
# request it sent (`FirstRequest`): the system prompt and tool schemas the model was given
TRANSCRIPT = "transcript.jsonl.gz"
SUBAGENT_TRANSCRIPTS = "subagents"
FIRST_REQUEST = "first-request.json.gz"


@dataclass(frozen=True, slots=True)
class LaneSpec:
    role: str
    agent: str
    model: str
    effort: str
    prompt: str
    cwd: Path
    add_dir: Path
    timeout_seconds: int
    claude_bin: str
    max_budget_usd: float | None = None
    # polled while the lane runs: True stops it (the run was cancelled, or a sibling lane of
    # the same phase failed and the phase is being abandoned)
    should_stop: Callable[[], bool] | None = None
    # asked while the lane waits for a pool slot or out a paused pool, never once it runs:
    # True takes it out of line unstarted (`LaneResult.left_line`), to run elsewhere
    leave_line: Callable[[], bool] | None = None
    parallel: bool = False  # a reviewer lane running beside its siblings (lanepool lines these up)
    # the lane-slot pool when it is not the model family's (comparison lanes: lanepool.COMPARE_POOL)
    pool: str | None = None
    # macOS sandbox profile the lane runs under ("" = none); see `exec_deny_profile`
    sandbox_profile: str = ""
    # set in the lane's environment on top of the worker's own, and Claude Code tools the
    # lane may not use (see `with_overrides`)
    # (an author lane's endpoint key is in it: never in the spec's repr)
    env: tuple[tuple[str, str], ...] = field(default=(), repr=False)
    disallowed_tools: tuple[str, ...] = ()
    # values cut out of everything the lane leaves behind (stdout.json, stderr.txt, the
    # result): an author lane's keys, should an upstream error ever quote one
    secrets: tuple[str, ...] = field(default=(), repr=False)
    # more directories the lane may read beside `cwd` and `add_dir` (sister repo checkouts)
    extra_dirs: tuple[Path, ...] = ()
    # Correction turns (see `run_with_corrections`). `session_id` (a UUID) makes the lane keep
    # its Claude Code session under that id instead of `--no-session-persistence`; with
    # `resume` the lane continues that session, `prompt` being the next user turn. `check` looks
    # at a finished turn and returns the follow-up prompt when its output must be corrected
    # (None: accept it); at most `corrections` follow-ups run.
    session_id: str = ""
    resume: bool = False
    check: Callable[[LaneResult], str | None] | None = None
    corrections: int = 0
    # LANE_ENV in the lane's environment (see `isolated`); correction turns, being copies of
    # the spec, keep it
    isolate_env: bool = False
    # JSON Schema the answer must match (`--json-schema`; schemas.py). Claude Code enforces it
    # client-side: the model answers through a `StructuredOutput` tool validated locally and
    # retried in-conversation, so it works for every model behind the proxy, and the answer
    # lands in the envelope's `structured_output`. Correction turns answer through it too.
    json_schema: dict[str, Any] | None = None


@dataclass(slots=True)
class LaneResult:
    exit_code: int | None
    stdout: str
    stderr: str
    duration_s: float
    tokens_in: int | None = None
    tokens_out: int | None = None
    timed_out: bool = False
    result_text: str = ""
    cost_usd: float | None = None
    turns: int | None = None
    subtype: str | None = None
    cancelled: bool = False  # stopped by `LaneSpec.should_stop`, not by the model or a timeout
    started: bool = True  # False: stopped while waiting for a lane slot, never ran
    left_line: bool = False  # never ran: `LaneSpec.leave_line` took it out of the slot line
    session_id: str | None = None  # the envelope's, when the CLI reported one
    structured: dict[str, Any] | None = None  # the envelope's schema-validated answer, if any
    errors: list[str] = field(default_factory=list)  # an error envelope's `errors`, if any
    api_error_status: int | None = None  # the envelope's upstream HTTP status, if a call failed
    # the correction turns run in this lane's session and slot after it, in order
    followups: list[LaneResult] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.exit_code == 0 and not self.timed_out and not self.cancelled

    @property
    def answered(self) -> bool:
        """The turn finished with an answer to judge: `ok`, or Claude Code gave up on the
        answer's schema. The latter is the model's broken answer, not a broken lane, so it
        gets correction turns in its session and the repair lane like any other."""
        return self.ok or (
            self.subtype == STRUCTURED_RETRIES_EXHAUSTED
            and not self.timed_out
            and not self.cancelled
        )

    @property
    def api_error(self) -> str:
        """The upstream error Claude Code reported for a failed call ("API Error: 429 ...").
        It lands in the envelope's `result` with `is_error`, not on stderr. Only set when the
        lane failed and the text is Claude Code's own API-error prefix, so it is never model
        output. "" otherwise."""
        text = self.result_text.strip()
        if self.exit_code != 0 and text.startswith("API Error"):
            return text.splitlines()[0][:500]
        return ""

    @property
    def refused(self) -> bool:
        """The provider refused the content, not the lane's own failure: OpenAI's cyber-risk
        filter ("This content was flagged for possible cybersecurity risk"), which trips at
        random on security reviews of real code (352 lane attempts in the 7 days to 2026-11-28,
        every one on gpt-6.2-astra or gpt-6.2-sol). Read from `api_error`, never model output."""
        err = self.api_error.lower()
        return any(marker in err for marker in REFUSAL_MARKERS)

    @property
    def infra_error(self) -> str:
        """Infrastructure error text for quota detection and disclosure: the API error when
        there is one, else stderr (a launcher crash). Never model output."""
        return "\n".join(x for x in (self.api_error, self.stderr or "") if x)

    @property
    def first_stderr_line(self) -> str:
        """The lane's first meaningful infrastructure error line (an upstream 429, a launcher
        crash), never model output. "" when it said nothing. Claude Code's own diagnostics
        (`[claude-code:...]`, printed for every proxied model) are skipped."""
        if self.api_error:
            return self.api_error
        for line in (self.stderr or "").splitlines():
            s = line.strip()
            if s and not s.startswith("[claude-code:"):
                return s
        return ""


def exec_deny_profile(paths: tuple[str, ...]) -> str:
    """A sandbox profile that allows everything except executing anything under `paths`
    (compilers, build systems, test runners), or "" when there is nothing to deny or no
    `sandbox-exec` (Linux CI). It is enforced by the kernel on every process the lane starts,
    so `./build_ios.sh` running cargo is stopped as surely as cargo itself. Each path is
    listed as given and resolved, so a symlink in the list still matches what exec sees."""
    if not paths or not os.path.exists(SANDBOX_EXEC):
        return ""
    seen: list[str] = []
    for raw in paths:
        p = os.path.expanduser(raw)
        for q in (p, os.path.realpath(p)):
            if q not in seen:
                seen.append(q)
    rules = " ".join(
        '(subpath "{}")'.format(q.replace("\\", "\\\\").replace('"', '\\"')) for q in seen
    )
    return f"(version 1) (allow default) (deny process-exec {rules})"


def sandbox_problem(profile: str) -> str:
    """Why `profile` cannot be applied ("" = it can): a malformed profile, or a worker that is
    itself inside a sandbox that refuses nesting ("sandbox_apply: Operation not permitted")."""
    try:
        r = subprocess.run(
            [SANDBOX_EXEC, "-p", profile, "/usr/bin/true"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return str(exc)
    return "" if r.returncode == 0 else (r.stderr.strip() or f"exit {r.returncode}")[:300]


def sandboxed(runner: LaneRunner, profile: str) -> LaneRunner:
    """`runner`, with every lane under `profile` (no change when it is ""). The profile is
    tried once, before the first lane: a sandbox that cannot start would otherwise fail every
    lane with an error that reads like the model's own."""
    if not profile:
        return runner
    checked: list[str] = []

    def run(spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        if not checked:
            checked.append(sandbox_problem(profile))
        if checked[0]:
            raise ReviewError(FailKind.INFRA, f"lane sandbox cannot start: {checked[0]}")
        return runner(dataclasses.replace(spec, sandbox_profile=profile), artifact_dir, worktree)

    return run


def isolated(runner: LaneRunner, on: bool) -> LaneRunner:
    """`runner`, with every lane's environment isolated (LANE_ENV) when `on`; unchanged when
    not. One switch for every lane of a run: reviewers, verifiers, prep, conversation, repair
    and their correction turns."""
    if not on:
        return runner

    def run(spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        return runner(dataclasses.replace(spec, isolate_env=True), artifact_dir, worktree)

    return run


def with_overrides(
    runner: LaneRunner, *, env: dict[str, str], disallowed_tools: tuple[str, ...] = ()
) -> LaneRunner:
    """`runner`, with `env` set in every lane's environment on top of the worker's own and
    `disallowed_tools` refused to every lane (no change when both are empty). `reviewsys
    replay` puts its pinned `gh` first on PATH and takes the web tools away this way."""
    if not env and not disallowed_tools:
        return runner
    pairs = tuple(env.items())

    def run(spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        spec = dataclasses.replace(
            spec,
            env=(*spec.env, *pairs),
            disallowed_tools=(*spec.disallowed_tools, *disallowed_tools),
        )
        return runner(spec, artifact_dir, worktree)

    return run


CUSTOM_HEADERS = "ANTHROPIC_CUSTOM_HEADERS"
REDACTED = "[redacted]"


def lane_env(spec: LaneSpec) -> dict[str, str]:
    """The environment a lane runs in: the worker's own (CLAUDE_CONFIG_DIR included, so a
    correction turn resumes its session where the first turn saved it) plus BASE_LANE_ENV,
    plus LANE_ENV for an isolated lane, plus the lane's own `env` (replay's pinned PATH, an
    author lane's endpoint). Later pairs win, except ANTHROPIC_CUSTOM_HEADERS: Claude Code
    sends one header per line, so the fast tier's and an author lane's both go out."""
    env = {**os.environ, **BASE_LANE_ENV, **(LANE_ENV if spec.isolate_env else {})}
    headers: list[str] = []
    for k, v in spec.env:
        if k == CUSTOM_HEADERS:
            headers += [line for line in v.splitlines() if line.strip()]
        else:
            env[k] = v
    if headers:
        env[CUSTOM_HEADERS] = "\n".join(dict.fromkeys(headers))
    return env


def redact(text: str, secrets: tuple[str, ...]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, REDACTED)
    return text


def session_args(spec: LaneSpec) -> list[str]:
    """Verified with Claude Code 2.1.286 (2026-10-01): `--bare --print --output-format json
    --session-id <uuid>` saves the session under that id (the envelope's `session_id` echoes
    it), and `--resume <uuid>` with the same flags continues it with the full earlier context
    (prompt cache included), from any cwd, keeping the id. A missing session exits 1 with "No
    conversation found with session ID" on stderr. `run_claude_lane` gives every lane a
    session id (its transcript is kept), so `--no-session-persistence` is only for a spec run
    some other way."""
    if spec.resume and spec.session_id:
        return ["--resume", spec.session_id]
    if spec.session_id:
        return ["--session-id", spec.session_id]
    return ["--no-session-persistence"]


def new_session_id() -> str:
    return str(uuid.uuid4())


def session_files(session_id: str) -> list[Path]:
    """Where Claude Code keeps a session: `<config dir>/projects/<cwd slug>/<id>.jsonl` (plus a
    `<id>/` directory for tool output it spilled), the config dir being `$CLAUDE_CONFIG_DIR` or
    `~/.claude` as the lane inherits it. Lanes run in per-run worktrees, so the slug is new per
    run; the id is looked up in every slug rather than re-deriving Claude Code's slug rules."""
    try:
        uuid.UUID(session_id)
    except ValueError:
        return []  # never glob with anything but a UUID
    projects = claude_projects_dir()
    if not projects.is_dir():
        return []
    return [*projects.glob(f"*/{session_id}.jsonl"), *projects.glob(f"*/{session_id}")]


def claude_projects_dir() -> Path:
    root = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude").expanduser()
    return root / "projects"


def project_slug(cwd: Path) -> str:
    """Claude Code's project directory name for a cwd: the resolved path with every
    character but ASCII letters and digits turned into `-` (2.1.286: /private/tmp/x/wt ->
    -private-tmp-x-wt)."""
    return re.sub(r"[^A-Za-z0-9]", "-", str(cwd.resolve()))


def forget_session(session_id: str) -> None:
    """Delete a lane's saved session once its turns are over (`save_transcript` has copied
    it into the lane's artifacts). The per-worktree project directory stays (the run's other
    lanes share it); gc removes it once empty, and any leftover."""
    for p in session_files(session_id):
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            with contextlib.suppress(OSError):
                p.unlink()


def save_transcript(session_id: str, artifact_dir: Path, secrets: tuple[str, ...] = ()) -> None:
    """Keep a lane's session as `artifact_dir/TRANSCRIPT`, before `forget_session` deletes
    it: every turn, tool call and tool result once, in order, correction turns included (they
    resume the same session). Subagent sessions (`<id>/subagents/*.jsonl`) go to
    `SUBAGENT_TRANSCRIPTS/`. The encrypted reasoning `signature` on thinking blocks (three
    quarters of a review's transcript, unreadable and incompressible) is replaced by its
    length, and every one of `secrets` (a lane's own key) by REDACTED. Tool output Claude Code spilled to `<id>/tool-results/` is not kept: the
    transcript holds what the model was shown. Never fails the lane."""
    files = session_files(session_id)
    copies = [(p, artifact_dir / TRANSCRIPT) for p in files if p.suffix == ".jsonl"][:1]
    copies += [
        (q, artifact_dir / SUBAGENT_TRANSCRIPTS / f"{q.name}.gz")
        for p in files
        if p.is_dir()
        for q in sorted((p / "subagents").glob("*.jsonl"))
    ]
    for src, dest in copies:
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            with src.open(encoding="utf-8", errors="replace") as fin, _gzip_to(dest, "wt") as out:
                for line in fin:
                    out.write(redact(_without_signatures(line), secrets))
        except OSError as exc:
            log.warning("lane transcript %s not saved to %s: %s", session_id, dest, exc)


def clear_lane_records(artifact_dir: Path) -> None:
    """Drop what an earlier lane left in a reused artifact dir (a stand-in retry of triage or
    selection reuses its attempt dir), so a transcript is never paired with another lane's
    prompt."""
    for name in (TRANSCRIPT, FIRST_REQUEST):
        with contextlib.suppress(OSError):
            (artifact_dir / name).unlink()
    shutil.rmtree(artifact_dir / SUBAGENT_TRANSCRIPTS, ignore_errors=True)


@contextlib.contextmanager
def _gzip_to(dest: Path, mode: str) -> Iterator[Any]:
    """gzip `dest` through a temporary file, so a worker killed mid-write leaves no truncated
    archive behind."""
    tmp = dest.with_name(dest.name + ".tmp")
    try:
        with gzip.open(tmp, mode, compresslevel=6) as out:
            yield out
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)


def _without_signatures(line: str) -> str:
    if '"signature"' not in line:
        return line
    try:
        entry = json.loads(line)
    except json.JSONDecodeError:
        return line
    message = entry.get("message") if isinstance(entry, dict) else None
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, list):
        return line
    for block in content:
        sig = block.get("signature") if isinstance(block, dict) else None
        if isinstance(sig, str) and sig:
            block["signature"] = f"<{len(sig)} bytes removed>"
    return json.dumps(entry, ensure_ascii=False, separators=(",", ":")) + "\n"


class FirstRequest:
    """Keep a lane's first request as `artifact_dir/FIRST_REQUEST`: the exact system prompt,
    tool schemas and opening messages the model was given, which the transcript does not
    record. Claude Code writes request bodies with `OTEL_LOG_RAW_API_BODIES=file:<dir>`
    (verified with 2.1.280: one `<id>.request.json` / `<id>.response.json` per call and an
    `index.jsonl` line naming each pair as its response lands; thinking text redacted, no
    headers). Every later body is the whole conversation again, so once the index names the
    first main-thread call (`query_source` "sdk") it is kept, the rest deleted and the
    directory made read-only: Claude Code's further writes fail quietly (verified: exit 0,
    nothing on stdout or stderr). The directory is a temporary one outside the run dir, where
    no lane can read another's bodies. `poll` runs while the lane runs, `close` at the end;
    neither ever fails the lane."""

    def __init__(self, artifact_dir: Path) -> None:
        self.dest = artifact_dir / FIRST_REQUEST
        self.dir = Path(tempfile.mkdtemp(prefix="reviewsys-bodies-"))
        self.done = False

    @property
    def env(self) -> dict[str, str]:
        return {"OTEL_LOG_RAW_API_BODIES": f"file:{self.dir}"}

    def poll(self) -> None:
        if self.done:
            return
        first = _first_request(self.dir)
        if first is None:
            return
        self.done = True
        try:
            with first.open("rb") as fin, _gzip_to(self.dest, "wb") as out:
                shutil.copyfileobj(fin, out)
        except OSError as exc:
            log.warning("first request not kept in %s: %s", self.dest.parent, exc)
        for p in self.dir.iterdir():
            with contextlib.suppress(OSError):
                p.unlink()
        with contextlib.suppress(OSError):
            self.dir.chmod(0o500)

    def close(self) -> None:
        try:
            self.poll()
        finally:
            with contextlib.suppress(OSError):
                self.dir.chmod(0o700)
            shutil.rmtree(self.dir, ignore_errors=True)


def _first_request(bodies: Path) -> Path | None:
    """The first main-thread request the index names, or None (no response yet). Only "sdk"
    calls count: a renamed source keeps nothing rather than some side call's prompt, and
    `reviewsys doctor` says so."""
    with contextlib.suppress(OSError):
        for line in (bodies / "index.jsonl").read_text(encoding="utf-8").splitlines():
            with contextlib.suppress(json.JSONDecodeError):
                entry = json.loads(line)
                if not isinstance(entry, dict) or entry.get("query_source") != "sdk":
                    continue
                name = entry.get("request_file")
                if isinstance(name, str) and name and Path(name).name == name:
                    path = bodies / name
                    return path if path.is_file() else None
    return None


def run_with_corrections(
    runner: LaneRunner,
    spec: LaneSpec,
    artifact_dir: Path,
    worktree: Path,
    mark: TurnMark | None = None,
) -> LaneResult:
    """Run the lane, then up to `spec.corrections` correction turns in its own session while
    `spec.check` asks for one: the model that wrote the answer, with everything it read still
    in context, is told what was wrong and answers again. Each turn is a whole `runner` call
    (same model, effort, launcher, sandbox, stop polling), with its own artifacts in
    `correction-<n>/` and a timeout of at most CORRECTION_TIMEOUT_SECONDS. Called by the slot
    holder (lanepool.gated), so the corrections run in the lane's slot: never released, never
    lined up again. A turn that did not finish (failed, timed out, stopped; see
    `LaneResult.answered`) ends the corrections; the caller reads every turn in `followups`
    and decides. The saved session is kept in `artifact_dir` (`save_transcript`) and deleted
    at the end however it went."""
    try:
        res = runner(spec, artifact_dir, worktree)
        turn = res
        while (
            spec.check is not None
            and spec.session_id
            and turn.answered
            and len(res.followups) < spec.corrections
        ):
            prompt = spec.check(turn)
            if prompt is None or (spec.should_stop is not None and spec.should_stop()):
                break
            n = len(res.followups) + 1
            follow = dataclasses.replace(
                spec,
                prompt=prompt,
                resume=True,
                check=None,
                corrections=0,
                timeout_seconds=min(spec.timeout_seconds, CORRECTION_TIMEOUT_SECONDS),
            )
            turn_dir = artifact_dir / f"correction-{n}"
            if mark is not None:
                mark(turn_dir, follow, "running")
            try:
                turn = runner(follow, turn_dir, worktree)
            except BaseException:
                if mark is not None:
                    mark(turn_dir, follow, None)
                raise
            res.followups.append(turn)
    finally:
        if spec.session_id:
            save_transcript(spec.session_id, artifact_dir, spec.secrets)
            forget_session(spec.session_id)
    return res


def argv_for(spec: LaneSpec) -> list[str]:
    """The lane's command line, under `nice`: review lanes are batch work and the proxies they
    talk to must win the CPU. (Not `preexec_fn=os.nice`: that runs Python in the forked child,
    which can deadlock now that a worker starts lanes from several threads.)"""
    sandbox = [SANDBOX_EXEC, "-p", spec.sandbox_profile] if spec.sandbox_profile else []
    argv = [
        *sandbox,
        "nice",
        "-n",
        str(LANE_NICE),
        spec.claude_bin,
        "--bare",
        "--settings",
        CLAUDE_SETTINGS,
        "--permission-mode",
        "plan",
        "--model",
        spec.model,
        "--effort",
        spec.effort,
        "--add-dir",
        str(spec.add_dir),
        *(str(d) for d in spec.extra_dirs),
        "--output-format",
        "json",
        *(["--disallowedTools", ",".join(spec.disallowed_tools)] if spec.disallowed_tools else []),
        *session_args(spec),
        "--print",
    ]
    if spec.max_budget_usd:
        argv += ["--max-budget-usd", f"{spec.max_budget_usd:.2f}"]
    if spec.json_schema is not None:
        argv += ["--json-schema", json.dumps(spec.json_schema, separators=(",", ":"))]
    return argv


def run_claude_lane(spec: LaneSpec, artifact_dir: Path, _unused: Path) -> LaneResult:
    """Spawn `claude` in the worktree with the prompt on stdin. Same process group as the worker
    so a group kill takes the lane down with us. A lane's opening turn keeps its first request
    (`FirstRequest`; a resumed turn's first request is the whole session again); a lane
    without a session id gets one of its own, saved into `artifact_dir` and deleted with the
    turn (a correctable lane's session belongs to `run_with_corrections`, which saves it once
    all its turns are in)."""
    own = not spec.session_id
    if own:
        spec = dataclasses.replace(spec, session_id=new_session_id())
    first = None
    if not spec.resume:
        clear_lane_records(artifact_dir)
        first = FirstRequest(artifact_dir)
    try:
        return _run_turn(spec, artifact_dir, first)
    finally:
        if first is not None:
            first.close()
        if own:
            save_transcript(spec.session_id, artifact_dir, spec.secrets)
            forget_session(spec.session_id)


def _run_turn(spec: LaneSpec, artifact_dir: Path, first: FirstRequest | None) -> LaneResult:
    artifact_dir.mkdir(parents=True, exist_ok=True)
    (artifact_dir / "prompt.md").write_text(spec.prompt, encoding="utf-8")
    env = lane_env(spec)
    if first is not None:
        env.update(first.env)
    t0 = time.monotonic()
    proc = subprocess.Popen(
        argv_for(spec),
        cwd=str(spec.cwd),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    timed_out = cancelled = False
    deadline = t0 + spec.timeout_seconds
    stdin: str | None = spec.prompt
    exited_at: float | None = None
    while True:
        try:
            # a retried communicate() loses no output; the input is only sent the first time
            out, err = proc.communicate(
                stdin, timeout=max(0.0, min(STOP_POLL_SECONDS, deadline - time.monotonic()))
            )
            break
        except subprocess.TimeoutExpired as exc:
            stdin = None
            if first is not None:
                first.poll()
            if proc.poll() is not None:
                # claude is done but a tool it started still holds the pipes: keep what it
                # wrote rather than waiting out the deadline for an EOF that is not coming
                exited_at = exited_at or time.monotonic()
                if time.monotonic() - exited_at >= PIPE_GRACE_SECONDS:
                    out, err = _decoded(exc)
                    _close_pipes(proc)
                    break
                continue
            cancelled = bool(spec.should_stop and spec.should_stop())
            timed_out = not cancelled and time.monotonic() >= deadline
            if cancelled or timed_out:
                out, err = _terminate(proc, exc)
                break
    dur = time.monotonic() - t0
    out, err = redact(out or "", spec.secrets), redact(err or "", spec.secrets)
    (artifact_dir / "stdout.json").write_text(out or "", encoding="utf-8")
    (artifact_dir / "stderr.txt").write_text(err or "", encoding="utf-8")
    res = LaneResult(
        exit_code=proc.returncode,
        stdout=out or "",
        stderr=err or "",
        duration_s=dur,
        timed_out=timed_out,
        cancelled=cancelled,
    )
    _extract_result(res)
    (artifact_dir / "lane-meta.json").write_text(
        json.dumps(
            {
                "exit_code": res.exit_code,
                "duration_s": round(dur, 1),
                "timed_out": timed_out,
                "cancelled": cancelled,
                "tokens_in": res.tokens_in,
                "tokens_out": res.tokens_out,
                "cost_usd": res.cost_usd,
                "turns": res.turns,
                "subtype": res.subtype,
                "session_id": res.session_id,
                "argv": argv_for(spec),
            },
            indent=1,
        )
    )
    return res


def _decoded(exc: subprocess.TimeoutExpired) -> tuple[str, str]:
    """The output a timed-out communicate() had collected so far (it is cumulative)."""

    def text(b: bytes | str | None) -> str:
        return b.decode("utf-8", "replace") if isinstance(b, bytes) else (b or "")

    return text(exc.output), text(exc.stderr)


def _close_pipes(proc: subprocess.Popen[str]) -> None:
    for pipe in (proc.stdout, proc.stderr):
        if pipe is not None:
            pipe.close()
    proc.wait()


def _terminate(proc: subprocess.Popen[str], last: subprocess.TimeoutExpired) -> tuple[str, str]:
    """SIGTERM, then SIGKILL, and whatever output there is. A tool the lane started (a build,
    a test run) can outlive it and keep the pipes open, so the last wait is bounded too:
    the lane is stopped either way, its partial output is only diagnostics."""
    proc.send_signal(signal.SIGTERM)
    try:
        return proc.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    try:
        return proc.communicate(timeout=15)
    except subprocess.TimeoutExpired as exc:
        _close_pipes(proc)
        (out, err), (last_out, last_err) = _decoded(exc), _decoded(last)
        return out or last_out, err or last_err


def _extract_result(res: LaneResult) -> None:
    """claude --output-format json wraps the model's text in {"result": ..., "usage": {...}}.
    Error envelopes (budget exhausted, max turns) carry usage/cost but no `result`."""
    text = res.stdout.strip()
    if not text:
        return
    try:
        env = json.loads(text)
    except json.JSONDecodeError:
        res.result_text = text
        return
    if not isinstance(env, dict) or ("result" not in env and env.get("type") != "result"):
        res.result_text = text
        return
    res.result_text = str(env.get("result") or "")
    structured = env.get("structured_output")
    if isinstance(structured, dict):
        res.structured = structured
    errors = env.get("errors")
    if isinstance(errors, list):
        res.errors = [str(e) for e in errors if e]
    status = env.get("api_error_status")
    if env.get("is_error") and isinstance(status, int) and not isinstance(status, bool):
        res.api_error_status = status
    usage = env.get("usage") or {}
    if isinstance(usage, dict):
        res.tokens_in = int(usage.get("input_tokens") or 0) + int(
            usage.get("cache_read_input_tokens") or 0
        )
        res.tokens_out = int(usage.get("output_tokens") or 0)
    cost = env.get("total_cost_usd")
    if isinstance(cost, int | float):
        res.cost_usd = round(float(cost), 4)
    turns = env.get("num_turns")
    if isinstance(turns, int):
        res.turns = turns
    subtype = env.get("subtype")
    if subtype:
        res.subtype = str(subtype)
    sid = env.get("session_id")
    if isinstance(sid, str) and sid:
        res.session_id = sid
    if env.get("is_error"):
        res.exit_code = res.exit_code or 1


def lane_output(res: LaneResult) -> dict[str, Any]:
    """A finished lane's answer: the envelope's schema-validated `structured_output` when it
    has one, else the JSON object in its text (a lane without a schema, or one that answered
    in prose anyway: the correction turns and the repair lane take it from there)."""
    if res.cancelled:
        raise ReviewError(FailKind.INFRA, "lane stopped before it finished")
    if res.timed_out:
        raise ReviewError(FailKind.INFRA, "lane timed out")
    if res.exit_code != 0:
        if res.subtype == STRUCTURED_RETRIES_EXHAUSTED:
            # Claude Code's own account ("Failed to provide valid structured output after 5
            # attempts - last StructuredOutput error: ..."): what a correction turn must fix
            said = res.errors[0][:400] if res.errors else f"after {res.turns or '?'} turns"
            raise SchemaRetriesExhausted(FailKind.CONTRACT, f"no schema-valid answer: {said}")
        if res.subtype and res.subtype.startswith("error_"):
            raise ReviewError(
                FailKind.INFRA,
                f"lane {res.subtype.removeprefix('error_')} after {res.turns or '?'} turns, ${res.cost_usd or '?'}",
            )
        raise ReviewError(
            FailKind.INFRA,
            f"lane exit {res.exit_code}: {(res.first_stderr_line or res.result_text)[:200]}",
        )
    if res.structured is not None:
        return dict(res.structured)
    return parse_json_object(res.result_text)


def prompt_sha(prompt: str) -> str:
    return hashlib.sha256(prompt.encode("utf-8")).hexdigest()[:16]
