"""Configuration: a TOML file for runtime knobs plus the skills repo's config.json.

The skills repo (thepastaclaw/skills) remains the source of truth for repos,
specialists, model policy and prompts. reviewsys reads it read-only.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import logging
import os
import re
import tomllib
from dataclasses import dataclass, field
from datetime import UTC
from pathlib import Path
from typing import Any

from .db import fmt_ts, parse_ts

log = logging.getLogger(__name__)

DEFAULT_CONFIG_PATH = Path(
    os.environ.get("REVIEWSYS_CONFIG", "~/.reviewsys/config.toml")
).expanduser()


QUOTA_PROVIDERS = ("antigravity", "zai", "local")


@dataclass(frozen=True, slots=True)
class QuotaSource:
    """Which subscription's remaining quota gates a candidate model (read by `quota.py`)."""

    provider: str  # one of QUOTA_PROVIDERS
    group: str | None = None  # antigravity quota group, e.g. "Gemini Models"
    # antigravity: credential email; zai: proxy provider name; local: `[local_engines.<name>]`
    account: str | None = None


@dataclass(frozen=True, slots=True)
class LocalEngine:
    """`[local_engines.<name>]`: an inference server of our own behind a Phase-1 rung. It has
    room while its metrics page answers, it runs fewer than `max_requests` requests (other
    users' included) and no review lane waits in lane pool `pool`."""

    metrics_url: str
    max_requests: int = 10
    pool: str = ""


@dataclass(frozen=True, slots=True)
class LaneModel:
    agent: str
    model: str
    effort: str = "high"  # for a Phase-1 ladder rung: the cap the tier effort is clamped to
    quota: QuotaSource | None = None  # None: never gated (pay-per-token)
    # for a Phase-1 ladder rung: only eligible when the effort it would run at (the tier's
    # effort clamped to `effort`) is at most this. Differs from `effort` (which clamps): a rung
    # above its ceiling is passed over entirely, for models that are fine at moderate effort
    # but far too slow at the top of the scale. Never allowed on the last rung, which must
    # always be able to run Phase 1.
    use_up_to: str | None = None
    # for a Phase-1 ladder rung: how long one lane may run (None = `lane_timeout_minutes`) and
    # how often it is tried before the run moves to the next rung
    timeout_minutes: int | None = None
    attempts: int = 2
    # set on a lane that runs on a degraded-mode stand-in: the primary model it replaces
    substitute_for: str | None = None


EFFORT_LEVELS = ("low", "medium", "high", "xhigh", "max")


def min_effort(a: str, b: str) -> str:
    """The lower of two effort levels."""
    return min(a, b, key=EFFORT_LEVELS.index)


@dataclass(frozen=True, slots=True)
class TierEffort:
    """Reviewer effort for one triage tier. `phase2=None` means Phase 2 is skipped.

    `single_stage`: no blocker gate between the phases. The Phase-1 reviewers (on their
    ladder model) run beside the Phase-2 reviewers and the final verifier weighs both, for
    changes whose authors are expected to have reviewed them closely already, where the
    gate only adds latency. Needs a Phase 2 (`phase2` set).

    `phase2_model`: the model this tier's Phase-2 reviewers run on instead of the policy's
    Phase-2 reviewer model. The verifiers keep their own models."""

    phase1: str
    phase2: str | None
    single_stage: bool = False
    phase2_model: str | None = None


# severity -> points; nitpicks never count toward the gate
DEFAULT_GATE_WEIGHTS = {"blocking": 3, "suggestion": 1, "nitpick": 0}


@dataclass(frozen=True, slots=True)
class GatePolicy:
    """When Phase 1 holds Phase 2 back: the verified Phase-1 findings are scored by severity
    and Phase 2 is deferred only when the total is above `block_above`. Without a gate
    policy, any verified blocker defers Phase 2 (the pre-v0.21 rule)."""

    block_above: int
    weights: dict[str, int] = field(default_factory=lambda: dict(DEFAULT_GATE_WEIGHTS))

    def points(self, severities: list[str]) -> int:
        return sum(self.weights.get(s, 0) for s in severities)


@dataclass(frozen=True, slots=True)
class Substitute:
    """A stand-in model for one primary model while that primary is unavailable."""

    model: str
    effort_cap: str | None = None  # the stand-in's top effort (e.g. no `max` on the tier)


@dataclass(frozen=True, slots=True)
class DegradedPolicy:
    """What the pipeline does when the primary (OpenAI) models are out of quota or down.

    `sentinel` is probed periodically; while it answers 429 (or an operator forces the mode
    on) the pipeline acts in one of two modes.

    With `substitutes` (stand-in mode) every lane whose model is in `substitutes` runs on its
    stand-in, Phase 1 is capped at `phase1_effort_cap` so the included-quota rungs stay
    eligible, and everything published says so. A lane that hits a quota failure on a
    primary model mid-run switches the rest of the run the same way. The backlog rule is
    unchanged by the mode (`backlog_skip_phase1`): a deep queue still goes straight to Phase
    2, because the slow Phase-1 rungs are exactly what a backlog cannot afford. Set it false
    to trade throughput for the cross-model check.

    Without them (pause mode, `pauses`) nothing runs on a stand-in: the system is paused.
    No new run starts, and a lane on the sentinel's model family waits until the primary
    models answer again, so a review is only ever done by the models its process calls
    for. `phase1_effort_cap` and `backlog_skip_phase1` have no effect in this mode."""

    sentinel: str
    substitutes: dict[str, Substitute]
    phase1_effort_cap: str | None = None
    backlog_skip_phase1: bool = True  # the backlog rule still applies: a deep queue skips Phase 1
    label: str = "degraded"

    @property
    def pauses(self) -> bool:
        """Pause mode: no stand-ins, so an outage of the primary models pauses reviewing."""
        return not self.substitutes

    def resolve(self, lm: LaneModel) -> LaneModel:
        """`lm` on its stand-in (effort capped), or unchanged when it has none."""
        sub = self.substitutes.get(lm.model)
        if sub is None or lm.substitute_for is not None:
            return lm
        effort = min_effort(lm.effort, sub.effort_cap) if sub.effort_cap else lm.effort
        return dataclasses.replace(lm, model=sub.model, effort=effort, substitute_for=lm.model)

    def phase1_effort(self, effort: str) -> str:
        return min_effort(effort, self.phase1_effort_cap) if self.phase1_effort_cap else effort


@dataclass(frozen=True, slots=True)
class ComparisonPolicy:
    """Run a second model beside the primary one on a sample of runs, to compare them.

    On a selected run every Phase-2 reviewer lane (general and each specialist; not the fresh
    final pass) also runs on `model`. The verifier sees both sets under neutral labels, so the
    findings it keeps show what each model contributes (`reviewsys compare`). A comparison
    lane never fails or holds up the run and never flips it into degraded mode (see
    `worker._reviewer_lanes`). Selection is a stable hash of the head, so a retried run makes
    the same choice. Never in degraded mode (both would run on the same stand-in) or on
    audits."""

    model: str
    tiers: tuple[str, ...]
    fraction: float  # of the runs in `tiers`, 0..1

    def selects(self, repo: str, number: int, sha: str, tier: str) -> bool:
        if tier not in self.tiers:
            return False
        digest = hashlib.sha256(f"{repo}#{number}@{sha}".encode()).digest()
        return int.from_bytes(digest[:8], "big") / 2**64 < self.fraction


# ---- policy v12 (`review_model_policy.pipeline`) ----
#
# Every field below defaults to today's (v11) behavior, so a pipeline block switches on only
# what it names. Allowed values are listed in full, the default (v11) first: a typo in an eval
# flag must fail the load, never run the arm it was not meant to.
PIPELINE_VERSIONS = ("v12",)
ANCHORING_MODES = ("anchored", "unanchored")
VERIFIER_CONTRACTS = ("v11", "v12")
CONFIRMATION_TRIGGERS = ("rereview", "no_blockers", "off")
LATE_NONBLOCKING_MODES = ("post", "note")


@dataclass(frozen=True, slots=True)
class FinderPolicy:
    """`pipeline.finders`. `anchoring`: "anchored" = reviewer lanes get the prior-findings
    checklist and reconcile it (v11); "unanchored" = finder lanes on the candidate contract,
    no checklist, only the settled list (v12 design §2.1; `prompts.finder_prompt`)."""

    anchoring: str = "anchored"


@dataclass(frozen=True, slots=True)
class ThreadsPolicy:
    """`pipeline.threads`. `lane`: one thread lane beside the finders owns every open issue's
    status and reply, replacing the reviewers' and verifier's reconciliation and
    `step_converse` (v12 design §2.4; `worker._start_thread_lane`, `step_threads`); false =
    v11. Needs `verifier.contract` "v12" (the verifier no longer reconciles)."""

    lane: bool = False


@dataclass(frozen=True, slots=True)
class VerifierPolicy:
    """`pipeline.verifier`. `contract`: "v11" = today's verifier output; "v12" = per-candidate
    verdicts matched to the ledger, with the code rules deciding (v12 design §2.2-2.3;
    `worker._verify12`, `rules.py`). Needs unanchored finders (candidate ids) and the thread
    lane (open issues are no longer reconciled anywhere else)."""

    contract: str = "v11"


@dataclass(frozen=True, slots=True)
class ConfirmationPolicy:
    """`pipeline.confirmation`: the second, unanchored pass before an approval (v12 design
    §2.5). `trigger`: "rereview" = today's fresh-final (re-reviews whose verified set has no
    blocker), "no_blockers" = every round with no standing blocker on a full-strength run,
    "off" = never. `roles`: the reviewer roles it reruns; None = every selected role (today).
    Under verifier contract "v11" only "rereview" runs (today's fresh-final, `roles` ignored);
    under "v12" `worker._confirm12` runs it on the trigger's rounds."""

    roles: tuple[str, ...] | None = None
    trigger: str = "rereview"


@dataclass(frozen=True, slots=True)
class PipelinePolicy:
    """`review_model_policy.pipeline`: policy v12, switched on piece by piece. Absent (every
    v11 config): None, and nothing below applies. Present, it always means the harness stamps
    the echo fields (`review_phase`, `head_sha`) instead of asking lanes for them; every other
    behavior is opted into by its own field, each defaulting to v11.

    `lane_env_isolation`: lanes run without CLAUDE.md discovery or Claude Code's git
    instructions (`lane.LANE_ENV`); the reviewed repo's own agent guidance (CLAUDE.md,
    AGENTS.md at the worktree root) reaches the reviewer and verifier prompts as evidence
    instead (`prompts.repo_guidance`).
    `structured_output`: a lane given a schema (`schemas.py`) answers through `--json-schema`
    (`worker._run_checked_lane(schema=...)`): the v12 finder, verifier and thread lanes pass
    one, and their prompts then ask for the StructuredOutput tool instead of raw JSON text.
    `late_nonblocking` (owner decision D2): "post" = later-round suggestions on lines unchanged
    since the last final review post as today; "note" = a collapsed note that does not hold
    APPROVE (needs verifier contract "v12").

    JSON shape (every key but `version` optional):
        {"version": "v12", "lane_env_isolation": true, "structured_output": true,
         "finders": {"anchoring": "unanchored"}, "threads": {"lane": true},
         "verifier": {"contract": "v12"},
         "confirmation": {"roles": ["general", "security-auditor"], "trigger": "no_blockers"},
         "late_nonblocking": "post"}
    The block sits inside `review_model_policy`, so the policy fingerprint covers it."""

    version: str
    lane_env_isolation: bool = False
    structured_output: bool = False
    finders: FinderPolicy = field(default_factory=FinderPolicy)
    threads: ThreadsPolicy = field(default_factory=ThreadsPolicy)
    verifier: VerifierPolicy = field(default_factory=VerifierPolicy)
    confirmation: ConfirmationPolicy = field(default_factory=ConfirmationPolicy)
    late_nonblocking: str = "post"


@dataclass(frozen=True, slots=True)
class ModelPolicy:
    name: str
    fingerprint: str
    phase1_reviewer: LaneModel
    phase1_verifier: LaneModel
    phase2_reviewer: LaneModel
    phase2_verifier: LaneModel
    repair_model: str
    selector_model: str
    phase2_enabled: bool = True
    # ordered Phase-1 ladder: the first candidate with quota left runs; `phase1_reviewer`
    # stays the declared default (its effort seeds the tier table). Never empty.
    phase1_candidates: tuple[LaneModel, ...] = ()
    quota_reserve: float = 0.15  # fraction of every quota window a candidate must have left
    # complexity triage: None = not configured, every PR is `fallback_tier`
    triage: LaneModel | None = None
    tiers: dict[str, TierEffort] = field(default_factory=dict)
    fallback_tier: str = "normal"
    # answers human replies on an already-reviewed commit (see converse.py); None = the
    # Phase-2 reviewer model at high effort under the agent name `conversation`
    conversation: LaneModel | None = None
    # stand-ins while the primary models are unavailable; None = no degraded mode, a run
    # whose primary model is down fails as before
    degraded: DegradedPolicy | None = None
    # a second model run beside the primary on a sample of runs; None = never
    comparison: ComparisonPolicy | None = None
    # specialists Phase 1 runs beside `general` (when the selector picked them); None = every
    # selected specialist. Phase 2 runs every selected specialist not in `phase2_exclude_repos`.
    phase1_specialists: tuple[str, ...] | None = None
    # how many verified Phase-1 findings defer Phase 2; None = any blocker does
    phase1_gate: GatePolicy | None = None
    # policy v12, piece by piece; None = v11 (see PipelinePolicy)
    pipeline: PipelinePolicy | None = None

    @property
    def stamps_echo_fields(self) -> bool:
        """Policy v12: lanes are not asked for `review_phase` / `head_sha`; the harness
        stamps them on every reviewer and verifier answer."""
        return self.pipeline is not None

    @property
    def isolates_lane_env(self) -> bool:
        return self.pipeline is not None and self.pipeline.lane_env_isolation

    @property
    def structured_output(self) -> bool:
        return self.pipeline is not None and self.pipeline.structured_output

    @property
    def unanchored(self) -> bool:
        """Policy v12 finder lanes: candidate contract, no prior checklist (B1)."""
        return self.pipeline is not None and self.pipeline.finders.anchoring == "unanchored"

    @property
    def thread_lane(self) -> bool:
        """Policy v12 thread lane owns every open issue's status and reply (B2)."""
        return self.pipeline is not None and self.pipeline.threads.lane

    @property
    def verifier_v12(self) -> bool:
        """Policy v12 verify+match lanes, code rules and the ledger verdict (B3)."""
        return self.pipeline is not None and self.pipeline.verifier.contract == "v12"

    @property
    def confirmation_trigger(self) -> str:
        """When policy v12's confirmation pass runs ("off" without a pipeline block)."""
        return self.pipeline.confirmation.trigger if self.pipeline is not None else "off"

    @property
    def has_phase1_ladder(self) -> bool:
        """More than one rung, so which one ran is worth recording and disclosing."""
        return len(self.phase1_candidates) > 1

    @property
    def conversation_lane(self) -> LaneModel:
        return self.conversation or LaneModel(
            agent="conversation", model=self.phase2_reviewer.model, effort="high"
        )

    @property
    def ci_check_lane(self) -> LaneModel:
        """The lane that judges a CI failure after an APPROVE (ci.py): the cheap side-lane
        model triage and prep run on, or without triage the selector model at low effort."""
        return self.triage or LaneModel(agent="ci-check", model=self.selector_model, effort="low")

    def phase2_lane(self, effort: TierEffort) -> LaneModel:
        """The Phase-2 reviewer lane for a tier: its model (if it names one) at its effort."""
        lm = self.phase2_reviewer
        if effort.phase2_model:
            lm = dataclasses.replace(lm, model=effort.phase2_model)
        return dataclasses.replace(lm, effort=effort.phase2) if effort.phase2 else lm

    def tier_effort(self, tier: str) -> TierEffort:
        default = TierEffort(phase1=self.phase1_reviewer.effort, phase2=self.phase2_reviewer.effort)
        return self.tiers.get(tier) or self.tiers.get(self.fallback_tier) or default


@dataclass(frozen=True, slots=True)
class RepoConfig:
    repo: str
    skill_path: str
    enabled: bool
    disabled_reason: str | None = None
    # False: reviews of this repo skip Phase 1 and go straight to Phase 2 (measured to add
    # next to nothing there); disclosed in the review like the backlog rule
    phase1: bool = True
    # other repos (`owner/name`) whose default branch the review context checks out beside
    # the ones the repo's Cargo.lock pins (see sister.py), e.g. platform -> dashpay/tenderdash
    sister_repos: tuple[str, ...] = ()
    # the repos (`owner/name`) this one backports from, itself included when it backports its
    # own changes to release branches, e.g. dash -> bitcoin/bitcoin, dashpay/dash. The project
    # tracks every change of theirs it has not taken, so a maintainer may defer a backport's
    # missing follow-up to one of them without a tracking issue (`converse.upstream_followup`)
    upstream_repos: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Specialist:
    id: str
    prompt: str
    repos: tuple[str, ...]
    description: str
    always_run: bool = False
    trigger_hint: str | None = None
    phase2_exclude_repos: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AuditConfig:
    """The audit queue: post-merge reviews of PRs merged without a clean review (audit.py).

    Audit runs only ever use capacity live review leaves idle: none starts while a live head
    is waiting to start, and their lanes line up behind every live lane in each model pool
    (lanepool.py). `max_concurrent` is the steady state (one at a time); raise it on the box
    to drain a backfill."""

    enabled: bool = True
    max_concurrent: int = 1
    # private repository the per-PR audit reports are committed to (never a PR comment for
    # backfilled audits); "" keeps reports on disk under work/audit only
    report_repo: str = ""
    report_branch: str = "main"
    # post a comment + open one issue per PR with blockers for merges the sweep caught live
    post_live: bool = False
    # repos never audited (also: never auto-enrolled on merge)
    exclude_repos: tuple[str, ...] = ()


# check names (searched case-insensitively) that say nothing about the code: PR title and
# semantic-commit checks, codecov, policy and hygiene bots, review bots ("CodeRabbit or
# PastaClaw review"), milestone / label / conflict bookkeeping, CLA and DCO
DEFAULT_CI_IGNORE = (
    r"title|semantic|conventional.?commit|codecov|policy|hygiene|coderabbit|pastaclaw|\breview\b"
    r"|milestone|label|conflict|check.?merge|\bcla\b|\bdco\b"
)


@dataclass(frozen=True, slots=True)
class CiConfig:
    """CI after the verdict (ci.py): an APPROVE published while code checks were still running
    is watched until they finish, and a related failure moves it to COMMENT."""

    enabled: bool = True
    interval_seconds: int = 180  # how often the daemon reads the checks of watched heads
    watch_hours: int = 12  # how long after the verdict a head is watched
    # check names (regex, case-insensitive search) that never count: never pending, never a
    # failure
    ignore_checks: str = DEFAULT_CI_IGNORE

    @property
    def ignore_re(self) -> re.Pattern[str]:
        return re.compile(self.ignore_checks, re.IGNORECASE)


DEFAULT_APP_KEY = Path("~/.reviewsys/github-app.pem").expanduser()
DEFAULT_WEBHOOK_SECRET = Path("~/.reviewsys/webhook-secret").expanduser()


@dataclass(frozen=True, slots=True)
class ChecksConfig:
    """The review's progress as a GitHub check run on each PR's head commit (checks.py): queued,
    in progress, then completed with the verdict. Check runs can only be written by a GitHub
    App, so this needs one with Checks: write installed on the repositories; a repository
    without the installation is skipped."""

    enabled: bool = False
    app_id: str = ""  # the App's numeric id or its client id (the JWT issuer)
    private_key: Path = DEFAULT_APP_KEY
    name: str = "PastaClaw review"  # the check's name; consumers match on it, keep it stable
    interval_seconds: int = 30
    exclude_repos: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class WebhookConfig:
    """GitHub App webhook deliveries (hook.py): a review-now label or a ticked gate box runs its
    pass at once, as a watch hit does. Listens on a local port only; a tunnel publishes it."""

    enabled: bool = False
    listen: str = "127.0.0.1:8787"
    path: str = "/github/webhook"
    secret_file: Path = DEFAULT_WEBHOOK_SECRET


DEFAULT_AUTHOR_LANES_DIR = Path("~/.reviewsys/author-lanes").expanduser()
DEFAULT_AUTHOR_RELAY_DIR = Path("~/.reviewsys/author-relay").expanduser()


@dataclass(frozen=True, slots=True)
class AuthorLanesConfig:
    """Per-author priority lanes (author_lanes.py): where the key owners' files are (host
    only, 0600 in a 0700 directory; never in this config, which holds no secret), and how
    long an owner's endpoint is left alone after it failed a lane."""

    dir: Path = DEFAULT_AUTHOR_LANES_DIR
    cooldown_minutes: int = 15
    # the author relay (deploy/author-relay.sh): the CLIProxyAPI that turns a lane's Anthropic
    # requests into an owner endpoint's Responses API ones; its client key file (0600) and the
    # config `reviewsys author-lanes --sync-relay` writes for it
    relay_url: str = "http://127.0.0.1:8329"
    relay_key_file: Path = DEFAULT_AUTHOR_RELAY_DIR / "client-key"
    relay_config: Path = DEFAULT_AUTHOR_RELAY_DIR / "config.yaml"


DEFAULT_BACKPORT_TRACKER = (
    "https://raw.githubusercontent.com/thepastaclaw/backport-status/main/data/map.json"
)


@dataclass(frozen=True, slots=True)
class ContextConfig:
    """Review context beyond the PR itself, gathered by the context step: sister repositories
    checked out read-only for the lanes (sister.py). Best effort, never a run's failure."""

    # Cargo.lock git dependencies from these GitHub owners are sister repos (case-insensitive)
    sister_owners: tuple[str, ...] = ("dashpay",)
    # sister repos checked out per run (configured ones first, then by pinned packages);
    # 0 = none. Repos over the cap are listed without a checkout
    sister_max_repos: int = 6
    # wall-clock bound on all sister checkouts of one run (a first clone is the slow part)
    sister_budget_minutes: int = 10
    # repo -> the backport tracker map (tracker.py) whose view of the upstream PRs a pull
    # request names goes into its evidence: DNM / skipped / partly taken prerequisites
    backport_tracker: dict[str, str] = field(
        default_factory=lambda: {"dashpay/dash": DEFAULT_BACKPORT_TRACKER}
    )


@dataclass(frozen=True, slots=True)
class DeferralConfig:
    """Where the bot may file the tracking issue a deferred finding needs (converse.py): a
    maintainer who defers a finding and asks the bot to file the follow-up gets it filed only
    in a repository listed here (by owner, or by full name); anywhere else the bot asks the
    maintainer to file it. Both empty: the bot never files.

    `tracking_required_since` (ISO-8601) is when deferrals started needing tracking; one
    recorded before it was accepted under the old rule and keeps lifting its finding. ""
    = the first daemon or worker start with this code, recorded once in kv
    (`deferral.tracking_required_since`, see converse.tracking_required_since)."""

    file_owners: tuple[str, ...] = ("dashpay",)
    file_repos: tuple[str, ...] = ()
    tracking_required_since: str = ""

    def may_file(self, repo: str) -> bool:
        owner = repo.split("/", 1)[0].lower()
        return owner in {o.lower() for o in self.file_owners} or repo.lower() in {
            r.lower() for r in self.file_repos
        }


@dataclass(frozen=True, slots=True)
class StepbackConfig:
    """Stepping back from a PR that keeps drawing new blockers (stepback.py): on a later round
    with new blockers again, one lane groups everything the PR has drawn by underlying cause,
    and the review carries those causes and the one decision it suggests.

    `min_round` / `min_blockers` / `min_recent`: the first time needs at least this round,
    this many blocking findings on the PR so far, and new blockers in this round and the one
    before, this many between them (one new blocker after one is what convergence looks
    like).
    `hold`: when a later round draws new blockers from named causes again, the review asks
    for the decision and automatic re-review is paused, so later pushes keep its verdict
    until someone asks for a review. Off by default: authors cleared the pause by asking
    right away, and the next round paused again."""

    enabled: bool = True
    hold: bool = False
    min_round: int = 4
    min_blockers: int = 6
    min_recent: int = 3


@dataclass(frozen=True, slots=True)
class Config:
    # paths
    db_path: Path
    skills_dir: Path
    work_dir: Path  # worktrees, mirrors, run artifacts
    claude_bin: str
    gh_bin: str
    openclaw_bin: str
    # scheduling
    # safety cap on runs in flight (live + audit); 0 = none. Runs are otherwise bounded only
    # by the per-model lane pools (lanepool.py)
    max_runs: int
    # the gpt lane pool: (max_concurrent + priority_overflow) streams per usable OpenAI
    # account (see slots.py). The names predate model-slot scheduling, when they sized the
    # run slots; the box config.toml uses them.
    max_concurrent: int
    priority_overflow: int
    # accounts the gpt pool scales over: 0 = every usable one, 1 = no scaling (one account's budget)
    account_scale_max: int
    # OpenAI account (email) -> fraction of its quota nobody may spend; unlisted = 0
    account_reserves: dict[str, float]
    debounce_minutes: int
    max_attempts: int
    retry_backoff_minutes: tuple[int, ...]
    lane_timeout_minutes: int
    lane_budget_usd: float
    run_timeout_minutes: int
    heartbeat_seconds: int
    heartbeat_stale_minutes: int
    ingest_interval_seconds: int
    notify_interval_seconds: int
    queue_comment_interval_seconds: int
    tick_seconds: int
    watchdog_minutes: int
    comment_budget: int
    backlog_skip_phase1_above: int  # queued heads above this -> runs skip Phase 1 (0 disables)
    # PR labels (case-insensitive) that turn automatic reviews off for that PR, see ingest.py
    skip_labels: tuple[str, ...]
    # PR authors (lower-cased) whose PRs are always priority: no push debounce, front of line
    priority_authors: tuple[str, ...]
    # a live normal head waiting (queued or running) this many hours since it was queued is
    # promoted to priority, so priority work never starves it (scheduler.age_heads); 0 = never
    priority_after_hours: float
    # priority runs' lanes ask the proxy for the provider's fast tier (lane.FAST_TIER_HEADER;
    # the proxy maps it to OpenAI's `service_tier: priority`, Codex's fast mode, on gpt lanes)
    fast_priority: bool
    # reviewer lanes one phase of one run runs at once (1 = sequential, the pre-v0.19 flow;
    # 0 = every lane of the phase at once). Model pools (lanepool.py) still bound the machine.
    phase_parallelism: int
    # machine-wide lane slots per non-gpt model family (see lanepool.py); unlisted = ungated
    lane_pools: dict[str, int]
    # paths a lane may not execute anything under: reviews are static (see lane.exec_deny_profile)
    lane_deny_exec: tuple[str, ...]
    # follow-up turns a reviewer/verifier lane gets in its own session when its output breaks
    # the contract (see worker._run_lane); 0 = none, the context-free repair lane only
    lane_correction_turns: int
    # the Claude Code config dir lanes keep their sessions in ([lanes] claude_config_dir): every
    # reviewsys process exports it as CLAUDE_CONFIG_DIR (cli._cfg), so the session cleanup, gc
    # and doctor look where the lanes write. Must match a launcher that forces its own (the
    # box's ~/.openclaw/bin/claude sets ~/.claude-proxy). None = inherited, else ~/.claude
    lane_claude_config_dir: Path | None
    # identity / alerting
    bot_login: str
    slack_target: str | None
    slack_account: str
    # loud, shared alert for outages someone must fix (degraded mode): a channel plus the
    # Slack user ids to @-mention; None = page the `slack_target` DM only
    page_target: str | None
    page_mentions: tuple[str, ...]
    agent_session_key: str
    trusted_reviewers: tuple[str, ...]
    # retention; 0 = run artifacts (lane outputs) are never deleted
    artifact_retention_days: int
    # events (the history of thread outcomes and verdict updates); 0 = never deleted
    event_retention_days: int
    worktree_budget_gb: int
    min_free_gb: int  # alert when the work dir's volume has less free; 0 = never
    # from skills config
    repos: tuple[RepoConfig, ...]
    specialists: tuple[Specialist, ...]
    policy: ModelPolicy
    extra: dict[str, Any] = field(default_factory=dict)
    audit: AuditConfig = field(default_factory=AuditConfig)
    # `reviewsys replay` (eval) lanes: the share of each pool's non-top slots they may hold
    # at once, and only while no production lane waits (lanepool.RANK_REPLAY); a pool listed
    # in replay_pool_slots gets that many instead
    replay_pool_share: float = 0.5
    replay_pool_slots: dict[str, int] = field(default_factory=dict)
    # where the gpt pool's account reading is read from when it is not `db_path`: a replay's
    # database is a scratch one, the box's reading is in the production database (read-only)
    lane_capacity_db: Path | None = None
    context: ContextConfig = field(default_factory=ContextConfig)
    ci: CiConfig = field(default_factory=CiConfig)
    deferral: DeferralConfig = field(default_factory=DeferralConfig)
    checks: ChecksConfig = field(default_factory=ChecksConfig)
    stepback: StepbackConfig = field(default_factory=StepbackConfig)
    webhook: WebhookConfig = field(default_factory=WebhookConfig)
    author_lanes: AuthorLanesConfig = field(default_factory=AuthorLanesConfig)
    # a clean final re-review dismisses the bot's own stale CHANGES_REQUESTED review
    # (worker._settle_stale_request); with disputed blockers left it only says a maintainer
    # can dismiss it, unless this is on (pending Pasta's call, 2026-11-27)
    dismiss_stale_when_disputed: bool = False
    # watch.py: seconds between the conditional reads that notice a review-now label or a
    # ticked gate box (0 turns the watch off; the ingest and queue passes still find them)
    watch_interval_seconds: int = 10
    # a lane whose provider refused the content (lane.LaneResult.refused) retries once on this
    # model, from another provider; "" turns the fallback off (the lane fails, a reviewer is
    # dropped)
    refusal_fallback: str = "grok-4.7"
    local_engines: dict[str, LocalEngine] = field(default_factory=dict)

    @property
    def enabled_repos(self) -> tuple[str, ...]:
        configured = tuple(r.repo for r in self.repos if r.enabled)
        # Small automation-owned forks (for example backportsys' publication fork) can be
        # reviewed without a skills entry. Keep these in runtime TOML so adding one does not
        # require mutating the shared skills repository.
        extra = tuple(str(x) for x in self.extra.get("additional_repos", []) if str(x))
        return tuple(dict.fromkeys((*configured, *extra)))

    def repo(self, repo: str) -> RepoConfig | None:
        for r in self.repos:
            if r.repo == repo:
                return r
        return None

    def specialists_for(self, repo: str) -> tuple[Specialist, ...]:
        if self.repo(repo) is None:
            # ad hoc review of a repo without a skills entry: offer every discretionary
            # specialist to the selector; always-run ones are repo-specific by design
            return tuple(s for s in self.specialists if not s.always_run)
        return tuple(s for s in self.specialists if repo in s.repos)

    def phase2_excluded_specialists(self, repo: str) -> frozenset[str]:
        return frozenset(s.id for s in self.specialists if repo in s.phase2_exclude_repos)

    @property
    def mirrors_dir(self) -> Path:
        return self.work_dir / "mirrors"

    @property
    def worktrees_dir(self) -> Path:
        return self.work_dir / "worktrees"

    @property
    def runs_dir(self) -> Path:
        return self.work_dir / "runs"

    @property
    def logs_dir(self) -> Path:
        return self.work_dir / "logs"


# #claw and pasta: the person who can add or re-enable an OpenAI account. Code
# defaults as well as TOML ones, so a box config.toml predating them still pages.
DEFAULT_PAGE_TARGET = "channel:C0AEQ5D7SJ3"
DEFAULT_PAGE_MENTIONS = ("UCW1VE04T",)

# box config.toml files predating parallel lanes get the same caps as a fresh one
DEFAULT_LANE_POOLS = {"muse": 8, "glm": 6, "gemini": 6}

# Toolchains a review lane may not run (2026-10-01: lanes building dashd, the platform
# workspace and the iOS FFI side by side filled 60 GB of swap and stalled every review).
# Reviews read the code and the PR's CI results instead. git is /usr/bin/git -> xcrun ->
# Xcode's usr/bin, so neither xcrun nor Developer/usr/bin as a whole can be listed.
DEFAULT_LANE_DENY_EXEC = (
    "~/.rustup",
    "~/.cargo/bin",
    "/usr/bin/make",
    "/usr/bin/gnumake",
    "/usr/bin/xcodebuild",
    "/usr/bin/clang",
    "/usr/bin/clang++",
    "/usr/bin/cc",
    "/usr/bin/c++",
    "/usr/bin/gcc",
    "/usr/bin/g++",
    "/usr/bin/ld",
    "/usr/bin/swift",
    "/usr/bin/swiftc",
    "/usr/bin/java",
    "/Applications/Xcode.app/Contents/Developer/Toolchains",
    "/Applications/Xcode.app/Contents/Developer/usr/bin/xcodebuild",
    "/Applications/Xcode.app/Contents/Developer/usr/bin/make",
    "/Applications/Xcode.app/Contents/Developer/usr/bin/gnumake",
    "/Library/Developer/CommandLineTools/usr/bin/make",
    "/Library/Developer/CommandLineTools/usr/bin/clang",
    "/Library/Developer/CommandLineTools/usr/bin/clang++",
    "/Library/Developer/CommandLineTools/usr/bin/ld",
    "/Library/Java/JavaVirtualMachines",
    "/opt/homebrew/Cellar/cmake",
    "/opt/homebrew/Cellar/make",
    "/opt/homebrew/Cellar/ninja",
    "/opt/homebrew/Cellar/go",
    "/opt/homebrew/Cellar/gcc",
    "/opt/homebrew/Cellar/llvm",
    "/opt/homebrew/Cellar/openjdk",
    "/opt/homebrew/Cellar/gradle",
    "/opt/homebrew/Cellar/sccache",
    "/opt/homebrew/lib/node_modules/npm",
    "~/.npm-global/lib/node_modules/npm",
    "~/.npm-global/lib/node_modules/yarn",
    "~/.npm-global/lib/node_modules/pnpm",
    "~/.local/bin/sccache",
)

# [scheduling] priority_authors when a box config.toml predates the knob
DEFAULT_PRIORITY_AUTHORS = ("QuantumExplorer",)
# [scheduling] skip_labels when a box config.toml predates the knob
DEFAULT_SKIP_LABELS = ("tag:skip-review",)

# correction turns per reviewer/verifier lane ([lanes] correction_turns); a box config.toml
# predating the knob gets the default
DEFAULT_CORRECTION_TURNS = 2
MAX_CORRECTION_TURNS = 5

DEFAULT_TOML = """\
# reviewsys configuration
[paths]
db = "~/.reviewsys/review.db"
skills = "~/Projects/skills"
work = "~/.reviewsys/work"
claude = "~/.openclaw/bin/claude"
gh = "gh"
openclaw = "openclaw"

[scheduling]
# Additional automation-owned forks to poll and review (without a skills entry).
additional_repos = []
# A repository reviewed exactly like one the skills config.json lists (its skill,
# specialists, sister and upstream repos, backport tracker), for one the public skills repo
# must not name. A top-level table, on the box only:
#   [review_like]
#   "acme/private-thing" = "acme/thing"
# safety cap on reviews in flight (live + audit runs); 0 = no cap. Reviews are not limited
# by a run count otherwise: every eligible PR starts, and each lane waits for a slot in its
# model's pool (lane_pools below, gpt from the three keys after this one)
max_runs = 30
# the gpt lane pool: max_concurrent + priority_overflow streams per usable OpenAI account,
# times the accounts with quota left (at most account_scale_max; 0 = all of them, 1 = no
# scaling), never less than one unit.
# The names are historical (they used to size the run slots); only their sum counts now.
max_concurrent = 2
priority_overflow = 1
account_scale_max = 0
# fraction of an account's quota to leave untouched, keyed by account email; at the floor
# the account is disabled in the proxy (for every client) until its window resets.
# Unlisted accounts are spent to the end. Set on the box only: this repository is public.
account_reserves = {}
debounce_minutes = 30
max_attempts = 3
retry_backoff_minutes = [5, 15, 45]
lane_timeout_minutes = 180
# runaway guard only (claude's list-price estimate, not real spend); a normal lane is $3-10
lane_budget_usd = 50.0
run_timeout_minutes = 360
heartbeat_seconds = 15
heartbeat_stale_minutes = 5
ingest_interval_seconds = 180
notify_interval_seconds = 120
# refresh queue-position comments and honour the priority checkbox this often
queue_comment_interval_seconds = 180
tick_seconds = 20
watchdog_minutes = 30
comment_budget = 10
# when more heads than this are queued, new runs skip the Phase-1 reviewers and go
# straight to Phase 2; 0 disables. Disclosed in the review and the gate comment.
backlog_skip_phase1_above = 10
# a PR carrying one of these labels gets no automatic review (new PR, push, post-merge audit)
# until the label is removed; an explicit request (@mention, review request) still runs
skip_labels = ["tag:skip-review"]
# every new PR and push by one of these authors is a priority review: no push debounce,
# at the front of the line
priority_authors = ["QuantumExplorer"]
# a normal review waiting this many hours since it was queued (not started, or started and
# waiting for model slots) becomes priority: a steady stream of priority work never starves
# it (2026-12-09: Pasta's own PRs waited 10-18 h behind other authors' mentions); 0 = never
priority_after_hours = 4
# priority reviews run their gpt lanes in fast mode (OpenAI's priority service tier, which
# spends plan quota faster): every lane of a priority run sends X-Reviewsys-Tier: priority,
# and a CLIProxyAPI payload rule on that header sets `service_tier: priority`. Off since
# 2026-12-09 (Pasta: "not worth it"; the OpenAI accounts ran out of weekly quota)
fast_priority = false
# a clean final re-review (no blocking finding open or disputed) dismisses the bot's own
# earlier CHANGES_REQUESTED review, linking the re-review. With disputed blockers left it
# only says in the re-review that a maintainer can dismiss it, unless this is true
dismiss_stale_when_disputed = false
# a review-now label or a ticked gate-comment box is noticed this many seconds after it is
# set (ETag reads GitHub does not count against the rate limit); 0 waits for the ingest and
# queue passes instead
watch_interval_seconds = 10
# the general reviewer and the specialists of one phase run side by side, at most this
# many at once per run (1 = one after another, 0 = all of them); the model pools below
# still bound the machine
phase_parallelism = 0
# machine-wide cap on lanes in flight per model family, across every run. gpt lanes are
# capped by the per-account stream budget above instead; a family not listed here is not
# capped.
lane_pools = { muse = 8, glm = 6, gemini = 6 }
# `reviewsys replay` (policy evals) lanes share these pools at the lowest rank: one only takes
# a slot while no production lane is waiting for that pool, never the slot kept for side lanes,
# and replays hold at most floor((slots - 1) * replay_pool_share) of a pool at once (0 for a
# pool of 1 or 2 slots); replay_pool_slots sets that number per pool instead
replay_pool_share = 0.5
replay_pool_slots = {}

[lanes]
# lanes may not execute anything under these paths (compilers, build systems, test
# runners): reviews are static and read CI results. Unset = the built-in list
# (config.DEFAULT_LANE_DENY_EXEC); [] = no sandbox.
# deny_exec = ["~/.rustup", "~/.cargo/bin", "/usr/bin/make", "/usr/bin/xcodebuild"]
# a reviewer or verifier whose answer breaks the output contract is asked to correct it in
# its own session (it keeps everything it read), at most this many times; 0 = never, only the
# context-free repair lane (clamped to 0..5)
correction_turns = 2
# a lane the provider refuses (OpenAI's cyber-risk filter, which trips on security reviews of
# real code) retries once on this model from another provider; a reviewer refused there too is
# left out and the review says so. "" = no fallback
refusal_fallback = "grok-4.7"
# the Claude Code config dir lanes keep their sessions in (exported as CLAUDE_CONFIG_DIR to
# every lane); set it to whatever a wrapping launcher forces, or the cleanup looks elsewhere
# claude_config_dir = "~/.claude-proxy"

[identity]
bot_login = "thepastaclaw"
slack_target = "user:UCW1VE04T"
slack_account = "default"
# degraded mode pages this channel (#claw) and @-mentions these users (pasta)
page_target = "channel:C0AEQ5D7SJ3"
page_mentions = ["UCW1VE04T"]
agent_session_key = "agent:main:main"
trusted_reviewers = ["PastaPastaPasta", "QuantumExplorer", "shumkov", "lklimek", "dustinface", "thephez", "knst", "pauldelucia", "UdjinM6"]

[retention]
# run artifacts (every lane's prompt, output, meta, transcript and first request); 0 = keep
# forever. They are the only per-lane record older reviews can be analysed from; with the
# transcripts expect a few hundred MB a day (~1500 lanes, a few hundred KB each).
artifact_days = 0
# events (thread outcomes, verdict updates, ...) are the only history audits can read; 0 = keep
# forever. Inbox pruning is separate and not configurable.
event_days = 0
worktree_budget_gb = 60
# alert when the volume holding `work` has less than this free; 0 = never
min_free_gb = 20

[audit]
# post-merge reviews of PRs merged without a clean review; they only use model slots live
# review leaves idle. Raise max_concurrent to drain a backfill.
enabled = true
max_concurrent = 1
# private repo the per-PR audit reports are committed to ("" = on disk only)
report_repo = ""
report_branch = "main"
# for merges seen live: post a "Post-merge review" comment and one issue per PR with blockers
post_live = false
exclude_repos = []

[context]
# sister repositories checked out read-only for the lanes: git dependencies in the PR's
# Cargo.lock from these GitHub owners (at the pinned commit and the default branch's tip),
# plus a repo's `sister_repos` in the skills config.json (default branch only)
sister_owners = ["dashpay"]
# per run, configured repos first; 0 = no sister checkouts
sister_max_repos = 6
# wall-clock budget for all of one run's sister checkouts
sister_budget_minutes = 10
# repo -> backport tracker map: what it says about the upstream PRs a backport names (their
# status, DNM, and the prerequisites Dash lacks) goes to the reviewers; {} = none
# backport_tracker = { "dashpay/dash" = "https://raw.githubusercontent.com/thepastaclaw/backport-status/main/data/map.json" }

[ci]
# re-check an APPROVE when CI finishes after it: a failed check that looks related to the
# change moves the verdict to COMMENT (one follow-up review per commit); a flake posts nothing
enabled = true
# how often the daemon reads the checks of watched heads, and for how long after the verdict
interval_seconds = 180
watch_hours = 12
# check names (regex, case-insensitive) that say nothing about the code and never count.
# Unset = the built-in list (config.DEFAULT_CI_IGNORE: PR title, semantic commits, codecov,
# policy, review bots, ...)
# ignore_checks = "title|semantic|codecov|policy|coderabbit|pastaclaw|review"

[checks]
# a "PastaClaw review" check run on each PR's head commit: queued, in progress, then completed
# with the verdict (success = approved, neutral = commented, failure = changes requested,
# action_required = the review could not finish). Needs a GitHub App with Checks: write
# installed on the repositories; repositories without the installation are skipped.
enabled = false
app_id = ""
private_key = "~/.reviewsys/github-app.pem"
name = "PastaClaw review"
interval_seconds = 30
exclude_repos = []

[webhook]
# GitHub App webhook deliveries: a review-now label (pull_request.labeled) or a ticked gate box
# (issue_comment.edited) runs its pass at once. Listens on `listen` only, for a local tunnel;
# every delivery must carry X-Hub-Signature-256 made with the secret in `secret_file` (0600)
enabled = false
listen = "127.0.0.1:8787"
path = "/github/webhook"
secret_file = "~/.reviewsys/webhook-secret"

[author_lanes]
# a key owner's own OpenAI/Codex endpoint runs the GPT lanes of a priority review (box ticked)
# of a PR by one of the owner's GitHub logins: one 0600 TOML file per owner in `dir` (0700).
# An owner endpoint that fails a lane is skipped for `cooldown_minutes`; the lane reruns on
# the shared pool
dir = "~/.reviewsys/author-lanes"
cooldown_minutes = 15
# the author relay a `responses` owner's lanes go through (deploy/author-relay.sh)
relay_url = "http://127.0.0.1:8329"
relay_key_file = "~/.reviewsys/author-relay/client-key"
relay_config = "~/.reviewsys/author-relay/config.yaml"

# our own inference servers behind a Phase-1 rung (`quota: {provider: "local", account: NAME}`).
# The rung is passed over while the server does not answer, already runs max_requests requests
# or has review lanes waiting for its lane pool
# [local_engines.NAME]
# metrics_url = "http://HOST:8000/metrics"
# max_requests = 10
# pool = "glimmer"

[deferral]
# a maintainer who defers a finding can ask the bot to file the follow-up's tracking issue;
# it files only in repositories of these owners (or listed by full name), else it asks the
# maintainer to file it
file_owners = ["dashpay"]
file_repos = []
# deferrals recorded before this instant were accepted without tracking and keep lifting
# their finding; unset = when this code first ran (kept in kv deferral.tracking_required_since)
# tracking_required_since = "2026-10-17T00:00:00Z"

[stepback]
# a PR that keeps drawing new blockers gets the underlying causes of its findings named in
# the review, with the one decision that would settle them. The first time needs at least
# this round and this many blocking findings so far, with new ones in this round and the one
# before, min_recent between them
enabled = true
min_round = 4
min_blockers = 6
min_recent = 3
# when a later round draws new blockers from those causes again, ask for the decision and
# pause automatic re-review: later pushes keep that verdict until someone asks (`@<bot> review`)
hold = false
"""


def _lane(section: dict[str, Any], key: str) -> LaneModel:
    node = section[key]
    return LaneModel(
        agent=str(node["agent"]),
        model=str(node["model"]),
        effort=str(node.get("reasoning", "high")),
    )


def _candidate(node: dict[str, Any], base: LaneModel) -> LaneModel:
    model = str(node.get("model") or "")
    if not model:
        raise ValueError("phase1 candidate without a model")
    q = node.get("quota")
    quota = None
    if q:
        provider = str(q.get("provider") or "")
        if provider not in QUOTA_PROVIDERS:
            raise ValueError(
                f"phase1 candidate {model!r}: quota provider {provider!r} not in {QUOTA_PROVIDERS}"
            )
        quota = QuotaSource(provider=provider, group=q.get("group"), account=q.get("account"))
        if provider == "local" and not quota.account:
            raise ValueError(f"phase1 candidate {model!r}: a local quota needs an `account`")
    effort = str(node.get("reasoning", base.effort))
    if effort not in EFFORT_LEVELS:
        raise ValueError(f"phase1 candidate {model!r}: effort {effort!r} not in {EFFORT_LEVELS}")
    use_up_to = node.get("use_up_to")
    if use_up_to is not None and str(use_up_to) not in EFFORT_LEVELS:
        raise ValueError(
            f"phase1 candidate {model!r}: use_up_to {use_up_to!r} not in {EFFORT_LEVELS}"
        )
    timeout, attempts = node.get("timeout_minutes"), int(node.get("attempts", base.attempts))
    if attempts < 1 or (timeout is not None and int(timeout) < 1):
        raise ValueError(
            f"phase1 candidate {model!r}: attempts and timeout_minutes must be at least 1"
        )
    return LaneModel(
        agent=str(node.get("agent", base.agent)),
        model=model,
        effort=effort,
        quota=quota,
        use_up_to=str(use_up_to) if use_up_to is not None else None,
        timeout_minutes=int(timeout) if timeout is not None else None,
        attempts=attempts,
    )


def _candidates(node: dict[str, Any], base: LaneModel) -> tuple[LaneModel, ...]:
    """The Phase-1 ladder; without a `candidates` list it is the declared reviewer alone."""
    out = tuple(_candidate(c, base) for c in node.get("candidates") or [])
    if not out:
        return (base,)
    for c in out[:-1]:
        if c.quota is None:
            raise ValueError(
                f"phase1 candidate {c.model!r} has no quota source but is not the last rung"
            )
    if out[-1].use_up_to is not None:
        raise ValueError(
            f"phase1 candidate {out[-1].model!r} is the last rung and cannot have use_up_to: "
            "Phase 1 must always be able to run"
        )
    return out


def _degraded(node: dict[str, Any] | None) -> DegradedPolicy | None:
    if not node:
        return None
    sentinel = str(node.get("sentinel") or "")
    if not sentinel:
        raise ValueError("degraded policy needs a `sentinel` model to probe")
    subs: dict[str, Substitute] = {}
    for primary, spec in (node.get("substitutes") or {}).items():
        model = str((spec or {}).get("model") or "") if isinstance(spec, dict) else str(spec or "")
        if not model:
            raise ValueError(f"degraded substitute for {primary!r} has no model")
        cap = spec.get("effort_cap") if isinstance(spec, dict) else None
        if cap is not None and str(cap) not in EFFORT_LEVELS:
            raise ValueError(
                f"degraded substitute for {primary!r}: effort_cap {cap!r} not in {EFFORT_LEVELS}"
            )
        subs[str(primary)] = Substitute(
            model=model, effort_cap=str(cap) if cap is not None else None
        )
    for primary, sub in subs.items():
        if sub.model in subs:
            raise ValueError(
                f"degraded substitute {sub.model!r} (for {primary!r}) is itself substituted; stand-ins must be terminal"
            )
    if subs and sentinel not in subs:
        raise ValueError(f"degraded sentinel {sentinel!r} has no substitute")
    cap1 = node.get("phase1_effort_cap")
    if cap1 is not None and str(cap1) not in EFFORT_LEVELS:
        raise ValueError(f"degraded phase1_effort_cap {cap1!r} not in {EFFORT_LEVELS}")
    return DegradedPolicy(
        sentinel=sentinel,
        substitutes=subs,
        phase1_effort_cap=str(cap1) if cap1 is not None else None,
        backlog_skip_phase1=bool(node.get("backlog_skip_phase1", True)),
        label=str(node.get("label") or "degraded"),
    )


def _comparison(
    node: dict[str, Any] | None, tiers: dict[str, TierEffort], primary: str
) -> ComparisonPolicy | None:
    if not node:
        return None
    model = str(node.get("model") or "")
    if not model:
        raise ValueError("comparison policy needs a `model`")
    if model == primary:
        raise ValueError(
            f"comparison model {model!r} is the Phase-2 model it would compare against"
        )
    fraction = float(node.get("fraction", 0))
    if not 0.0 <= fraction <= 1.0:
        raise ValueError(f"comparison.fraction {fraction!r} must be in [0, 1]")
    names = tuple(str(t).lower() for t in node.get("tiers") or ())
    unknown = [t for t in names if t not in tiers]
    if unknown:
        raise ValueError(f"comparison.tiers {unknown!r} are not configured tiers")
    same = [t for t in names if tiers[t].phase2_model == model]
    if same:
        raise ValueError(f"comparison.tiers {same!r} already run Phase 2 on {model!r}")
    return ComparisonPolicy(model=model, tiers=names, fraction=fraction)


def policy_fingerprint(pol: dict[str, Any]) -> str:
    """The skills repo's fingerprint of a `review_model_policy` object: sha256 of the object
    without its own `fingerprint`, as compact sorted-key JSON (the rewrite scripts that cut
    v6-v11 compute it this way). Everything in the object counts, `pipeline` included.
    `json.dumps` keeps its default `ensure_ascii=True`, as those scripts do: the policy text has
    non-ASCII characters ("—"), and only the escaped form reproduces the stored hashes."""
    body = {k: v for k, v in pol.items() if k != "fingerprint"}
    return hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _keys(node: dict[str, Any], where: str, cls: type) -> None:
    """`node` has no key that is not a field of the dataclass `cls`."""
    allowed = [f.name for f in dataclasses.fields(cls)]
    unknown = sorted(set(node) - set(allowed))
    if unknown:
        raise ValueError(f"{where}: unknown keys {unknown}; allowed {allowed}")


def _section(node: dict[str, Any], key: str, cls: type) -> dict[str, Any]:
    sub = node.get(key)
    if sub is None:
        return {}
    if not isinstance(sub, dict):
        raise ValueError(f"pipeline.{key} must be an object")
    _keys(sub, f"pipeline.{key}", cls)
    return sub


def _flag(node: dict[str, Any], key: str, where: str) -> bool:
    value = node.get(key, False)
    if not isinstance(value, bool):
        raise ValueError(f"{where}.{key} must be true or false")
    return value


def _choice(node: dict[str, Any], key: str, where: str, allowed: tuple[str, ...]) -> str:
    value = node.get(key, allowed[0])
    if value not in allowed:
        raise ValueError(f"{where}.{key} {value!r} not in {allowed}")
    return str(value)


def _pipeline(node: Any, specialists: tuple[Specialist, ...]) -> PipelinePolicy | None:
    """`review_model_policy.pipeline`, strictly: an unknown key or value fails the load rather
    than silently running v11 behavior where v12 was meant (or the reverse). A bare "v12" is
    the same as {"version": "v12"}."""
    if node is None:
        return None
    if isinstance(node, str):
        node = {"version": node}
    if not isinstance(node, dict):
        raise ValueError('pipeline must be an object like {"version": "v12"}')
    _keys(node, "pipeline", PipelinePolicy)
    if node.get("version") not in PIPELINE_VERSIONS:
        raise ValueError(f"pipeline.version {node.get('version')!r} not in {PIPELINE_VERSIONS}")
    finders = _section(node, "finders", FinderPolicy)
    threads = _section(node, "threads", ThreadsPolicy)
    verifier = _section(node, "verifier", VerifierPolicy)
    confirm = _section(node, "confirmation", ConfirmationPolicy)
    roles = confirm.get("roles")
    if roles is not None:
        if not isinstance(roles, list) or not all(isinstance(r, str) for r in roles):
            raise ValueError("pipeline.confirmation.roles must be a list of reviewer roles")
        unknown = sorted(set(roles) - {"general", *(s.id for s in specialists)})
        if unknown:
            raise ValueError(
                f"pipeline.confirmation.roles {unknown!r} are neither `general` nor specialists"
            )
    policy = PipelinePolicy(
        version=str(node["version"]),
        lane_env_isolation=_flag(node, "lane_env_isolation", "pipeline"),
        structured_output=_flag(node, "structured_output", "pipeline"),
        finders=FinderPolicy(
            anchoring=_choice(finders, "anchoring", "pipeline.finders", ANCHORING_MODES)
        ),
        threads=ThreadsPolicy(lane=_flag(threads, "lane", "pipeline.threads")),
        verifier=VerifierPolicy(
            contract=_choice(verifier, "contract", "pipeline.verifier", VERIFIER_CONTRACTS)
        ),
        confirmation=ConfirmationPolicy(
            roles=tuple(roles) if roles is not None else None,
            trigger=_choice(confirm, "trigger", "pipeline.confirmation", CONFIRMATION_TRIGGERS),
        ),
        late_nonblocking=_choice(node, "late_nonblocking", "pipeline", LATE_NONBLOCKING_MODES),
    )
    _check_pipeline(policy)
    return policy


def _check_pipeline(p: PipelinePolicy) -> None:
    """Switches that only work together: the v12 verifier matches candidate ids (unanchored
    finders) and leaves open issues to the thread lane, which in turn needs the v12 verifier to
    stop reconciling them; the confirmation trigger "no_blockers" and the D2 note read the
    ledger verdict, which only the v12 verifier computes. A half-switched arm would run a
    pipeline nobody designed, so it fails the load."""
    v12 = p.verifier.contract == "v12"
    if v12 and p.finders.anchoring != "unanchored":
        raise ValueError('pipeline.verifier.contract "v12" needs finders.anchoring "unanchored"')
    if v12 != p.threads.lane:
        raise ValueError('pipeline.threads.lane and verifier.contract "v12" go together')
    if not v12 and p.confirmation.trigger == "no_blockers":
        raise ValueError(
            'pipeline.confirmation.trigger "no_blockers" needs verifier.contract "v12"'
        )
    if not v12 and p.late_nonblocking != "post":
        raise ValueError('pipeline.late_nonblocking "note" needs verifier.contract "v12"')


def load_skills_config(
    skills_dir: Path,
) -> tuple[tuple[RepoConfig, ...], tuple[Specialist, ...], ModelPolicy, dict[str, Any]]:
    raw = json.loads((skills_dir / "config.json").read_text())
    repos = tuple(
        RepoConfig(
            repo=f"{r['owner']}/{r['name']}",
            skill_path=str(r["skill_path"]),
            enabled=bool(r.get("enabled", False)),
            disabled_reason=r.get("disabled_reason"),
            phase1=bool(r.get("phase1", True)),
            sister_repos=_repo_names(r.get("sister_repos"), "sister_repos"),
            upstream_repos=_repo_names(r.get("upstream_repos"), "upstream_repos"),
        )
        for r in raw["repos"]
    )
    repos_by_name = {r.repo: r for r in repos}
    specialists = tuple(_specialist(s, repos_by_name) for s in raw.get("specialists", []))
    pol = raw["review_model_policy"]
    settings = raw.get("settings", {})
    p1_node = pol["phase1"]
    p1 = _lane(p1_node, "reviewer")
    reserve = float(p1_node.get("quota_reserve", 0.15))
    if not 0.0 <= reserve < 1.0:
        raise ValueError(f"phase1.quota_reserve {reserve!r} must be a fraction in [0, 1)")
    p2 = _lane(pol["phase2"], "reviewer")
    triage_node = pol.get("triage") or {}
    tiers = _tiers(triage_node, p1.effort, p2.effort)
    policy = ModelPolicy(
        name=str(pol["name"]),
        fingerprint=str(pol["fingerprint"]),
        phase1_reviewer=p1,
        phase1_verifier=_lane(pol["phase1"], "verifier"),
        phase2_reviewer=p2,
        phase2_verifier=_lane(pol["phase2"], "verifier"),
        repair_model=str(settings.get("repair_model", "gpt-5.6-luna")),
        selector_model=str(settings.get("selector_model", "gpt-5.6-terra")),
        phase2_enabled=bool(pol.get("phase2_enabled", True)),
        phase1_candidates=_candidates(p1_node, p1),
        quota_reserve=reserve,
        triage=_lane(pol, "triage") if triage_node else None,
        tiers=tiers,
        fallback_tier=str(triage_node.get("fallback_tier", "normal")).lower(),
        conversation=_lane(pol, "conversation") if pol.get("conversation") else None,
        degraded=_degraded(pol.get("degraded")),
        comparison=_comparison(pol.get("comparison"), tiers, p2.model),
        phase1_specialists=_phase1_specialists(p1_node, specialists),
        phase1_gate=_gate(p1_node.get("gate")),
        pipeline=_pipeline(pol.get("pipeline"), specialists),
    )
    if policy.fallback_tier not in policy.tiers:
        raise ValueError(f"triage.fallback_tier {policy.fallback_tier!r} is not a configured tier")
    if policy.degraded is not None and not policy.degraded.pauses:
        for tier, te in policy.tiers.items():
            if te.phase2_model and te.phase2_model not in policy.degraded.substitutes:
                raise ValueError(
                    f"tier {tier!r}: phase2_model {te.phase2_model!r} has no degraded substitute"
                )
    if policy.pipeline is not None and policy.fingerprint != policy_fingerprint(pol):
        # v12 runs must never carry a v11 fingerprint: it names the policy in every phase
        # marker and provenance record, and the replay eval tells its two arms apart by it
        raise ValueError(
            "review_model_policy.fingerprint does not cover the pipeline block: recompute it "
            f"(expected {policy_fingerprint(pol)})"
        )
    if policy.phase1_specialists is not None:
        p1_allowed = set(policy.phase1_specialists)
        for s in specialists:
            if s.phase2_exclude_repos and s.id not in p1_allowed:
                raise ValueError(
                    f"specialist {s.id!r}: phase2_exclude_repos requires {s.id!r} in phase1.specialists"
                )
    return repos, specialists, policy, settings


def _specialist(raw: dict[str, Any], repos_by_name: dict[str, RepoConfig]) -> Specialist:
    spec_id = str(raw["id"])
    repos = tuple(raw.get("repos", []))
    raw_excluded = raw.get("phase2_exclude_repos")
    if raw_excluded is not None and (
        not isinstance(raw_excluded, list) or not all(isinstance(x, str) for x in raw_excluded)
    ):
        raise ValueError(
            f"specialist {spec_id!r}: phase2_exclude_repos must be a list of owner/name"
        )
    excluded = _repo_names(raw_excluded, "phase2_exclude_repos")
    unknown = sorted(set(excluded) - set(repos))
    if unknown:
        raise ValueError(
            f"specialist {spec_id!r}: phase2_exclude_repos {unknown!r} not in specialist repos"
        )
    no_phase1 = sorted(
        r for r in excluded if (rc := repos_by_name.get(r)) is not None and not rc.phase1
    )
    if no_phase1:
        raise ValueError(
            f"specialist {spec_id!r}: phase2_exclude_repos {no_phase1!r} have phase1 disabled"
        )
    return Specialist(
        id=spec_id,
        prompt=str(raw["prompt"]),
        repos=repos,
        description=str(raw.get("description", "")),
        always_run=bool(raw.get("always_run", False)),
        trigger_hint=raw.get("trigger_hint"),
        phase2_exclude_repos=excluded,
    )


def _phase1_specialists(
    node: dict[str, Any], specialists: tuple[Specialist, ...]
) -> tuple[str, ...] | None:
    raw = node.get("specialists")
    if raw is None:
        return None
    if not isinstance(raw, list):
        raise ValueError("phase1.specialists must be a list of specialist ids")
    ids = tuple(str(x) for x in raw)
    unknown = sorted(set(ids) - {s.id for s in specialists})
    if unknown:
        raise ValueError(f"phase1.specialists {unknown!r} are not configured specialists")
    return ids


def _gate(node: dict[str, Any] | None) -> GatePolicy | None:
    if node is None:
        return None
    if not isinstance(node, dict) or "block_above" not in node:
        raise ValueError("phase1.gate needs `block_above`")
    block_above = int(node["block_above"])
    if block_above < 0:
        raise ValueError(f"phase1.gate.block_above {block_above!r} must be >= 0")
    weights = dict(DEFAULT_GATE_WEIGHTS)
    for sev, pts in (node.get("weights") or {}).items():
        if sev not in DEFAULT_GATE_WEIGHTS:
            raise ValueError(f"phase1.gate.weights: unknown severity {sev!r}")
        if int(pts) < 0:
            raise ValueError(f"phase1.gate.weights[{sev!r}] must be >= 0")
        weights[sev] = int(pts)
    return GatePolicy(block_above=block_above, weights=weights)


def _tiers(node: dict[str, Any], p1_default: str, p2_default: str) -> dict[str, TierEffort]:
    """Tier -> effort table from `review_model_policy.triage.tiers`.
    Without a triage block there is a single `normal` tier at the policy's default efforts."""
    if not node:
        return {"normal": TierEffort(phase1=p1_default, phase2=p2_default)}
    out: dict[str, TierEffort] = {}
    for tier, spec in node["tiers"].items():
        p1 = str(spec.get("phase1", p1_default))
        raw2 = spec.get("phase2", p2_default)
        p2 = None if raw2 is None else str(raw2)
        for level in (p1, p2):
            if level is not None and level not in EFFORT_LEVELS:
                raise ValueError(f"tier {tier!r}: effort {level!r} not in {EFFORT_LEVELS}")
        single = spec.get("single_stage", False)
        if not isinstance(single, bool):
            raise ValueError(f"tier {tier!r}: single_stage must be true or false")
        if single and p2 is None:
            raise ValueError(f"tier {tier!r}: single_stage needs a phase2 effort")
        model = spec.get("phase2_model")
        if model is not None:
            if not isinstance(model, str) or not model.strip():
                raise ValueError(f"tier {tier!r}: phase2_model must be a model name")
            if p2 is None:
                raise ValueError(f"tier {tier!r}: phase2_model needs a phase2 effort")
            model = model.strip()
        out[str(tier).lower()] = TierEffort(
            phase1=p1, phase2=p2, single_stage=single, phase2_model=model
        )
    return out


def _mentions(value: Any) -> tuple[str, ...]:
    """Slack user ids; a single id written as a string is one mention, not one per letter."""
    return (str(value),) if isinstance(value, str) else tuple(str(u) for u in value or ())


def load(path: Path | None = None, *, skills_override: Path | None = None) -> Config:
    path = path or DEFAULT_CONFIG_PATH
    text = path.read_text() if path.exists() else DEFAULT_TOML
    t = tomllib.loads(text)
    p, s, i, r = t["paths"], t["scheduling"], t["identity"], t["retention"]
    skills_dir = (skills_override or Path(p["skills"])).expanduser()
    repos, specialists, policy, settings = load_skills_config(skills_dir)
    local_engines = _local_engines(t.get("local_engines") or {})
    aliases = _review_like(t.get("review_like"), repos)
    repos, specialists = _with_aliases(aliases, repos, specialists)
    context = _context(t.get("context") or {})
    tracker = context.backport_tracker
    context = dataclasses.replace(
        context,
        backport_tracker={
            **{a: tracker[b] for a, b in aliases.items() if b in tracker},
            **tracker,
        },
    )
    return Config(
        db_path=Path(p["db"]).expanduser(),
        skills_dir=skills_dir,
        work_dir=Path(p["work"]).expanduser(),
        claude_bin=str(Path(p["claude"]).expanduser()),
        gh_bin=str(p["gh"]),
        openclaw_bin=str(p["openclaw"]),
        # clamped, not rejected: a bad edit must not put the daemon into a restart loop
        max_runs=max(0, int(s.get("max_runs", 30))),
        max_concurrent=max(
            1, int(s.get("max_concurrent", settings.get("max_concurrent_reviews", 2)))
        ),
        priority_overflow=max(
            0, int(s.get("priority_overflow", settings.get("priority_review_overflow_slots", 1)))
        ),
        account_scale_max=max(0, int(s.get("account_scale_max", 0))),
        account_reserves={
            str(k).lower(): min(1.0, max(0.0, float(v)))
            for k, v in (s.get("account_reserves") or {}).items()
        },
        debounce_minutes=int(s.get("debounce_minutes", settings.get("debounce_minutes", 30))),
        max_attempts=int(s["max_attempts"]),
        retry_backoff_minutes=tuple(int(x) for x in s["retry_backoff_minutes"]),
        lane_timeout_minutes=int(
            s.get("lane_timeout_minutes", settings.get("agent_timeout_minutes", 180))
        ),
        lane_budget_usd=float(s.get("lane_budget_usd", 50.0)),
        run_timeout_minutes=int(s["run_timeout_minutes"]),
        heartbeat_seconds=int(s["heartbeat_seconds"]),
        heartbeat_stale_minutes=int(s["heartbeat_stale_minutes"]),
        ingest_interval_seconds=int(s["ingest_interval_seconds"]),
        notify_interval_seconds=int(s["notify_interval_seconds"]),
        queue_comment_interval_seconds=int(s.get("queue_comment_interval_seconds", 180)),
        tick_seconds=int(s["tick_seconds"]),
        watchdog_minutes=int(s["watchdog_minutes"]),
        comment_budget=int(s.get("comment_budget", settings.get("comment_budget", 10))),
        backlog_skip_phase1_above=int(s.get("backlog_skip_phase1_above", 10)),
        skip_labels=_skip_labels(s.get("skip_labels", DEFAULT_SKIP_LABELS)),
        priority_authors=tuple(
            str(a).lower() for a in s.get("priority_authors", DEFAULT_PRIORITY_AUTHORS)
        ),
        priority_after_hours=max(0.0, float(s.get("priority_after_hours", 4))),
        fast_priority=bool(s.get("fast_priority", False)),
        dismiss_stale_when_disputed=bool(s.get("dismiss_stale_when_disputed", False)),
        watch_interval_seconds=max(0, int(s.get("watch_interval_seconds", 10))),
        phase_parallelism=max(0, int(s.get("phase_parallelism", 0))),
        lane_pools=_lane_pools(s, t, local_engines),
        lane_deny_exec=_deny_exec((t.get("lanes") or {}).get("deny_exec", DEFAULT_LANE_DENY_EXEC)),
        refusal_fallback=str((t.get("lanes") or {}).get("refusal_fallback", "grok-4.7")).strip(),
        lane_correction_turns=min(
            MAX_CORRECTION_TURNS,
            max(0, int((t.get("lanes") or {}).get("correction_turns", DEFAULT_CORRECTION_TURNS))),
        ),
        lane_claude_config_dir=(
            Path(str(d)).expanduser()
            if (d := (t.get("lanes") or {}).get("claude_config_dir"))
            else None
        ),
        bot_login=str(i["bot_login"]),
        slack_target=i.get("slack_target"),
        slack_account=str(i.get("slack_account", "default")),
        page_target=i.get("page_target", DEFAULT_PAGE_TARGET) or None,
        page_mentions=_mentions(i.get("page_mentions", DEFAULT_PAGE_MENTIONS)),
        agent_session_key=str(i.get("agent_session_key", "agent:main:main")),
        trusted_reviewers=tuple(i.get("trusted_reviewers", [])),
        artifact_retention_days=max(0, int(r["artifact_days"])),
        # optional: a config.toml written before the key existed has none
        event_retention_days=max(0, int(r.get("event_days", 0))),
        worktree_budget_gb=int(r["worktree_budget_gb"]),
        min_free_gb=max(0, int(r.get("min_free_gb", 20))),
        repos=repos,
        specialists=specialists,
        policy=policy,
        extra={**settings, "additional_repos": s.get("additional_repos", [])},
        audit=_audit(t.get("audit") or {}),
        replay_pool_share=_replay_share(s.get("replay_pool_share", 0.5)),
        replay_pool_slots=_replay_slots(s.get("replay_pool_slots")),
        context=context,
        ci=_ci(t.get("ci") or {}),
        deferral=_deferral(t.get("deferral") or {}),
        checks=_checks(t.get("checks") or {}),
        stepback=_stepback(t.get("stepback") or {}),
        webhook=_webhook(t.get("webhook") or {}),
        author_lanes=_author_lanes(t.get("author_lanes") or {}),
        local_engines=local_engines,
    )


def _replay_share(value: Any) -> float:
    """`[scheduling] replay_pool_share`, clamped to 0..1; a bad value is logged and the
    default used: an eval-only setting never keeps the daemon from starting."""
    try:
        return min(1.0, max(0.0, float(value)))
    except (TypeError, ValueError):
        log.warning("[scheduling] replay_pool_share %r is not a number; using 0.5", value)
        return 0.5


def _replay_slots(value: Any) -> dict[str, int]:
    """`[scheduling] replay_pool_slots` (pool -> slots): a bad table or entry is logged and
    left out (that pool keeps the default share), never fatal."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        log.warning("[scheduling] replay_pool_slots %r is not a table; ignored", value)
        return {}
    out: dict[str, int] = {}
    for k, v in value.items():
        try:
            if isinstance(v, bool):
                raise TypeError("a boolean")
            out[str(k)] = max(0, int(v))
        except (TypeError, ValueError):
            log.warning("[scheduling] replay_pool_slots.%s = %r is not a count; ignored", k, v)
    return out


def _skip_labels(value: Any) -> tuple[str, ...]:
    """`[scheduling] skip_labels`, lower-cased: GitHub label names are case-insensitive."""
    return tuple(x.lower() for x in _strings(value))


def _deny_exec(value: Any) -> tuple[str, ...]:
    """`[lanes] deny_exec`, strictly: a string would split into characters ("~", "/") and an
    empty entry resolves to the working directory, and either denies every program a lane runs."""
    if not isinstance(value, list | tuple) or not all(isinstance(x, str) for x in value):
        raise ValueError("[lanes] deny_exec must be a list of paths")
    for x in value:
        if not (x.startswith("/") or x.startswith("~/")) or x.rstrip("/") in ("", "~"):
            raise ValueError(f"[lanes] deny_exec entry {x!r}: need an absolute or ~/ path below /")
    return tuple(value)


def _audit(a: dict[str, Any]) -> AuditConfig:
    return AuditConfig(
        enabled=bool(a.get("enabled", True)),
        max_concurrent=max(0, int(a.get("max_concurrent", 1))),
        report_repo=str(a.get("report_repo") or ""),
        report_branch=str(a.get("report_branch") or "main"),
        post_live=bool(a.get("post_live", False)),
        exclude_repos=tuple(str(x) for x in a.get("exclude_repos") or ()),
    )


def _strings(value: Any) -> tuple[str, ...]:
    """A list of strings; one written as a bare string is one entry, not one per letter."""
    return (str(value),) if isinstance(value, str) else tuple(str(x) for x in value or ())


_REPO_NAME = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def _repo_names(value: Any, key: str) -> tuple[str, ...]:
    repos = _strings(value)
    for r in repos:
        if not _REPO_NAME.match(r):
            raise ValueError(f"{key} entry {r!r}: need owner/name")
    return repos


def _review_like(value: Any, repos: tuple[RepoConfig, ...]) -> dict[str, str]:
    """`[review_like]`: alias -> the skills repo it is reviewed exactly like, for a repository
    the public skills config.json must not name. An alias the skills config already lists, or
    of a repository it does not list, is dropped with a warning (that alias is then not
    reviewed at all, rather than ad hoc): the skills repo is re-read on every load."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError('[review_like] must be a table: { "owner/name" = "owner/name" }')
    by_name = {r.repo.lower(): r.repo for r in repos}
    out: dict[str, str] = {}
    for alias, base in value.items():
        alias, base = str(alias).strip(), str(base).strip()
        if not _REPO_NAME.match(alias) or not _REPO_NAME.match(base):
            raise ValueError(f"[review_like] {alias!r} = {base!r}: need owner/name on both sides")
        if alias.lower() in by_name:
            log.warning("[review_like] %s has a skills entry of its own: alias ignored", alias)
        elif base.lower() not in by_name:
            log.warning("[review_like] %s: %s has no skills entry, not reviewed", alias, base)
        else:
            out[alias] = by_name[base.lower()]
    return out


def _with_aliases(
    aliases: dict[str, str], repos: tuple[RepoConfig, ...], specialists: tuple[Specialist, ...]
) -> tuple[tuple[RepoConfig, ...], tuple[Specialist, ...]]:
    """Each alias as a copy of its base's skills entry (skill, enabled, phase 1, sister and
    upstream repos), and in every specialist's repo lists its base is in."""
    if not aliases:
        return repos, specialists
    by_name = {r.repo: r for r in repos}

    def plus(names: tuple[str, ...]) -> tuple[str, ...]:
        return names + tuple(a for a, b in aliases.items() if b in names)

    return (
        repos + tuple(dataclasses.replace(by_name[b], repo=a) for a, b in aliases.items()),
        tuple(
            dataclasses.replace(
                s, repos=plus(s.repos), phase2_exclude_repos=plus(s.phase2_exclude_repos)
            )
            for s in specialists
        ),
    )


def _context(c: dict[str, Any]) -> ContextConfig:
    d = ContextConfig()
    return ContextConfig(
        sister_owners=_strings(c.get("sister_owners", d.sister_owners)),
        sister_max_repos=max(0, int(c.get("sister_max_repos", d.sister_max_repos))),
        sister_budget_minutes=max(1, int(c.get("sister_budget_minutes", d.sister_budget_minutes))),
        backport_tracker=_backport_tracker(c.get("backport_tracker", d.backport_tracker)),
    )


def _backport_tracker(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ValueError('[context] backport_tracker must be a table: { "owner/repo" = "url" }')
    return {str(k): str(v).strip() for k, v in value.items() if str(v).strip()}


def _ci(c: dict[str, Any]) -> CiConfig:
    pattern = str(c.get("ignore_checks") or DEFAULT_CI_IGNORE)
    try:
        re.compile(pattern)
    except re.error as exc:
        raise ValueError(f"[ci] ignore_checks is not a valid regex: {exc}") from exc
    return CiConfig(
        enabled=bool(c.get("enabled", True)),
        interval_seconds=max(30, int(c.get("interval_seconds", 180))),
        watch_hours=max(1, int(c.get("watch_hours", 12))),
        ignore_checks=pattern,
    )


def _checks(c: dict[str, Any]) -> ChecksConfig:
    d = ChecksConfig()
    out = ChecksConfig(
        enabled=bool(c.get("enabled", d.enabled)),
        app_id=str(c.get("app_id") or "").strip(),
        private_key=Path(str(c.get("private_key") or d.private_key)).expanduser(),
        name=str(c.get("name") or d.name).strip(),
        interval_seconds=max(10, int(c.get("interval_seconds", d.interval_seconds))),
        exclude_repos=_strings(c.get("exclude_repos")),
    )
    if out.enabled and not out.app_id:
        raise ValueError("[checks] enabled needs app_id")
    return out


REFUSAL_FALLBACK_SLOTS = 4  # the refusal fallback's pool when the config names none
LOCAL_ENGINE_SLOTS = 4  # a local engine's pool when the config names none


def _lane_pools(
    s: dict[str, Any], t: dict[str, Any], local_engines: dict[str, LocalEngine]
) -> dict[str, int]:
    pools = {
        str(k): max(1, int(v))
        for k, v in (s.get("lane_pools", DEFAULT_LANE_POOLS) or {}).items()
        if str(k) != "gpt"  # gpt always follows the per-account budget (slots.py)
    }
    # the refusal fallback's lanes are gated too: a burst of refusals must not start one
    # lane per refused reviewer across every run at once
    fallback = str((t.get("lanes") or {}).get("refusal_fallback", "grok-4.7")).strip()
    if fallback and fallback.split("-", 1)[0] != "gpt":
        pools.setdefault(fallback.split("-", 1)[0], REFUSAL_FALLBACK_SLOTS)
    for engine in local_engines.values():
        if engine.pool:
            pools.setdefault(engine.pool, LOCAL_ENGINE_SLOTS)
    return pools


def _webhook(c: dict[str, Any]) -> WebhookConfig:
    d = WebhookConfig()
    out = WebhookConfig(
        enabled=bool(c.get("enabled", d.enabled)),
        listen=str(c.get("listen") or d.listen).strip(),
        path=str(c.get("path") or d.path).strip(),
        secret_file=Path(str(c.get("secret_file") or d.secret_file)).expanduser(),
    )
    host, _, port = out.listen.rpartition(":")
    if not host or not port.isdigit() or int(port) > 65535:
        raise ValueError(f"[webhook] listen must be host:port, not {out.listen!r}")
    if not out.path.startswith("/"):
        raise ValueError("[webhook] path must start with /")
    return out


def _local_engines(c: dict[str, Any]) -> dict[str, LocalEngine]:
    out: dict[str, LocalEngine] = {}
    for name, node in c.items():
        url = str(node.get("metrics_url") or "").strip()
        if not url.startswith(("http://", "https://")):
            raise ValueError(f"[local_engines.{name}] needs a metrics_url")
        out[str(name)] = LocalEngine(
            metrics_url=url,
            max_requests=max(1, int(node.get("max_requests", 10))),
            pool=str(node.get("pool") or "").strip(),
        )
    return out


def _author_lanes(c: dict[str, Any]) -> AuthorLanesConfig:
    d = AuthorLanesConfig()
    return AuthorLanesConfig(
        dir=Path(str(c.get("dir") or d.dir)).expanduser(),
        cooldown_minutes=max(1, int(c.get("cooldown_minutes", d.cooldown_minutes))),
        relay_url=str(c.get("relay_url") or d.relay_url).strip().rstrip("/"),
        relay_key_file=Path(str(c.get("relay_key_file") or d.relay_key_file)).expanduser(),
        relay_config=Path(str(c.get("relay_config") or d.relay_config)).expanduser(),
    )


def _stepback(c: dict[str, Any]) -> StepbackConfig:
    d = StepbackConfig()
    return StepbackConfig(
        enabled=bool(c.get("enabled", d.enabled)),
        hold=bool(c.get("hold", d.hold)),
        min_round=max(2, int(c.get("min_round", d.min_round))),
        min_blockers=max(1, int(c.get("min_blockers", d.min_blockers))),
        min_recent=max(2, int(c.get("min_recent", d.min_recent))),
    )


def _deferral(d: dict[str, Any]) -> DeferralConfig:
    since = str(d.get("tracking_required_since") or "")
    if since:
        try:
            dt = parse_ts(since)
            dt = (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).astimezone(UTC)
            since = fmt_ts(dt.replace(microsecond=0))
        except ValueError as exc:
            raise ValueError(f"[deferral] tracking_required_since {since!r}: {exc}") from exc
    return DeferralConfig(
        file_owners=_strings(d.get("file_owners", ("dashpay",))),
        file_repos=_strings(d.get("file_repos")),
        tracking_required_since=since,
    )
