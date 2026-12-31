# reviewsys

PastaClaw's PR review system: polls GitHub, schedules two-phase LLM reviews
(triage → cheap Phase-1 reviewers → verifier → blocker gate → Phase-2 reviewers →
final verifier), and posts one GitHub review per PR head with inline comments.

It replaces the crontab + `review_orchestrator.py` pipeline that lived in the
OpenClaw workspace. Design goals, in order: **no silent stalls**, small, typed,
tested, one daemon, one SQLite file, no lock files.

## Layout

| module | responsibility |
|---|---|
| `daemon.py` | single-threaded tick loop: ingest, notify, route, supersede, reap, schedule, watchdog, gc |
| `ingest.py` | GitHub GraphQL poll → `prs`/`heads`; notifications and inline-comment replies → `inbox` |
| `router.py` | inbox → priority heads (`@thepastaclaw review`, review_requested, replies under a bot finding on a reviewed commit) or own-PR comment batches → OpenClaw wake. A review request or a trusted human's `@thepastaclaw review` on a commit already reviewed starts a fresh review of it: once per request (the bot is still among the requested reviewers) and once per mention comment that asks in the commenter's own words, at most 3 per commit for each of the two |
| `scheduler.py` | starts every eligible head (priority first; `max_runs` safety cap), debounce, single-flight per PR, retries with backoff, supersede/cancel |
| `reaper.py` | heartbeat + deadline enforcement; kills process groups; no run can be ghosted |
| `worker.py` | one run: worktree → (unchanged diff: carry the earlier review, done) → select + triage → context → phase1 → verify1 → gate → phase2 → verify2 → publish (deep backlog: context → phase2 → verify2 → publish) |
| `prep.py` | one cheap lane answers both pre-review questions: the effort tier and the discretionary specialists |
| `triage.py` | the tier guide and rules (trivial/low/normal/critical); the tier picks each phase's `--effort`; runs alone when there are no specialists to choose |
| `select.py` | specialist selection: the selector lane (runs alone without triage) and the heuristic fallback |
| `quota.py` | Phase-1 model ladder: remaining Antigravity / Z.AI quota via the proxy's management `api-call`, or room on a local engine; first rung with quota runs |
| `lane.py` | runs `claude --bare --permission-mode plan` in the worktree, captures JSON + token usage; stoppable mid-run; correction turns in the lane's own session |
| `lanepool.py` | machine-wide lane slots per model family (`flock` files) and one priority line per pool, shared by every worker; the only concurrency limit on reviews |
| `prompts.py` | assembles prompts from the `thepastaclaw/skills` repo templates |
| `contract.py` | reviewer/verifier JSON contracts and their deterministic normalization (echo fields, prior hashes); legacy-compatible `finding_hash` / `dedupe_key` |
| `dedupe.py` | within-batch same-root collapse; cross-round matching against existing inline comments |
| `publish.py` | pure `render(ReviewModel)`; diff position mapping; posting; CodeRabbit reactions |
| `labels.py` | mirrors the bot's standing verdict onto a `pastaclaw:*` PR label (repos that define them) |
| `late.py` | later review rounds (policy v11): each finding's code status against the previous final review, and what happens to new findings on unchanged code (see [Converging review rounds](#converging-review-rounds-policy-v11)) |
| `ledger.py` | the issue ledger: every issue raised on a PR and where it stands, folded from its event history; write-only under policy v11, what policy v12 decides from |
| `rules.py` | policy v12, pure: the finder candidate contract, verify+match parsing, the code rules over it and the ledger verdict |
| `quality.py` | `reviewsys quality`: late finds, fate coverage, silent drops, re-raises, contract failures |
| `ci.py` | CI after the verdict: watches an APPROVE until CI finishes; a related failure moves it to COMMENT via one cheap lane |
| `github.py` | PR metadata, review threads, evidence bundle, gate/status comment |
| `sister.py` | sister Dash repos (Cargo.lock pins + configured `sister_repos`) checked out read-only for the lanes, shared across runs |
| `drift.py` | base drift: base commits since the merge base that touch the PR's files, merge conflicts with the current base |
| `status.py` | `reviewsys status --json` + watchdog predicate |
| `privacy.py` | which repositories are public (GitHub's `private` flag, kept in kv): the only ones the public outputs may name |
| `author_lanes.py` | per-author priority lanes: a key owner's own OpenAI/Codex endpoint runs the GPT lanes of a box-ticked priority review of a PR by one of the owner's logins; falls back to the shared pool |
| `doctor.py` | gh auth, claude launcher, skills, proxy single-`stop_sequences` probe per model, quota per Phase-1 rung |

State: `~/.reviewsys/review.db` (SQLite, WAL). Tables: `prs, heads, runs, steps, lanes, findings, posted_findings, reviews, inbox, events, kv, audits, audit_findings, issues, issue_events`.

## Model policy and effort tiers

Models, agents and default reasoning levels come from `review_model_policy` in the
skills repo's `config.json`, read at every config load (no redeploy to change them).
If the policy has a `triage` block, a `gpt-6.2-sol --effort low` lane rates each PR
and the tier picks the `--effort` of the reviewer lanes; verifiers keep their fixed
level. The same lane also picks the discretionary specialists (see
[The prep lane](#the-prep-lane-tier-and-specialists-in-one-call)). Blockers always win: a Phase-1 blocker publishes the preliminary review
regardless of tier. `trivial` with no blockers publishes a *final* review from
Phase 1 only and says so in the provenance block. Triage failure falls back to
`fallback_tier` and is recorded as a `triage.degraded` event. `normal` is the
default tier; `critical` requires both a large or intricate diff *and* a change to
a critical surface (consensus, funds, cryptography, key handling, peer-facing
deserialization, migrations), and the triage must name what meets the bar. Size
alone never qualifies, and the tie-break is the lower tier. This replaced the
"large *or* sensitive, when unsure go higher" wording on 2026-09-10 after 87 % of
runs came out critical.

| tier | Phase 1 (ladder rung, capped by the rung's `reasoning`) | Phase 2 |
|---|---|---|
| trivial | high | skipped |
| low | high | medium (gpt-6.2-sol) |
| normal | max | high (gpt-6.2-sol) |
| critical | max | high (gpt-6.2-astra) |

A tier may set `phase2_model` to run its Phase-2 reviewers (and the confirmation pass) on
a model other than `phase2.reviewer.model`; the verifiers, the conversation lane and the
stepback pass keep their own models. The tier needs a `phase2` effort, the model needs a
degraded-mode substitute when the policy has a `degraded` block, and a comparison on that
tier cannot use the same model. `doctor` probes every tier model.

Efforts are validated against `low|medium|high|xhigh|max` at load. Every lane's
effort is stored in `lanes.effort`, the tier in `runs.tier`, and both are printed
in the review's provenance block and the gate comment. Without a `triage` block the
policy behaves as a single `normal` tier at the configured reasoning levels.

### The prep lane: tier and specialists in one call

Before the review starts two questions are asked: which tier the PR is (above) and which
discretionary specialists review it. They used to be two lanes in a row, the selector on
`selector_model` (`gpt-5.6-terra`) and then triage, each with a pool slot and a cold start
of its own, though neither reads the other's answer (since v0.23: selection 43 s on
average, max 126; triage 14 s, max 115). Since 2026-10 one lane (`prep.py`, role `prep`,
artifacts in `run-N/prep/attempt-*`) on the triage model and effort asks both, in two
separated sections of one prompt: triage's tier guide and decision rules and the
selector's specialist list and rule word for word. It replies with one object,
`{"tier", "tier_reasoning", "selected", "selection_reasoning"}`.

- Each half is validated on its own: an unknown tier falls back to `fallback_tier`
  (`triage.degraded`), a missing or non-list `selected` to the selector's trigger
  heuristics (`select.degraded`); unknown specialist ids are dropped as before. One broken
  half never discards the other: the second attempt only fills the half still missing.
  Both attempts run on the triage model; the selector's second attempt used to go to the
  Phase-2 model, which is the same `gpt-6.1-sol` pool since policy v10.
- A quota-shaped lane failure (stderr, never model output) flips the run into degraded mode
  and asks the stand-in once more for the half (or both) that fell back, as the two lanes
  did; the event detail reads `prep lane: …`.
- Outputs are unchanged: `selector.json` / `triage.json`, `runs.tier`, `Triage.method`
  (`llm:<model>` / `fallback`), the provenance line, and both the `select` and `triage`
  step rows. The rows start and end together, so the progress profile (step durations by
  name over the last 40 runs) reads old runs, where they ran one after the other, and new
  ones alike: while both run the estimate counts the longer, and while both are still to
  come it counts both, about 45 s too much at the very start of a run.
- Without triage (a policy with no `triage` block, or a light audit, which reviews at a
  fixed tier) the selector runs alone as before; with no discretionary specialists (the
  selection comes from config) triage runs alone. Conversation runs ask neither.

### Phase-1 roster, points gate, single-stage tiers, repos without Phase 1

Four policy knobs trade Phase-1 latency for value. They were set from the 2026-09-30
per-agent audit: across 14 days, the Phase-1 specialists produced almost nothing no
other lane found, only 10-18% of Phase-2 findings had been raised in Phase 1, and
Phase 1 scored 4-10x lower value per token than Phase 2. All four are off when absent.

- `phase1.specialists` (list of specialist ids): Phase 1 runs `general` plus only these,
  when the selector picked them. Always-run specialists are not exempt. Phase 2 still
  runs every selected specialist.
- `phase1.gate` (`{"block_above": N, "weights": {...}}`): the verified Phase-1 findings
  are scored (default weights `blocking` 3, `suggestion` 1, `nitpick` 0), and Phase 2 is
  deferred only when the total is **above** `block_above`. Scored are the findings new to
  this head plus carried-forward (STILL_VALID) blockers; carried suggestions are not, or an
  earlier round's unaddressed suggestions would hold every later head at Phase 1. Under the
  budget, Phase 2 runs and the final verifier re-adjudicates the Phase-1 findings with
  everything else. A preliminary review held back by suggestions alone is published as
  COMMENT, never APPROVE, and a head whose final review already stands (a same-sha
  re-review) is never held back by suggestions alone. The gate only defers a Phase 2 that
  would run: a tier without Phase 2 (`trivial`) publishes Phase-1-only as before, a verified
  blocker still as a preliminary REQUEST_CHANGES. The `gate` step records `points` and
  `block_above`; the gate comment prints them when the gate deferred. Without a gate, any
  verified blocker defers Phase 2.
- The Phase-1 roster only slims down when a Phase 2 follows; a Phase-1-only review (the
  `trivial` tier, light audits) keeps every selected specialist.
- `triage.tiers.<tier>.single_stage: true`: no gate for that tier. The Phase-1 reviewers
  (on their ladder model) run *beside* the Phase-2 reviewers, and the final verifier
  weighs both sets. The verifier is told the Phase-1 claims are unverified. There is no
  `verify1` or `gate` step. It is meant for `critical` changes, whose authors are expected
  to have reviewed them closely already, so a gate only adds latency. Phase 1 is extra
  coverage here: if it fails on every rung its output is dropped (`phase1.failed_single_stage`,
  disclosed as for a Phase-1 failure), never the review. The failure is recorded the moment it
  happens (the `phase1` step's error and the event), so the status page shows why Phase 1 is
  red while Phase 2 is still going; the output is dropped once Phase 2 is done. If Phase 2 fails, the Phase-1
  lanes are stopped and the run fails as usual. Disclosed as "Single stage: Phase 1 and
  Phase 2 reviewed this head side by side".
- `repos[].phase1: false` in the skills config: reviews of that repo skip Phase 1 and go
  straight to Phase 2 (`phase1` step `skipped`, event `phase1.skipped_repo`), titled
  "Final validation — Phase 2 only (no Phase 1 for this repository)". A `trivial` change
  there reviews in Phase 2 at `low` effort. Audits keep their own flow.

CLIProxyAPI clamps `--effort` to the `thinking.levels` declared per model in its
config; the zai GLM entries must declare `[low, high, max]` or `max` reaches z.ai
as `high` (fixed on the box 2026-09-08).

### Phase-1 model ladder (spend included quota first)

`review_model_policy.phase1.candidates` is an ordered list of Phase-1 reviewer
models; each may name the subscription whose remaining quota gates it:

```json
"candidates": [
  {"model": "gemini-3.8-flash-high", "reasoning": "high", "quota": {"provider": "antigravity", "group": "Gemini Models"}},
  {"model": "glm-5.3-flash", "reasoning": "max", "use_up_to": "high", "quota": {"provider": "zai"}},
  {"model": "muse-spark-1.3-contributor", "agent": "muse-reviewer", "reasoning": "xhigh"}
],
"quota_reserve": 0.15
```

At the start of Phase 1 the worker walks the ladder and runs every Phase-1 lane
on the first rung whose subscription still has at least `quota_reserve` of
*every* window (5-hour and weekly) left. A rung without `quota` is never gated,
so the pay-per-token last rung always resolves. A failed lookup skips the rung
rather than gambling on a lane that may die on 429 an hour in. A rung's
`reasoning` is a *cap*: the lane runs at the lower of the tier's `phase1` effort
and the rung's (Gemini through Antigravity tops out at `high`, the Muse
contributor tier at `xhigh`). If a Phase-1 lane still fails on its rung (rate
limit, dead upstream, malformed output twice) the run drops to the next rung
for that role and the rest (`phase1.model_fallback`) instead of failing; only
the last rung's failure fails the run. A rung may also carry `use_up_to`, an
effort ceiling: when the tier asks for more than that the rung is passed over
without a quota lookup ("not used above high effort; tier asks max"), and the
fallback below a failed rung honours it too. This exists for GLM, which is a
good reviewer up to `high` but at `max` thinks for 50–150 min per lane
(measured 2026-09-09..16 over 118 lanes: median 51 min, p90 136; Gemini at
`high` median 12, Muse at `xhigh` median 5), so `normal` and `critical` tiers
go to Gemini or Muse and only `trivial`/`low` still use GLM. Phase 1 always
runs; the ceiling only changes which rung runs it. Only the last rung may be ungated; the
`phase1.reviewer` node stays the declared default whose `reasoning` seeds the
tier table. The choice is recorded
as `phase1.model_selected`, stored per lane in `lanes.model` / `lanes.effort`,
and disclosed in the review: "Phase 1 model: gemini-3.8-flash-high — antigravity quota: 5h 90% left,
weekly 60% left; passed over …". Without a
`candidates` list the policy is a single ungated rung (`phase1.reviewer`).

A rung on an inference server of our own uses `"quota": {"provider": "local", "account":
"NAME"}` and `[local_engines.NAME]` in config.toml (`metrics_url`, `max_requests`, `pool`; the
address stays out of the public policy). Its metrics page is read at every choice, never from
the cache: the rung is passed over when the server does not answer, runs `max_requests`
requests (everyone's), or a review lane already waits in `pool`. A rung may also set
`timeout_minutes` (instead of `lane_timeout_minutes`) and `attempts` (default 2), so a hung
server costs one short lane before the run moves on. An unknown engine name skips the rung.

Quota is read through CLIProxyAPI's management API (`~/.cli-proxy-api/management-key`),
which has no quota endpoint of its own but relays a request signed with a stored
credential (`POST /v0/management/api-call`, `$TOKEN$` placeholder), so keys never
leave the proxy: Antigravity via `cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary`
(per quota group, `remainingFraction` per bucket), Z.AI via
`api.z.ai/api/monitor/usage/quota/limit` (`CREDIT_LIMIT` percentage used). With
several credentials the best one counts, since the proxy fails over between
them; `account` in a rung's `quota` pins one credential (Antigravity email or
zai provider name). `reviewsys doctor` prints each rung's account and windows and
runs one real launcher lane per rung. Models whose
upstream rejects `stop` (Gemini through Antigravity, Meta) pass the doctor probe
on a stop-free request; Claude Code lanes never send one. New model aliases must
also be allowed by the launcher's `resolve_model_alias` (`gemini-*`, `muse-*`).
Effort clamping per rung, verified in the proxy request logs on 2026-09-10:
Gemini through Antigravity tops out at `thinkingLevel: high` (`max` → `high`);
the Muse contributor tier has no `max`, so `max` → `reasoning_effort: xhigh`;
GLM honours `max`. The Antigravity quota endpoint answers 403 "no valid license"
unless the request carries an Antigravity client `User-Agent`.

### Sharing the box with CI

The Mac Studio also hosts a GitHub Actions runner whose Rust builds drive the
load average past 100. Under that load CLIProxyAPI's management API stalled
past a 10 s timeout and one review fell to the paid Muse rung although Gemini
had quota (dash#7107, 2026-09-10). Mitigations: `claude` lanes spawn at nice 10
(`lane.LANE_NICE`), quota lookups use a 30 s timeout with one retry and then
fall back to the last successful reading if it is under an hour old
(`quota.cached_reader`, kv `quota.last:<provider>[:<group>]`); only with no
usable reading is the rung skipped. On the box itself the proxies should run as
`ProcessType Interactive` / `Nice -10` and the runner as `Background` / `Nice
10`, priorities only so CI keeps full parallelism when the box is otherwise
idle; that needs sudo (`~claw/prioritize-proxies.sh`).

### A provider's content refusal never fails the review

OpenAI's cyber-risk filter refuses some security-review requests at random ("API Error: 400
This content was flagged for possible cybersecurity risk"): in the 7 days to 2026-11-28 it
refused 352 lane attempts in 201 of 3,174 runs (155 sibling lanes were stopped with them),
every one on `gpt-6.2-astra` or `gpt-6.2-sol`, three in four on the security-auditor, and 96
runs failed outright, 87 of them on the security-auditor
(dashpay/platform#6354, #6285). It is the accumulated review (the PR's code and the analysis
of it, often 20 turns in), not the prompt's wording, that trips it, and the same request can
pass the next time. Such a refusal is its own failure (`LaneResult.refused`, read from Claude
Code's API error, never model output; `FailKind.REFUSED`). The lane's retry runs once on
`[lanes] refusal_fallback` (`grok-4.7`, another provider; "" turns it off) instead of the
same model (event `lane.refused`), and the review names it as standing in for the model that
refused. A reviewer lane refused there too is left out of its phase (`lane.refused_dropped`):
the review finishes without it and its provenance says, in bold, which reviewer it went
without and why (and, when the fallback failed for another reason, that it did). A phase every
reviewer of which was refused, or a verifier refused on both models, fails the run as
`refused`, retried with backoff like an infrastructure failure.

The fallback is a stand-in, and the pause-mode policy keeps stand-ins out of reviews because
they found far less (2026-11-24); here the choice is between a stand-in for one lane and no
review at all. So a review with a lane on the fallback or a reviewer left out is no
full-strength review: it never approves (`Provenance.reduced`; blockers still request
changes), the run is marked `degraded` so later rounds do not treat its code as reviewed, the
late-blocker confirmation and the step-back (`primary_only`) never fall back, and the
fallback's lanes take slots in their own model pool (4 unless `lane_pools` names it). Such a
run shows as degraded on the dashboard; its `lane.refused` / `lane.refused_dropped` events say
why (not a quota outage).

### Reviews are static: lanes never build

Every lane runs under `sandbox-exec` with a profile that allows everything but
executing anything under `[lanes] deny_exec` (default
`config.DEFAULT_LANE_DENY_EXEC`: the rustup toolchains and cargo proxies, make,
cmake, ninja, go, xcodebuild and the Xcode toolchains, clang/cc/ld, swift, java,
npm/yarn/pnpm, sccache). The kernel enforces it for every process the lane
starts, so a project script that runs cargo is stopped too. `git` stays usable:
`/usr/bin/git` goes through `xcrun` into Xcode's `usr/bin`, which is why those
two are not on the list. Set `deny_exec = []` to turn the sandbox off; with no
`sandbox-exec` (Linux) lanes run unsandboxed. Reviewer and verifier prompts say
the review is static and point at the PR's CI instead: the head's check runs
and commit statuses are in the evidence as `ci`, and lanes may run
`gh pr checks` / `gh run view --log-failed` for the current state. Why
(2026-10-01): with parallel lanes and up to 9 runs, lanes built dashd, the
platform workspace and the iOS FFI side by side (each run in its own worktree,
so each a cold build); the box went to load 900 and 60 GB of swap, and a
`low`-tier dashwallet-ios review spent a 3-hour lane timeout polling an FFI
build with `sleep 420`.

### Review context: sister repos and base drift

The context step adds two best-effort evidence keys to every review (not to conversation
runs; an audit gets only the first). Why (2026-10-16 lane audit): in most missed maintainer
asks the lanes lacked the code that mattered: rust-dashcore (`key-wallet`, `dash-spv`) and
Tenderdash were not on the box, and nobody looked at what had landed on the base since the PR
branched.

- **`sister_repos`** (`sister.py`): the git dependencies the PR's root `Cargo.lock` pins from
  a `[context] sister_owners` GitHub owner (default `dashpay`; never the reviewed repo), each
  checked out at the pinned commit (`pinned`; a repo pinned at several commits gets the two
  with the most packages, `also_pinned`, and names the rest in `note`) and at the tip of its
  default branch (`default`), plus the repo's `sister_repos` from the skills `config.json`
  (e.g. platform → `dashpay/tenderdash`) at the default branch only. Configured repos come
  first, then by packages pinned; at most `sister_max_repos` (6) per run are checked out, the
  rest are listed with `skipped`. An unreadable `Cargo.lock` only loses the pinned repos. Repo
  names are lowercased. Mirrors are blob-less bare clones under `work/mirrors` made on first
  use (the first clone is slow, once); checkouts are detached worktrees shared by every run,
  one per (repo, commit), under `work/worktrees/sister/<owner>__<repo>@<sha12>`, reused when
  still clean at that commit (one a lane wrote into is made afresh). The default branch is the
  upstream's `HEAD` as of now (`ls-remote --symref`), else the mirror's. One run's sister
  checkouts share a `sister_budget_minutes` (10) wall-clock budget, each git step at most 5
  minutes, and stop when the run is cancelled. Everything done to one repo happens under its
  `flock` (`work/mirrors/.<owner>__<repo>.lock`): a run waits at most 2 minutes for a repo
  another run is fetching, then goes on without it. Lanes get each checkout still on disk as
  an extra `--add-dir` (the sandbox only denies exec; reads anywhere are allowed).
- **`base_drift`** (`drift.py`): against the `refs/remotes/origin/<base>` the worktree step
  fetched, `commits_behind` (merge base..base tip), `conflicting_files` (`git merge-tree
  --write-tree`: what conflicts when the head is merged onto today's base; null with an
  `error` when git cannot tell) and `base_commits_touching_changed_files` (first-parent base
  commits since the merge base that touch a path the PR changes, newest first, at most 40 of
  the latest 2000, with the overlapping `files` and the PR number parsed from `(#N)`,
  `Merge pull request #N` or `Merge #N:`).

Reviewer and verifier prompts get one short paragraph per key that is present
(`prompts.context_notes`; none for a PR with nothing landed on its base since): read the
sister repos whenever the change depends on, works around, duplicates or is driven by code
there, search their issues and PRs with `gh`, never edit them; check whether a listed base
commit already does what the PR does, supersedes it or conflicts with it. A repo that cannot
be had carries `error` (event `context.sister_failed`), a failed drift read `error` (event
`context.base_drift_failed`); neither fails the run.

gc treats each sister checkout like a run's worktree (removed after a day unused, LRU within
`worktree_budget_gb`), except that one an active run uses is never removed: a run records
every checkout it uses in kv `sister.inuse:<run id>` (under the repo's lock, before touching
it), and gc removes a sister checkout only under that lock (never waited for: a busy repo is
left for the next pass), reading the records and the checkout's mtime again there. The
records are released once the run ends. A checkout gc deleted is made again on next use.

### Output contract: normalization, correction turns, repair

A reviewer lane must answer one JSON object (`summary`, `findings`, `out_of_scope_findings`,
`review_phase`, `head_sha`, and on a re-review one `prior_finding_reconciliation` row per
prior finding). It may add `considered_dismissed[]` (`{area, concern, why_dismissed}`: what
it looked at and decided was fine, so an audit can tell "never looked" from "looked and
dismissed"). The key is optional and never fails a lane: `contract.parse_reviewer_output`
drops non-object entries, keeps at most 30 and cuts each string to 400 characters. The
verifier is shown it with the rest of the reviewer's output, so it can rescue a dismissal it
disagrees with; it is never published to GitHub. A verifier answers its own schema (`contract.parse_verifier_output`). Measured
2026-09-26..10-01, about a tenth of runs failed, and the output contract was a large part of
it: a broken answer failed the whole phase (its siblings stopped) and usually the run. Three
layers now stand between a broken answer and a failed phase, in this order:

1. **Deterministic normalization** (`contract.normalize_reviewer_output`, no model call).
   `review_phase` and `head_sha` are echo fields: the worker states both in the prompt and
   knows them. A missing or wrong `review_phase` (seen: `final`, `complete`, `planning`,
   `in_progress`, `''`; a Gemini lane on run 2883 returned only `findings` and
   `out_of_scope_findings` after 28 minutes of good work) is set to the expected phase; a
   missing `head_sha`, or a prefix of the assigned head of at least 7 hex characters, becomes
   the full sha. A `head_sha` naming any other commit is still rejected: that lane may have
   reviewed the wrong code. The verifier's `review_phase` is an echo field too and is
   normalized the same way. On a re-review, a reconciliation row's (or a carried finding's)
   `finding_hash` that is a prefix (7+ chars) of exactly one prior hash, or has exactly one
   prior hash as its prefix (`ccf9a4a010e` / `a265b2d54f12f` for 12-char hashes), becomes that
   hash; an ambiguous prefix is never guessed. Statuses only get their canonical spelling
   (`still valid` → `STILL_VALID`); a word from another vocabulary (the verifier's
   `REFUTED`, `INTENTIONAL_EXCLUSION`) is a judgment call left to the correction turn, as are
   duplicate rows, missing hashes and a STILL_VALID row no finding carries. The verifier is
   shown the normalized output. Every fix is noted: event `lane.output_normalized`
   (phase/role, model, what changed) and the lane row's `reason`, never silent.
2. **Correction turns in the lane's own session** (`[lanes] correction_turns`, default 2,
   clamped to 0..5). Reviewer and verifier lanes run with `--session-id <uuid>` instead of
   `--no-session-persistence`. When the answer has no JSON object, or still breaks the
   contract after normalization, the lane's session is resumed (`--resume <uuid>`) with one
   follow-up turn: the exact validation errors (all reconciliation problems at once), the
   schema keys, the expected `review_phase` / `head_sha`, and on a reconciliation problem
   every prior hash with its original title, the allowed statuses and the carry rule; it asks
   for the complete corrected object only. The model that wrote the answer still has
   everything it read, so it fixes what is named instead of a context-free model guessing.
   The turn runs through the same lane machinery (model, effort, launcher, `deny_exec`
   sandbox, `should_stop`, nice) inside the lane's pool slot (`lanepool.gated` holds it across
   the corrections: never released, never lined up again; a comparison lane stays in the
   `compare` pool), with a timeout of at most 30 minutes, artifacts in the lane's
   `correction-N/`, and its tokens added to the lane's row (status `corrected`). Events
   `lane.corrected` and `lane.correction_failed` (phase/role, model, turns, first error, and
   for a failure whether the answer stayed invalid or the session could not be resumed). The
   saved session (`$CLAUDE_CONFIG_DIR` or `~/.claude`, `projects/<worktree slug>/<uuid>.jsonl`,
   the only file a session leaves; megabytes for a long lane) is copied into the lane's
   `transcript.jsonl.gz` (see "Lane transcripts") and deleted when the lane's turns end; `gc` removes what a dead worker left behind, and the emptied project dirs, for
   finished runs' worktrees only (`runs.worktree`), after a day. Verified with Claude Code
   2.1.286: `--bare --print --output-format json` keeps and resumes sessions this way (from
   any cwd, prompt cache included), and a missing session exits 1 ("No conversation found
   with session ID"). The envelope's `usage` is per call, so a lane row's tokens are the sum
   of its turns; `total_cost_usd` is the session's running total, so a correction turn's
   `lane-meta.json` cost includes the turns before it, and `--max-budget-usd` (passed again)
   bounds the lane and its corrections together. `reviewsys doctor` runs one real
   keep-resume-delete round trip through the launcher ("lane sessions"), and fails it when the session lands where the cleanup cannot see it (a
   launcher with its own config dir) or cannot be deleted.
   **Lane transcripts.** Every lane keeps a session, not only the correctable ones: a lane
   without a session id gets one of its own (`--session-id`, never
   `--no-session-persistence`). When its turns end the session is written into the lane's
   artifact dir as `transcript.jsonl.gz` (every turn, tool call and tool result once, in
   order, correction turns included; subagent sessions in `subagents/`), with each thinking
   block's encrypted `signature` replaced by its length (three quarters of a transcript's
   bytes, unreadable and incompressible); spilled tool output (`<uuid>/tool-results/`) is
   not kept, the transcript has what the model was shown. The lane's opening turn also runs
   with `OTEL_LOG_RAW_API_BODIES=file:<temp dir>`, Claude Code's raw request-body log (no
   headers, thinking text redacted), outside the run dir so no lane reads another's. As
   soon as its index names the first main-thread (`query_source` "sdk") request, that one
   is kept as `first-request.json.gz` (the exact system prompt, tool schemas and opening
   messages, which the transcript does not record), the rest deleted and the directory made
   read-only: every later body would be the whole conversation again, and Claude Code's
   further writes fail quietly. Correction turns record no bodies. Both files are written
   atomically, cleared when an attempt dir is reused, and never fail a lane. A run's lanes
   are then read back from the attempt folders alone, keyed by run and lane, without the
   proxy logs. `reviewsys doctor` checks the whole path through the launcher ("lane
   sessions") whatever `correction_turns` is.
3. **The repair lane**, the last resort for an answer that still has no readable JSON object
   (the session could not be resumed, the corrections ran out, or the knob is 0): the
   context-free `repair_model` (low effort) reformats it, now told the expected
   `review_phase`, full `head_sha` and prior hashes, and its output goes through the same
   normalization and validation (lane status `repaired`). Before, 44% of repaired outputs
   failed the contract on exactly those fields.

An answer still invalid after all of that fails the attempt; the lane's second attempt
starts fresh (with its own corrections), and only then does a Phase-1 lane fall down the
ladder. (Before, an answer whose JSON parsed but broke the contract failed the phase
immediately, with no retry and no ladder.) A lane told to stop between its turns (a sibling
failed, the run was cancelled) is recorded as stopped: no correction, retry or ladder fall.

### Review body layout

The body leads with what the developer needs: title (and the degraded banner),
then a generated list of what blocks this verdict, the verifier summary, severity
counts, then every finding that could not be posted inline (line outside the
PR's diff, or GitHub refused the diff) rendered in full with its location,
body and suggestion.

The lead (`publish._blocker_lead`, under a `thepastaclaw-review-lead` marker) is
built from the same final findings as the counts line and the review event, after
late gating, the comment budget and dedupe, never from the verifier's prose (which
is written before those steps):

```
**Changes requested: 2 blockers**
- **A group member with a locked wallet can't see a proposal's amount, recipient or note** — `src/ui/tokens/token_action_screen.rs:553-574` (new)
  Impact: Group members only: with the wallet locked, the proposal screen shows blanks, so they vote without seeing what they approve.
- **Invalidate token confirmations when a cache refresh replaces the signer** — `src/ui/tokens/token_action_screen.rs:472-483` ([thread](…), carried)
Not counted: 1 disputed blocking finding(s) left to maintainers.

**New on this head:** <the verifier's summary>

🔴 2 blocking | 🟡 1 suggestion(s)
```

Each entry is a finding that counts toward the verdict: new on this head (posted
inline, "not shown inline, see below", or collapsed into another finding's comment
on the same root), still open from an earlier round (`carried`, with its thread),
or a deferral held until its tracking issue is linked (which says so). A same-root
cluster is posted as its most severe member, keeping the cluster's root id. The
heading's number is the verdict's blocker count, the same one the counts line
shows; should the list ever disagree with it, the heading drops the number and the
run records a `review.lead_uncounted` event. Disputed blockers are left out and
counted in one "Not counted" line, from the same count that withholds an approval. A non-approving review with no blocker leads
with "**Nothing blocks:**"; an approval has no lead and keeps its "Approved: nothing
here blocks the merge" line. On a re-review the verifier's summary is labelled
"New on this head". When a discussion lifts a finding, `with_lifted_findings`
strikes its lead entry (and its impact line) and recounts the heading as it
recounts the counts line ("~~1~~ 0 blockers: none remains" once all are lifted).

Every finding carries an optional one-sentence `impact` (who hits it, when, and
what they see or lose), cut to 400 characters at a word boundary. It is shown as `**Impact:**` directly under the title of
the inline comment and of a body-only finding, under the title in the lead and in
the agent prompt; it is not part of the finding hash or the dedupe key, and dedupe
strips the line before comparing a posted comment's text. Output without it parses
as before. A finding carried from an earlier round gets its impact back from its
thread's root comment when the verifier does not write a new one. The lanes are
asked for problem-first titles (what goes wrong and when, not the fix) on new
findings only: a carried finding keeps its title byte-for-byte.

Provenance (the Source line, triage, per-lane models and
efforts, the Phase-1 ladder choice) follows inside a collapsed `<details>`
block, as do the agent prompt and out-of-scope notes. `parse_diff` strips the
tab git appends after paths containing spaces; without it every finding in
such a file was reported as "not in diff" (dashwallet-ios#1118, 2026-09-10).

### Finding attribution

The verifier labels each finding's `source` with the legacy template slots
(`codex` = Phase-1 lanes, `claude` = Phase-2 lanes, `coderabbit`). Before
publishing, `publish.attribute_sources` rewrites that into the lanes that
actually raised it: within each named phase, the lanes whose own output carries
the same `finding_hash`, or every lane of the phase when the verifier retitled
or merged. The inline footer then reads
"source: gpt-6.1-sol (phase2-reviewer: general); coderabbit". On a
[comparison run](#model-comparison-a-second-model-on-a-sample-of-runs) each lane is
matched by its own output key (`general#2` for the comparison twin), so the footer
names the model that actually raised the finding.

## Backlog mode: Phase 2 only

`backlog_skip_phase1_above` in `config.toml` (default 10, `0` disables) trades depth
for throughput. When a run starts and more heads than that are queued, the worker
records the `phase1` step as `skipped`, emits `phase1.skipped_backlog`, and goes
straight to the Phase-2 reviewers and final verifier. The verifier is
told the Phase-1 block is intentionally empty. The review is titled "Final validation
— Phase 2 only (queue backlog)", the provenance says
"Phase 1 reviewers: **not run (skipped for throughput: N PRs queued, above the L
limit)**", and the gate comment carries "Phase 2 only (queue backlog)". Blockers found
by the final verifier still publish REQUEST_CHANGES. The rule never applies to a
`trivial` tier (which has no Phase 2) or when Phase 2 is disabled. Measured
2026-09-08: GLM Phase-1 lanes took 65–140 min each, sequentially; astra Phase-2 lanes
3–11 min.

The rule also applies in [degraded mode](#degraded-mode-stand-in-models-when-the-openai-pool-is-dry),
where Phase 2 runs on the stand-in: a degraded backlog is the case that can least afford
the slow Phase-1 rungs. Set `backlog_skip_phase1: false` in the degraded policy to keep
both phases (and the cross-model check) at that cost.

The rule counts queued live heads. Since reviews are bounded by model slots rather than
a run count (see [Parallel reviewer lanes](#parallel-reviewer-lanes-and-model-slots)), an
eligible head starts on the next tick, so the queue only gets deep (and the rule only
triggers) while `max_runs` holds heads back, or with heads still in debounce/backoff.

## Degraded mode: stand-in models when the OpenAI pool is dry

The primary OpenAI model (`gpt-6.1-sol` since policy v10, `gpt-6-astra` before) sits on the critical path of every run (triage, Phase-1 gate verifier,
Phase-2 reviewers, final verifier, conversation lane) and the selector/repair models
share the same Codex pool, so when that pool is out of quota every run dies on a 429
and PRs silently get no review (2026-09-17: 60 failed runs in 8 h). With a
`review_model_policy.degraded` block in the skills config the pipeline keeps going:

```json
"degraded": {
  "sentinel": "gpt-6-astra",
  "phase1_effort_cap": "high",
  "substitutes": {
    "gpt-6-astra":  {"model": "muse-spark-1.3-contributor", "effort_cap": "xhigh"},
    "gpt-5.6-terra": "muse-spark-1.3-contributor",
    "gpt-5.6-luna":  "muse-spark-1.3-contributor"
  }
}
```

- **Detection.** Before every run the worker sends one 1-token request for the
  `sentinel` through the proxy (cached 2 min in `kv degraded.probe`). Only a
  quota-shaped answer (HTTP 429, "cooling down", "usage limit") counts; a dead proxy
  or a 5xx does not, because swapping models would not help. A lane that dies on a
  quota error mid-run (reviewer, verifier, prep, triage or selector) flips the run over on
  the spot, gets its attempts again on the stand-in, and records a 20-minute hold so
  the following runs start degraded even if a tiny probe happens to get through.
  The daemon re-probes every 2 minutes so the mode clears by itself once quota is
  back (a lane-observed hold keeps it on for its 20 minutes first), and sends one
  Slack alert per transition (`degraded.transition` event). Only a lane's *stderr*
  is classified, never model output: a reviewer discussing rate limits in the PR
  under review must not flip the system.
- **What changes.** Every lane whose model has a substitute runs on it, with the
  lane's effort clamped to the substitute's `effort_cap`. Phase 1 stays on its own
  ladder but the tier effort is capped at `phase1_effort_cap` (`high`), so the GLM
  rung (passed over above `high`) and Gemini stay eligible instead of every Phase 1
  landing on the paid Muse rung too. Both phases run, except under a deep queue: the
  backlog shortcut still applies (`backlog_skip_phase1`, default true), so a degraded
  backlog run goes straight to Phase 2 on the stand-in instead of waiting on the slow
  Phase-1 rungs — a review then has no cross-model check, which is the trade the queue
  buys. Set it false to keep both phases regardless of the queue.
  A degraded review never APPROVEs (it stops at COMMENT);
  blockers still REQUEST_CHANGES; and a same-sha re-review in degraded mode never
  retracts a standing full-strength approval (`review.verdict_kept`).
- **Disclosure.** Review title `⚠️ DEGRADED — …`, a warning block under the title
  naming the reason and the stand-ins, `- **Degraded mode**: …` and
  "`muse…` (standing in for `gpt-6-astra`)" in the provenance and final gate comment,
  `runs.degraded=1`, events `degraded.run` /
  `degraded.entered_midrun`, and `reviewsys status` prints a `mode:` line.
- **Operator override.** `reviewsys degraded on|off|auto` (`--probe` re-probes now);
  `doctor` prints the current state and probes every stand-in model.
- Without a `degraded` block nothing changes: a primary-model outage fails runs as
  before.

## Model comparison: a second model on a sample of runs

A `review_model_policy.comparison` block runs a second model beside the primary one
on a sample of runs, so a new model can be judged against the one it replaced on
real PRs (policy v10: `gpt-6.1-sol` primary, `gpt-6-astra` on 25 % of `critical`
runs):

```json
"comparison": {"model": "gpt-6-astra", "tiers": ["critical"], "fraction": 0.25}
```

- **Selection.** After triage, a run whose tier is listed is picked when a stable
  hash of `repo#number@sha` falls under `fraction`, so a retried run makes the same
  choice. Never on an audit or in degraded mode (both sets would run on the same
  stand-in). The comparison model must differ from the Phase-2 model (checked at
  load). Event `compare.selected` records the pair.
- **What runs.** Every Phase-2 reviewer lane (general and each specialist) also runs
  on the comparison model at the same effort, keyed `<role>#2`, on a thread pool of
  its own so the primary lanes keep their `phase_parallelism`. Not on the fresh final
  pass: it would double an already large verifier prompt. A comparison run skips the first
  review's second Phase-2 pass, which its twins already stand in for. The verifier gets both sets
  in the one Phase-2 block under neutral labels (`general/a`, `general/b`; which one
  is the comparison model is drawn per run), and the primary verifier alone decides
  the verdict. Comparison output never answers or resolves a finding thread.
- **It never holds the review up.** Comparison lanes take their slots in a
  machine-wide `compare` lane pool (`[scheduling] lane_pools.compare`, default 2),
  never the production `gpt` one: a slot is held for the whole lane, so a comparison
  lane in the production pool could make a primary lane (even its own run's retry)
  wait. They still use the same OpenAI accounts, whose stream budget the `gpt`
  pool is, so one only starts while no lane is in the `gpt` line and that pool has an
  idle reviewer slot at that moment; the `compare` pool bounds how far they can overshoot when production
  picks up after they started. Each gets one attempt. A failed one is dropped (`compare.lane_dropped`), and
  one still running (or still waiting for a slot) 20 minutes (`COMPARE_GRACE_MINUTES`)
  after the last primary lane of its phase finished is stopped and dropped the same
  way, with a reason saying which. A quota error on one
  never flips the run into degraded mode or onto a stand-in. A phase that fails
  stops its comparison lanes too. Per phase, `compare.lanes` records `kept=N
  dropped=M`.
- **Disclosure.** Only when a comparison lane finished: the provenance lists it with
  the other Phase-2 reviewers and adds "Model comparison: every Phase-2 reviewer also
  ran on `…`". Inline footers name the model whose lane actually raised the finding.
- **Reading it.** Reviewer-lane findings are stored with the role in the stage:
  `lane:<role>` (primary), `compare:<role>` (comparison), `fresh:<role>` (fresh final
  pass); the fresh final verifier writes `verified-fresh`, the first one `verified`.
  `reviewsys compare [--since ISO] [--json]` compares per role and first round only: a
  role counts when both its lanes finished and the comparison lane was not dropped.
  Every finding the first final verifier kept is credited to the model(s) whose paired
  lanes raised it (same `finding_hash`, or same file and category with overlapping
  lines when the verifier retitled); one only an unpaired role raised is left out. Per
  model: raised, kept, kept blockers, kept findings *only* that model raised, output
  tokens. Runs count when finished, never degraded, only the two models in the first
  Phase 2, and at least one paired role (a run the Phase-1 gate stopped has no Phase
  2). Caveats: the verifier is the primary model itself, so a preference for its own
  model's wording cannot be ruled out; comparison lanes dropped for time or slots skew
  towards large PRs; and with 2 compare slots admitted only on idle production
  capacity, runs with many specialists mostly pair `general` and one or two of them,
  so the numbers lean towards the general reviewer. The report says how many roles
  were left out.

## Replay evaluation: past heads under a new policy

For policy evals (v12 DESIGN.md §5). On the box, `deploy/eval-run.sh` runs the whole eval
beside the production daemon (below); never against the box's database itself.

- `reviewsys replay RUN_ID... --out DIR --skills DIR [--force-phase2]
  [--pin-phase1-model M] [--source-db PATH] [--source-runs DIR] [--gh-token-env NAME]`
  re-reviews a past run's exact head as of that run's start (the cutoff). It uses a
  scratch database seeded from the runs that finished before the cutoff, the worker's
  dry run, and a pinned read-only gh (`ghshim.py`). Lanes get a `gh` shim that asks the
  replay's broker. They may not run the installed gh, a curl shim refuses GitHub, and
  WebFetch/WebSearch are off. The view serves the diff from git, CI from the source run's
  evidence, and nothing created after the cutoff. Writes and unknown commands are
  refused. Give it a read-only token in `REVIEWSYS_REPLAY_GH_TOKEN`; it stays with the
  broker (lanes get every token variable blank and an empty `GH_CONFIG_DIR`).
  `--force-phase2` records the gate's decision, then runs Phase 2 anyway. A replay
  exits 75 without running in degraded mode (forced on in the source or the configured
  database). `report.json` per run, with `slot_wait_s` (time it only waited for lane
  slots) and `active_s` beside `wall_clock_s`.
  - Git is pinned too (`replaygit.py`): the worktree comes from a per-replay bare clone
    that borrows the production mirror's objects read-only (alternates) and has only the
    base branch at the base the source run saw and the PR head, so no ref, tag or `--all`
    shows a later commit. What the mirror lacks is fetched into the clone; a production
    mirror is never written, and a repository without one is mirrored under
    `--eval-mirrors`. The clone and the worktree are removed when the replay ends.
  - A v12 arm gets the issue ledger as of the cutoff (the source's events, then
    `ledger backfill` over the seeded history). Production reconciles a PR once: a
    reconcile the source recorded before the cutoff is copied as it stood then
    (`seeded.reconcile.source: recorded`); otherwise the replay runs it at the cutoff
    (closed from the source database, threads from the pinned view; `replayed`), and the
    thread-lane work only that reconcile adds is reported apart (`reconcile_work`,
    `gpt_excl_reconcile`). A v11 arm gets none. Thread resolution cannot be rewound: such
    heads are flagged (`thread_resolution_as_of_now`) and S5/S8 are also scored without
    them. The events an earlier run's strength is read from (dropped verifier shards,
    conflicts, skipped or failed confirmation passes) are seeded with it.
  - The report carries the v12 signals (`v12`: conflicts, failed thread-lane shards,
    late non-blocking findings, settled re-folds, the share of candidates matched to an
    open issue), the inline comments the run would open and the bot threads open at its
    start (duplicate threads; the S5 gate is zero). A run whose thread-lane shard failed is
    `degraded_for_scoring` and not scored. Under v12 no `gate-would-publish.json` is
    recorded (`gate.would_publish_note` says why).
  - Lanes take slots in the configured work dir's pools but wait in `<pool>.replay/`,
    which production never reads (v0.24 through v0.28 included), so a waiting replay changes nothing for
    production (its comparison-lane admission and status export read its own line,
    `<pool>.queue`). A replay lane takes a slot only while `<pool>.queue` holds no production
    ticket (an eval venv built before `.queue` reads the old `<pool>.line`: rebuild it), never the
    side-lane slot, and at most floor((n - 1) * `[scheduling] replay_pool_share`) (0.5)
    of a pool, or `replay_pool_slots.<pool>`; a pool of 1 or 2 slots is closed to replays
    by default (on the box: gpt 5 of 12, gemini and glm 2 of 6, muse 9 of 20, compare 0);
    `--replay-pool-slots POOL=N` caps a pool for one eval (eval-run.sh: `gpt=2`). The gpt
    pool is sized from the configured database's account reading, read again once a slot is
    locked and before every correction turn that keeps it: a slot the share no longer covers
    (the box parked an OpenAI account) is let go and the lane waits for one it does. No
    comparison lanes.
- `reviewsys replay-set SETFILE --policy NAME=SKILLS_DIR ... --out DIR --concurrency N`
  runs every (head, policy, sample) as its own replay into `OUT/<policy>/run-<id>[-r<k>]/`.
  It is resumable, alternates which arm goes first, and stops on an exit 75. SETFILE is
  eval/set.json (`heads`, `repeats`). Before each launch (`replayset.Gate`) it reads the
  configured database read-only: degraded mode, or fewer than `--min-usable-accounts` (2)
  usable OpenAI accounts (or a stale reading), stops launching (exit 75); a live queue at
  half of `backlog_skip_phase1_above` holds launches up to `--busy-wait-minutes` (60).
  Free disk under OUT, less `--disk-per-job-gb` (6) per running replay, must stay above
  `--min-free-gb` (35); short, it holds launches, then stops with exit 74 after
  `--disk-wait-minutes` (30). `--limit N` takes N heads round-robin over the sets.
- `reviewsys replay-score SETFILE LABELS --out DIR` writes `score.json`: paired per-set
  recall, known-FP blockers, re-raises, new blockers, gpt use, wall clock and active time,
  contract failures, and a noise floor from repeat samples. It also writes
  `to_judge.jsonl`: new blockers and findings near a label they did not match, blinded,
  with content ids, the claim only: what one arm writes around a finding (revival and
  regression sentences, links to earlier threads, the `(regression)` suffix, the
  unconfirmed-blocker note) is stripped. The gpt cost ratios come with and without the
  reconcile-only work (the 1.15x gate reads `*_excl_reconcile`). LABELS is
  eval/labels.jsonl.
- `reviewsys replay-judge OUT --set SETFILE --labels LABELS` asks one blinded lane per
  `to_judge.jsonl` item (gpt-6.1-sol at xhigh, read-only worktree at the replayed head,
  no GitHub, no token, work dir outside OUT): is it real, and does it match the label.
  Launches go through the same gate as replay-set. Verdicts go to `judged.jsonl`
  (resumable); the closing score counts confirmed label matches toward recall and gives
  new-blocker and blocker precision per arm and set, plus `spot_check.jsonl` (20 judged
  items for the owner).
- `deploy/eval-run.sh --v12 SKILLS_COMMIT` on the box: an eval root at
  `~/.reviewsys-eval` with its own venv of this checkout, a `.backup` snapshot of the
  production database (after a disk check), the two skills arms (v11 = `169fcb8`), then
  replay-set (concurrency 3), replay-score, a second preflight, replay-judge. It refuses
  degraded mode and short accounts, and refuses to start without a read-only token in
  `REVIEWSYS_REPLAY_GH_TOKEN` (not `gh auth token`, no write scopes, no push on a set
  repository) unless `--allow-bot-token`. It logs under the root, resumes when re-run,
  and exits non-zero when replays or verdicts are missing. `--limit N` is a small real
  run; `--dry` runs every step on a fixture with fake lanes and a fake gh (and refuses the
  real eval root). See `deploy/eval-run.sh --help`.
- Stopping an eval: `deploy/eval-run.sh --stop` sends TERM to the eval's own process group
  (its pgid is in `~/.reviewsys-eval/eval.pgid`; the production daemon is never in it),
  KILL after `--stop-grace` (60 s), then removes the worktrees and clones the replays and
  the judge left. Lane slots free themselves (flocks die with their processes). Re-running
  the eval command resumes: interrupted replays have no report and run again.

## Live shadow: policy v12 beside production

DESIGN.md §4 step 4. `reviewsys shadow run` (shadow.py) replays every finished live review under
policy v12 as it lands, beside production, and compares the two head by head. It never posts,
comments or labels anything, and it never writes the production database (it opens it
read-only) or the production mirrors.

- **What it shadows.** A production run qualifies when it is `done`, a live review (not an
  audit), not degraded, not a conversation or a carried head, and its final review was
  published (a `reviews` row with phase `final`, not imported). Its head must still be the PR's
  newest. It takes the newest first and leaves out runs older than `max_age_hours` (24). A
  `sample_rate` (1.0) keeps a share, chosen by a hash of the run id so the choice is
  deterministic. Each run gets one row and is never shadowed twice. It starts from the first
  start (the watermark) and backfills only with `--since` (older than `max_age_hours` also
  needs `--max-age-hours 0`).
  - An audit is told by the path its run took (`runs.path`), so a live review whose head an
    audit later took over still counts.
  - A carried head is left out by its run's `carry` step, so a review someone asks for of a
    carried commit is shadowed.
- **How.** Each head is one `reviewsys replay RUN --skills <v12> --policy-name v12` in its own
  process group, into `~/.reviewsys-shadow/replays/run-<id>/`. That is the replay harness above:
  - a scratch database as of the run's start;
  - the worker's dry run;
  - the pinned read-only gh broker. It uses `REVIEWSYS_REPLAY_GH_TOKEN` when set: `shadow.sh`
    reads it from `~/.reviewsys-shadow/gh-token`, mode 600. Otherwise it uses the box's own gh
    credentials and the bot's REST budget, with writes refused by code. Lanes get no token
    either way;
  - git pinned to the cutoff.

  No `--force-phase2`: the gate decides as it would live. Replay lanes wait in
  `<pool>.replay/` and take a slot only when no production lane waits, so the shadow never slows
  production. At most `concurrency` (2) replays run at once. A replay running past
  `--replay-timeout-hours` (8) is killed.
- **Gates before every launch**, in order:
  - `max_heads_per_day` (40) launches per UTC day. Every attempt counts, including one a stop
    terminated;
  - degraded mode skips the head (recorded `skipped`, `degraded`);
  - fewer than 2 usable OpenAI accounts, a production backlog (half of
    `backlog_skip_phase1_above`) or a short disk (35 GB floor, 6 GB per running replay) holds
    it (`waiting`);
  - then the quota guard: `guard_cmd` (`--guard-cmd`, or `[shadow] guard_cmd` in config.toml) is
    a shell command, and exit 0 allows the launch. Anything else holds launches for this tick
    (`waiting`, `quota guard`), and the guard's one-line JSON stdout goes to the shadow
    database's `events` table and `logs/shadow.log`. Only a changed answer is logged.

  On the box the guard is `/opt/homebrew/bin/python3 ~/.reviewsys-exp/bin/quota_guard.py`. A
  missing guard script blocks every launch (`deploy/shadow.sh status` says so). A failed guard
  never kills running replays, unless `--stop-on-guard` is set: then two failed checks in a row
  terminate them and their heads go back to the queue.
- **Head states** (`shadows.status`): `queued` → `waiting` (a gate holds it) → `running` →
  `done` | `failed` | `skipped`. Skip reasons are `not sampled`, `superseded`, `aged out` and
  `degraded`. Failure reasons are `run failed` (the v12 run itself failed), `invalid: quota`,
  `invalid: live github`, `no report`, `timed out`, `interrupted`, `launch error` and
  `compare error`.
  - A replay a runner stop interrupts goes back to the queue; one that had already finished is
    booked, not run again.
  - A replay left by a killed runner is handled on the next start:
    - one that finished meanwhile is booked from its report;
    - one whose command line still shows it is that replay is terminated and re-queued once,
      then failed;
    - one that is alive but cannot be verified (`ps` failing) is failed and never signalled,
      so it never runs twice.
  - Worktrees and pinned clones are removed in every case.
  - Process groups are signalled only while they lead their own group and still have members.
- **Comparison** (when a replay finishes):
  - Production side: the run's `posted` findings of phase `final` (what its published review
    stood on, the same set as a replay's `published`), its final `reviews.event`, its lanes and
    its start-to-finish time. Its active time leaves out the slot wait recorded in
    `deadline_at`.
  - Shadow side: `report.json`'s `published`, its would-be event, `gpt_excl_reconcile` (the
    one-shot reconcile production made once, earlier, is left out), `wall_clock_s` and
    `active_s`.
  - Findings are paired one to one by the eval's matcher: the same file within ±10 lines and
    title overlap, or the same hash.
- **Outcomes** (`shadow score`, hourly in the runner, heads from the last 30 days): what the PR
  did since.
  - `caught_earlier`: a shadow-only finding production raised on a later run.
  - `prod_false_alarm`: a production finding later withdrawn or accepted as deferred. The source
    is a `conceded` row as `_latest_settlement` reads it, a delivered thread answer, or the
    ledger's `withdrawn`/`deferred` status.
  - `prod_confirmed`: a production blocker later FIXED.
  - `pr_closed`: its status is `merged` only when an audit row recorded the merge (a PR merged
    over findings). `prs.state` cannot tell a clean merge from a close.

  Each outcome row carries `in_shadow` (did v12 raise it too). An outcome that stops holding
  (a re-raised finding) is removed.
- **Where things are** (the box): `~/.reviewsys-shadow/`:
  - `shadow.db`;
  - `replays/run-<id>/report.json` (lane artifacts are dropped after `--keep-artifacts-days`, 14;
    the report stays);
  - `logs/replay-run-<id>.log`, `logs/shadow.log`, `logs/shadow.stderr.log`;
  - `shadow.pid` and `shadow.lock` (a flock: a killed runner never blocks the next);
  - `enabled`.
- **Running it.**
  - `deploy/deploy.sh <ref> --with-v12-shadow` installs it (or `deploy/shadow.sh install` on
    the box). This is not `--shadow`, which puts the production daemon in no-spawn mode;
    `--with-shadow` is refused.
    It needs the v12 skills checkout at `~/Projects/skills-v12` (or `REVIEWSYS_SHADOW_SKILLS`).
  - It has its own LaunchAgent, `ai.thepastaclaw.reviewsys-shadow` (Nice 10, ProcessType
    Background). Because launchd does not supervise `claw`, a `lockf` cron line runs
    `deploy/shadow.sh start` every minute; that path uses `nice -n 10` without background QoS.
  - `deploy/shadow.sh stop` disables and stops it: replays are terminated and their heads
    re-queued. `pause` and `restart` keep it enabled; `status` shows the state.
  - A runner counts as up only while it holds `shadow.lock`, so a stale pidfile is never
    trusted.
  - A deploy pauses an enabled shadow before it upgrades the shared venv and starts it again
    on the new code. A deploy restart re-runs in-flight replays from the start.
  - The daemon never depends on it: stopped or absent, production is unchanged.
  - `reviewsys doctor` prints one informational line about it.
- **Reading results.**
  - `reviewsys shadow report [--json] [--since ISO]`: verdict agreement and the confusion
    matrix; matched, production-only and shadow-only findings; blockers and suggestions per
    head on each side; shadow-caught-earlier; production false alarms (and how many v12 also
    raised); confirmed blockers; gpt token, gpt lane and token ratios; wall-clock and
    active-time ratios; skip, fail and wait reasons.
  - `reviewsys shadow status` lists the latest heads.
  - Or query it directly:

  ```sql
  -- heads where the verdicts differ
  SELECT repo, number, substr(sha,1,8), prod_verdict, shadow_verdict FROM shadows
   WHERE status='done' AND COALESCE(prod_verdict,'') <> COALESCE(shadow_verdict,'');
  -- what v12 found that production did not (titles: private)
  SELECT s.repo, s.number, f.severity, f.file, f.line_start, f.title FROM findings f
    JOIN shadows s ON s.id=f.shadow_id WHERE f.side='shadow' AND f.match='only';
  -- caught earlier, with the production run that raised it later
  SELECT s.repo, s.number, o.hash, o.later_run FROM outcomes o JOIN shadows s ON s.id=o.shadow_id
   WHERE o.kind='caught_earlier';
  -- quota-guard history
  SELECT ts, kind, detail FROM events WHERE kind LIKE 'guard.%' ORDER BY id DESC LIMIT 20;
  ```
- **Public vs private.**
  - Private: `shadow.db` and the replay directories stay on the box. They hold finding titles
    (`findings`), failure text (`shadows.detail`) and the guard's output.
  - Public: the status export gets a `shadow` block (exporter `build_shadow`, only when
    `~/.reviewsys-shadow/shadow.db` exists, or the root `REVIEWSYS_SHADOW_ROOT` names; a
    `[shadow] root` in config.toml is not seen by the export or doctor), shown as the dashboard's
    "Shadow: v12 vs production" panel. It holds:
    - the summary numbers;
    - the confusion matrix;
    - the last 30 heads: repo#number, sha, PR title and links, both verdicts, blocker and
      suggestion counts on each side, matched / production-only / shadow-only counts, status;
    - reasons from a fixed vocabulary (anything else shows as `other`).

    Never a finding's title or body, and never failure text.
- **Caveats.**
  - A shadow replays a head as of the production run's start. It sees the same history
    production saw, and thread resolution is as of now (the replay caveats above).
  - The shadow's wall clock includes waiting behind production lanes, at the lowest rank and
    under background priority. Compare cost and `active_s`; the wall ratio overstates v12's
    latency.
  - "Caught earlier" counts production raising the finding later, which is a lower bound:
    a defect nobody raised again is not counted.
  - Heads whose replay had a thread-lane shard fail (`degraded_for_scoring`) are compared and
    stored, but left out of the summary numbers, as replay-score does.
  - An accepted deferral counts as a production "false alarm" signal; `outcomes.status` tells
    WITHDRAWN from INTENTIONALLY_DEFERRED.

## Converging review rounds (policy v11)

The team metric is review rounds per PR (mean at most 4, never above 5). Every push
re-reviews the whole PR, and the verifier is noisy (re-run on the same input it keeps 64 % of
its blockers), so code nobody touched kept drawing new findings round after round. Four rules
(`worker._verify2`, `late.py`) move findings into the first round and keep later rounds to
what changed. They apply to policy v11 live reviews; an audit and a partial policy v12
pipeline keep the earlier behaviour.

- **Approve when nothing blocks.** A full-strength final review with no blocker is an
  APPROVE whatever suggestions and nitpicks come with it (`_approve_when_clear`, event
  `verdict.approve_nonblocking` when the verifier had said COMMENT). The body says they are
  optional and can be fixed forward. `verdict_event` still stops a Phase-1-only or degraded
  review at COMMENT, a degraded same-sha re-review still never retracts a standing APPROVED,
  and own-PR transport and the CI watch are unchanged. A suggestion whose deferral is held
  for a tracking issue still stands and gets its reply, but no longer holds the approval
  back. A conversation follows the same rule:
  once no blocker stands and something above a nitpick was lifted, it approves (saying how
  many non-blocking findings still stand).
- **Batch in round 1.** The first full (final) review of a PR runs every Phase-2 reviewer a
  second, independent time (`fresh_phase2`, keyed `fresh:<role>`), and the one final
  verifier weighs both sets: no extra verifier lane. Same enablement as Phase 2 (the tier
  has one and it is enabled); not on a comparison run (its second model already doubles
  every Phase-2 reviewer), a single-stage tier or a fast tier (`trivial`, `low`). Best
  effort: if its lanes fail, the review goes on with the first pass alone
  (`fresh_first.failed`). Disclosed as "Second Phase-2 pass".
- **Later rounds are incremental.** On a round after a full-strength final review of
  another head, every reviewer lane and the verifier are told to review what changed since
  that head (`git diff <since>..<head>`, or `git range-diff` after a rebase) and to check
  the prior findings against it, not to review the pull request again from the start
  (`prompts.incremental_block`, `worker._since`). A new finding is for code that changed, or
  for unchanged code the change breaks, with the change named; the one exception is a defect
  that loses funds, breaks consensus or exposes key material. Re-reading everything every
  round kept finding something: over 260 client PRs, 60% of the blockers raised after round
  one were on lines the previous push had not touched, and the rate of new blockers did not
  fall from round 2 to round 15. A re-review of the same head, which someone asked for,
  still reads everything.
- **A rebase is detected.** When the last fully reviewed head is not an ancestor of this one
  (`late.rewrite_since`), the lanes, the verifier, the confirmation lane and the step-back
  lane are given the pull request's own commits before and after, `git range-diff
  <old_base>..<since> <new_base>..<head>` (each base the merge base of that head with the
  base branch), and `git diff <new_base>..<head>` for the PR as it stands, and are told that
  `git diff <since>..<head>` would mostly show the base branch's changes, which are not under
  review except where they change the behaviour of code the PR adds or relies on, and that a
  commit the range-diff shows as unchanged was already reviewed. On
  dashpay/dash#8158 one rebase made that diff 374 files for an 11-commit PR. Without merge
  bases they get today's commands and a warning. Code status needs nothing new: hunks are
  read on the head side, so a base-branch edit marks a PR line changed only within the
  ±3-line margin.
- **Code status per finding.** On a later round every final finding gets a mechanical
  status by its own lines, from git in the run's worktree (`late.CodeHistory`: one `git
  diff --name-status -M -z` per base, then `ledger.lines_changed` on the finding's lines
  when its file changed): `A` the lines changed since the previous final-reviewed head, `B`
  unchanged since then but changed since the PR's first reviewed head, `C` unchanged since
  the first review, `U` no anchor, a file the head lacks, or git cannot tell (treated as
  `A`). By file, a file the author edits in every round was always `A`, and half the late
  blockers on untouched lines skipped the rules below. A rename without edits is unchanged. The previous final-reviewed head is
  the newest full-strength final review on our record (Phase 2 `ok`, not degraded; not a
  conversation's or a CI update's row; on a same-sha re-review, the head itself): a review on
  stand-ins, a Phase-1-only one or one we have no record of is no basis, and the next
  full-strength review counts as the first. Stored in `findings.code_status` (schema v11)
  and the finding's `extra`.
- **New findings on unchanged code (B/C).** Only findings new to the PR (no prior hash, not
  posted before, not matching an earlier finding the way publish dedupe matches) leave the
  normal path; a carried STILL_VALID blocker stays blocking. Nitpicks are dropped.
  Suggestions open no inline thread: they are listed once in a collapsed "Follow-up
  candidates (optional)" section (in the review, or in a same-sha verdict update) and never
  restated (what a posted review listed is kept as `followup` rows, matched by hash, dedupe
  key or place: the same file and an overlapping or adjoining range, its lines unchanged
  since the listing and re-located by `ledger.map_lines` (`late.listed_spots`), so a
  reworded title or lines shifted by unrelated inserts is still a repeat, whatever its
  severity). Blockers go to **one independent confirmation lane** per run (step `confirm`, role
  `confirm`): the final verifier's model and effort in a fresh session, shown the claims
  (`late.candidate_briefs`: location, title, body, suggested fix), the code and the PR diff,
  never the verifier's reasoning, sources or confidence (`prompts.confirmation_prompt`,
  self-contained). It judges by the project's own review rules (the repo's review skill) and
  is shown what the PR already settled (`prompts.settled_matters`), so on a backport it
  neither confirms what the maintainers deferred nor demotes an omitted upstream hunk the
  project blocks on. It answers `blocking` (with a concrete reachable `failure`, or the
  project rule that is broken), `non_blocking` or `invalid` per finding. Confirmed blockers stay blocking, their body
  saying an independent pass confirmed them; unconfirmed ones become follow-up candidates;
  invalid ones are dropped. Its answer never goes to the context-free repair lane, and a lane
  that fails for good keeps every blocker as raised (`late.confirm_failed`). A verdict is
  remembered: a blocker an earlier round judged `non_blocking` or `invalid` is not sent
  again, matched by hash while its file is unchanged since that round, or (a `non_blocking`
  verdict only) by place whatever its wording: a candidate on unchanged lines within the
  range of that finding, re-located and unchanged since (`late.within`, at most 3 lines
  wider); nobody may have replied on either thread since, and a re-review of the last fully
  reviewed head asks again. On an incremental round the lane is told the round, each
  finding's code status in words and how many full reviews read its lines, and the rule
  that a finding on already reviewed lines blocks only if it names the change since that
  breaks them (in the PR, or in the base branch it was rebased onto), or loses funds, breaks
  consensus or exposes key material, or is a backport's missing hunk (and meets the
  reachability or project-rule test); otherwise it is `non_blocking`, "already reviewed,
  nothing in the change affects it". The reviewers and verifier get the same exceptions.
- **The backport tracker's view goes to the reviewers.** For a repo with `[context]
  backport_tracker` (dashpay/dash: backportsys's public map, thepastaclaw/backport-status
  `data/map.json`, cached per URL for an hour; a failed fetch serves the stale copy and backs
  off an hour), the context step looks up each upstream PR the pull request names in its
  title, description and commit subjects (`bitcoin#N`, `bitcoin/bitcoin#N`, a pull-request
  link, and the bare `#N` that follow a bitcoin reference on a line, as in "backport:
  bitcoin#29251, #29254"; at most 12): its status (`dnm: true` for one the Dash tracking sheet
  marks DNM, Did Not Merge; `skipped` alone is only not planned) and its prerequisites, with
  the plan's note on what Dash has of each ("Dash has only 97a965d98f via dashpay/dash#6240").
  It reaches every reviewer and verifier, and the v12 thread lane, as `backport_tracker`
  evidence (`tracker.py`, `prompts.BACKPORT_TRACKER_NOTE`), with the rule: never ask for a DNM
  upstream PR; the commits a prerequisite's note says Dash lacks are not owed by this pull
  request; a hunk whose target code is absent from Dash because an upstream PR (or part of
  one) Dash did not take introduced it is correctly left out, not a missing hunk, never
  blocking, while a hunk whose target code Dash has is still owed; check which upstream commit
  added a line before calling it the change's. On
  dashpay/dash#8260 (bitcoin#26008, 2026-11-29) a review blocked on "restore the
  `id != spkm.GetID()` hunk or complete the required bitcoin#27920 prerequisite"; the check
  came from #27920, which Dash took only in part on purpose (knst). Replays reuse the evidence
  the production run saw.
- **A backport's missing upstream follow-ups are enumerated once.** In a repository with
  `upstream_repos`, a new finding asking for one (`upstream_followup: true` on the finding,
  or a title starting `Missing follow-up:`, as the backport rules require) that names a
  change in one of those repositories (`bitcoin#N`, `bitcoin/bitcoin#N` or a link), on lines
  unchanged since the previous full review that the PR wrote (not base-branch lines), while
  none of the PR's commits was added or changed since that review (`late.Commits`: no new
  commit in `since..head` but merges of the base; after a rebase, no `>` or `!` row in the
  range-diff), is listed once as a follow-up candidate, unasked, saying it can be backported
  in its turn. Anything else, and every one in a first full review, blocks as before. Disclosed in the
  provenance ("New since the last final review").
- **Every new blocker of a later round is confirmed**, on changed code as well, and so is
  one an earlier round posted below blocking (carried or restated): it blocks only with
  actual reachability (`prompts.ACTUAL_REACHABILITY`: the entry point a real user,
  peer or API caller takes, the inputs or state and how they arise, the path in the code,
  and what is lost). One the confirmation does not find that for is posted as a suggestion
  on its own thread when its code changed, and listed as a follow-up candidate when it did
  not; one an earlier round posted goes back to the severity it was posted with. A blocker
  under one of the project's own rules (layer ownership, a backport's missing hunk) is
  judged by that rule. A later round is not stopped at the Phase-1 gate, whose preliminary
  review would post blockers nothing confirmed. A stand-in model's confirmation (degraded
  mode) never demotes a blocker (`late.confirm_skipped`), and its verdicts are never
  remembered.
- **A finding judged fixed stays fixed on unchanged code.** A full-strength final review's
  FIXED or OUTDATED reconciliation is kept as a `judged-fixed` row (body: the status and the
  head it was judged at; written when either changes), unless a judgement lift (WITHDRAWN,
  DEFERRED, DISPUTED) already settled the finding. Only a finished run's final review that
  carries or posts the finding again supersedes it (a superseded, failed or cancelled run,
  and a Phase-1 pass, re-keep nothing; the same holds for judgement lifts). Later prior lists
  show it (`judged_fixed: {status, at}`, with a 400-character excerpt of its body), and the
  reviewers and verifier are told it counts again only once confirmed. When a later round raises it again (carried
  STILL_VALID, under its hash, or a restatement that folds onto it) on lines unchanged since
  that head (`CodeHistory.moved`; git cannot tell = changed), a blocker is a new blocker for
  the gate: the confirmation lane is told it was judged fixed with its lines unchanged, and is
  shown the human replies on its thread since (the last three, shortened). So is one held at
  the suggestion it was posted as (`late.hold_severity`): unconfirmed, it stays that carried
  suggestion.
  Confirmed, it stands, and its thread says "Judged fixed at `<sha>`; raised again and
  confirmed by an independent pass: <failure>" (in the thread answer, or the reuse note on a
  resolved thread). Not confirmed (or judged invalid), it is not carried and does not count,
  its thread answer says it stays settled, its judgement is recorded again with the original
  head, and a blocker is listed once as a follow-up candidate. One below blocking stays
  settled without a lane (`late-settled`). A failed or degraded confirmation keeps it as
  raised, as for any new blocker. On lines changed since, it takes the normal path. A reply
  on its thread is still answered, but neither makes it a dispute first in a final review
  (`_settle_discussions`; a preliminary review, with no gate after it, settles disputes as
  before) nor, in a conversation on the same commit, re-opens it: the lane sees
  `already_settled_as`, the thread keeps its resolved line, and an answer that says it still
  applies ends saying it stays resolved for now and the next full review re-checks it, whose
  confirmation lane is then asked afresh.
- **The fresh final gate**, a second unanchored review of the whole PR, no longer runs on a
  later round of a new head: the first full review already reads everything twice. It runs
  on a re-review of a head already reviewed in full with blockers, when none stands now.

Record: the run's final verifier rows (`verified` / `verified-fresh`) are rewritten to what
stands, with code statuses; gated findings keep their original severity under `late-nit`,
`late-followup`, `late-repeat`, `late-unconfirmed`, `late-invalid` and `late-settled`; the verify step's
detail gets `raw_findings` / `raw_blockers`; `late.gated` (event) and `late.json` (run dir)
summarize the round.

Cost: round 1 (normal and critical tiers) adds one reviewer lane per Phase-2 role (no
verifier lane); a later round adds at most one confirmation lane (only when it has new
blockers not decided before) and no second pass.

## Stepping back from a PR that keeps drawing new blockers

On some PRs every round finds one or two new blockers: the author patches them, the patch
draws the next ones, and the PR never converges. On 09-08..11-10 a tenth of the PRs produced a
third of all blockers that way, and on the worst of them most later blockers traced back to a
few causes that could be named by round 5 (a guarantee the layer below cannot give, state with
no single owner, a contract nobody wrote down). A maintainer at that point says what the
findings share and, when that does not help, asks for one decision before another round.
`stepback.py` does the same under policy v11, in two steps, because neither a rule nor a
model can tell at that point which PRs will converge on their own: of the PRs the rule below
fires on, about a fifth draw at most one more blocker, and the lane (on the production
model) named a cause on three of three such PRs it was tried on.

- **When.** A full review of a new commit asks the step-back lane when the round has at
  least one new blocker and either an earlier review of the PR already named causes, or this
  is round `min_round` (4) or later, the round before it also drew a new blocker, the two
  drew `min_recent` (3) between them, and the PR has drawn `min_blockers` (6) blocking
  findings in all (`[stepback]` in `config.toml`).
  Rounds are counted as in "Review rounds per PR"; a finding counts for the round that first
  posted it.
- **The lane.** One lane (step `stepback`; the final verifier's model and effort, a fresh
  session) gets every finding the PR has drawn, this round's new ones included, the count of
  new blockers per round, the PR description and the code, and groups the findings by
  underlying cause. Each earlier finding comes with where it stands (`open` while this
  review carries it, `closed`, `deferred`, `disputed`); one the review withdrew as wrong is
  left out and counts for no round (`stepback.without`), and a theme needs a `new` or `open`
  finding. Its answer is a `diagnosis` (`foundational_gap`, `patch_cascade`,
  `unstated_contract`, `scope_too_large` or `converging`), up to four themes (each a cause
  behind at least two findings, with the tracking issue when there is one) and one decision
  (`land_prerequisite_first`, `narrow_contract`, `redesign_component`, `split_pr`).
  `converging` changes nothing.
- **Step 1, the note.** The first time causes are named, the review body carries "A pattern
  across this PR's review rounds": the causes, which of this round's findings fall under
  each, the suggested decision, and, with `hold = true`, a notice of step 2. The prompt for
  AI agents says to fix the cause, not only the reported case. Nothing else changes: the
  next push is reviewed as always, and a PR that converges never sees more than this note.
- **Step 2, the step-back and the pause (`hold = true`, off by default).** Without it, a later
  round that names causes again carries the note again and nothing pauses: authors cleared
  the pause by asking for a review right away, and the next round paused again. With it, when
  a later round draws new blockers again, the lane is shown what the earlier review said and
  whether its decision was made (`decision_made`). If it was not, and the causes named now
  cover at least half of the round's new blockers, the review leads with "Step back: this
  PR keeps drawing new blockers" and asks for the decision, the agent prompt says to settle
  it before patching, and automatic re-review is paused: a later push is not reviewed on its
  own.
  Its run ends after the checkout (step `carry`, event `head.held`), the commit keeps the
  step-back's REQUEST_CHANGES (label and check run through `carried_from`, as for an
  unchanged diff) and the gate comment says so.
- **Ending the pause.** Asking ends it (`stepback.released`): `@thepastaclaw review` or a
  review request on the paused commit itself resumes automatic re-review with the next push
  (that commit is reviewed already, so no run starts), and on a held commit it gets that
  commit reviewed. A review someone asked for ends the pause whatever it finds, unless it
  steps back and pauses again itself, which a round that draws new blockers from the same
  causes does. A reply under a finding that no run has read also gets the next push
  reviewed; such a review, which nobody asked for, ends the pause only when it is a final
  review whose lane answered and did not pause again. The pause also ends when the
  step-back review no longer requests changes (a conversation lifted its blockers, a CI
  update). A maintainer who dismisses the paused review overrules it: the next review of a
  later commit sees the dismissal, the pause ends, and later reviews of that PR name causes
  but never pause (`overruled` in the record). A PR
  the bot authored is never paused: mentions on its own PRs go to its agent, not to the
  queue.
- **What it never does.** Findings are posted inline as always and the verdict is not
  touched: the lane never re-rates a finding. It does not run in degraded mode, on a
  commit that already has a review (a same-sha re-review, a final review after the Phase-1
  gate stopped a first run), an audit or a policy v12 pipeline, and only on the primary model: a
  quota failure there fails the lane and never moves the run onto stand-in models. A failed
  lane leaves the review as it was (`stepback.failed`).
- **State.** One kv record per PR (`stepback:<repo>#<n>`): where causes were last named,
  what was suggested, whether it pauses, and the commits held on it. `reviewsys replay` does
  not seed it, so a replayed round is judged by the round and blocker counts alone.

Watch it with `sqlite3 ~/.reviewsys/review.db "select ts, kind, repo, number, detail from
events where kind like 'stepback.%' or kind='head.held' order by id desc limit 40"`; each
run's `stepback.json` has the full answer. `enabled = false` under `[stepback]` turns it off;
`hold = false` (the default) keeps the notes without ever pausing.

## Final approval after an iterative review

A re-review of a head that was already reviewed in full checks the prior findings,
discussion, and replies first and stops if any blocker remains. When that pass is clear and
the previous final review had blockers (above), the worker starts a fresh Phase-2 review of
the complete current merge-base range. Those reviewer
lanes receive the full diff and evidence without the old finding checklist, which reduces
anchoring on the previous conclusion. They are told the PR was reviewed before and shown
only what was settled without a code change (withdrawn, deferred by a maintainer, disputed:
`prompts.withheld_block`), so they do not raise it again; told "this is the first review
round", they reported the same two settled findings as new blockers in every round they
ran (dashpay/dash#8158). A carried finding on code unchanged since the previous final
review is not raised to blocking by any pass (`late.hold_severity`). The fresh verifier receives all PR context—including
prior findings, discussion, CodeRabbit evidence, and both sets of reviewer outputs—as
historical evidence to reconcile before deciding the verdict.

Approval is tied to the exact reviewed head. The worker checks the live PR head immediately
before publishing, so a push or base update during review invalidates the run and queues the
new head instead of approving an obsolete commit. The published provenance identifies when
the fresh final gate ran.

### The bot's own stale "changes requested"

GitHub shows a reviewer's latest approval, change request or dismissal; a COMMENT never
replaces it. A final verdict that leaves no blocker standing but posts as a COMMENT (disputed
blockers withhold the approval, Phase 1 only, a same-sha summary, a conversation's verdict
follow-up that cannot approve) therefore left the bot's earlier CHANGES_REQUESTED showing,
and maintainers read the PR as still blocked (dashpay/dash#8198, 2026-11-27). After posting
such a review, the worker finds the bot's newest change request GitHub still counts (after
its last approval or dismissal, `publish.stale_change_requests`) and:

- with no disputed blocker either, dismisses it (`dismissPullRequestReview`), the message
  linking the new review (`review.stale_request_dismissed`). The dismissal is remembered
  (kv `review.self_dismissed:…`), so the step-back hold never reads it as a maintainer
  overruling the bot;
- with disputed blockers left, does not dismiss: it adds under the new review's heading
  that GitHub still shows the earlier change request, that a maintainer can dismiss it, and
  links each disputed finding's thread (`review.stale_request_noted`, once per review, on
  every such round while the change request stands).
  `[scheduling] dismiss_stale_when_disputed = true` dismisses in this case too.

A dismissal GitHub refuses (it needs write access to the repository) gets the same note,
saying the bot could not dismiss it (`review.stale_request_failed`). An approval replaces the
request by itself, a preliminary review or a degraded (stand-in) one never touches it, and
policy v12 settles a dispute as a deferral, so it cannot tell them apart and skips
(`review.stale_request_skipped`). A refused or failed settle is tried again on the next final
round, not retried.

A head that is obsolete when the worker checks it (at checkout, before publishing, before a
conversation posts) is not a failed review: a push moved the PR's head past it, or the PR
closed or merged. The run ends `cancelled` (reason `head superseded: live head … != assigned
…` or `head closed: PR is closed (merged)`, no `fail_kind`), the head `superseded` / `closed`
with a `head.superseded` / `head.closed` event, exactly as when ingest notices first. No
retry, no `head.failed` alert, no "could not complete" gate comment: the first "in progress"
status is only posted after the checkout check, and for a moved head the newer head's queue
comment takes the PR's comment over. For a closed PR nothing would, so an existing gate
comment is set to "⏹️ Not reviewed — PR is closed (merged)" (none is created). Until 2026-10 these ended as "failed · fatal" on the dashboard (7 runs in
5 days for a moved head, 4 for a merged PR, which also paged as `head.failed`). A moved
*base* still fails `fatal` and re-queues the same head.

## Replies to findings

A human reply under one of the bot's inline finding comments is the highest-value
signal the system gets, and notifications do not carry a comment URL for it, so the
`notify` task also lists each posted-on repo's inline comments updated since a per-repo
cursor (`replies.cursor:<repo>`, trailing the poll start by 2 min so late-listed comments
are still seen; dedupe is by comment id) and puts replies from non-bot users into
`inbox` as `review_reply`. The router fetches the thread root; when it is a bot finding
and the replier is a member/collaborator/contributor or in `trusted_reviewers`, what
happens depends on the PR's live head:

- **A push nothing has reviewed yet** on a watched repo (no head for it, or its
  `new_pr`/`new_push` head is still queued; typically "Fixed in <sha>" right after the
  push): no request for a sooner or harder review. The push keeps its automatic head
  (normal priority, the push debounce intact); a push ingest has not seen yet is queued
  here as ingest would. The row is done at once (`review_reply_queued`): the push's
  review reads the threads with the reply and answers it there. It is not carried past
  the reply: `worker._carry` refuses while a reply under a finding on the PR is newer than
  the last `context` step of any of its runs that finished (`done`; less a minute), so
  the push gets that review. On a repo reviewed only on request, a reply after a push
  still asks for a review, as below.
- **A reviewed commit** (or one carrying a review): it is re-opened at priority with
  trigger `review_reply` (no debounce, `head.requeued`).

A reply while the live head is mid-review (its automatic review, or a priority run; the
run's context may predate the reply) waits until the run ends, then is routed as above
(a carried push included: no run read the reply), and a transient GitHub failure
while looking up the thread root leaves the row for the next tick. Both waits are
bounded by `DEFER_MAX` (6 h), after which the row is marked
`review_reply_expired` / `ignored_unfetchable`. Replies to other people's threads or on
the bot's own PRs are not review triggers (the last go to the own-PR comment batch). A
draft is no exception: a reply, like a mention or a review request, is someone asking, and
an ask runs on a draft as a ticked box does (before, asks on drafts were dropped, so an
author's answer to a blocking finding on dashpay/dash#7638 went unread). Nothing reviews a
draft's commits on its own, so there only a trusted human's outright "@thepastaclaw review"
counts as a mention (once), only a review request still pending counts as one, and a reply
after a push waits for the review the PR gets once it is ready, unless it asks for a review
outright. As with a ticked box, a push before that review ends needs a new ask.

A finding published only in the review body has no thread to reply under, so people
answer it in a top-level PR comment. On a watched repo, a top-level comment from a trusted
human that quotes (`> ...`) the title of one of the bot's posted findings on the PR is routed
as above, before the mention rule (a bare `@thepastaclaw`, or "@thepastaclaw this review is
wrong", is read as the dispute; only an ask in so many words, "@thepastaclaw please review",
stays a mention), once per comment however
often GitHub re-notifies for it (`discussion_reply` / `discussion_reply_queued` /
`discussion_reply_expired`), except that a reviewed commit re-opens with trigger `manual`:
the conversation lane answers finding threads only, so the commit gets a full same-sha
re-review, which reads the comment in the discussion and judges the dispute. A routed
comment also keeps a push from being carried past it.

A notification names only the PR's latest comment, so a comment followed by another before
the next poll (often the bot's own) got no row of its own (dashpay/dash#8159, 2026-11-26).
The notify task therefore also lists each watched repo's top-level PR comments updated since
its cursor (`ingest_pr_comments`, kv `comments.cursor:<repo>`, trailing the poll by two
minutes; a repo's first poll starts from then) into `inbox` as `comment:<id>` rows, kind
`mention` when they mention the bot. A comment that does not mention the bot gets a row only
when it quotes something and is not a bot's; an edit of a comment written before the cursor
gets none; and only open PRs ingest knows that are not the bot's own get rows (its own PRs'
comments keep coming from notifications into the own-PR batch). A comment both sources name
is routed once. Known gap: a comment in the first minutes of a PR ingest has not seen yet
gets no poll row (a dispute needs a posted finding, so its PR is always known).

The re-review carries the thread: prior findings that were replied to go into the
prompt with their original `body` and `thread_replies`, the evidence bundle keeps the
bot's own root comment in those threads (it is stripped everywhere else), and findings
the legacy pipeline posted are reconstructed from the comment when this database has no
row for them. Reviewers reconcile each with `STILL_VALID | FIXED | OUTDATED |
INTENTIONALLY_DEFERRED | WITHDRAWN` plus a `reason` addressed to the author. At publish
the bot replies on each thread whose newest human reply is newer than the bot's last
answer there ("**Withdrawn** (re-reviewed at `sha`): …", "**Still applies** …",
"**Resolved** …"), marked `<!-- thepastaclaw-thread-answer v1 sha=… reply=… -->` so
each human reply is answered exactly once per head, and resolves withdrawn/fixed/outdated
threads only when a reviewer stated that status. The verifier's kept set overrides the
reviewer (a kept finding is "still applies" even if a lane said otherwise; a dropped one
is "withdrawn"); a defaulted withdrawal is answered but never resolves the thread.
Threads a maintainer has already resolved are left alone. Reasons are capped at 1200
chars, `@`-mentions are defused, and any CodeRabbit retrigger text is discarded. A prior
finding (above a nitpick) the review would lift as INTENTIONALLY_DEFERRED (the verifier's
own row decides; a reviewer's only where the verifier has none) needs a tracking reference
visible on the PR, as in the conversation lane below: the reconciliation row's `tracking`
(a URL or `owner/repo#N` that appears in the finding's thread, the PR description or a PR
comment), else an issue or PR the humans in the finding's own thread (resolved or not)
point to as tracking (on a line with a cue: "tracked", "follow-up", "filed", "opened",
"deferred to"; "it came in with #N" does not count, nor do commit links or the PR
itself), else a link already on record for it (kv `defer.issue:…`, or an earlier
conversation's `conceded` row). The PR description and comments count only when the row
cites the reference. Without one, where the newest human reply on the finding's thread is a
maintainer's (by association; the PR author's own word is not enough), the worker finds or
files the tracking issue itself (`_auto_tracking`, the same filing path as the conversation
lane's, below) and the deferral stands with that link: its thread is answered
"**Deferred**: This moves to a follow-up: I filed <url> to track it, so it no longer blocks
this pull request." (or "already tracked in <url>"), and its root's Deferred line names the
issue. A row the verifier keeps STILL_VALID is never filed for or lifted this way, whatever
an earlier conversation conceded: the verifier did not judge it deferrable. A thread left
"Needs a tracking issue" before the bot filed unasked is unstuck on the next round only
when the verifier reconciles it INTENTIONALLY_DEFERRED, which needs the skills repo's
verifier template wording for a reasonable untracked deferral; a reply on the thread
unsticks it through the conversation lane. A row
that claims a backport's upstream follow-up which does not qualify is never filed for. Where
no issue can be had (no maintainer reply, the repo is not allowed, the per-run cap, a failed
search or create, a dry run), the worker overrides the verifier
(`_hold_untracked_deferrals`, after every verifier lane):
the finding is carried again as it was and keeps counting (a verifier's APPROVE becomes
COMMENT: it approved with the finding lifted, so no CI watch is kept for it either), its
thread is answered
"**Still applies**: Deferring this needs a tracking issue …", the review body ends with
"⏸️ Needs a tracking issue before it can be deferred (n): <titles>", and event
`defer.needs_tracking` names the held hashes. That ask is made once (an ask posted before
asks were recorded in kv is read off the thread): where the bot cannot file here at all
(the repo is not allowed, or GitHub refused the create as it will keep refusing) and a
maintainer then
replies on the thread without a link, a blocking finding is deferred untracked
("Deferring this without a tracking issue, at the maintainers' decision …", event
`defer.accepted_untracked`), as a non-blocking one already was after one ask by anyone with
standing. Post-merge audits skip this. Deferrals
accepted under the old rule are grandfathered, so no existing PR flips to REQUEST_CHANGES:
the rule took effect at `[deferral] tracking_required_since` (ISO-8601, normalized to UTC,
whole seconds), or, unset, at the first start of a scheduling daemon or a live (not
`--dry-run`) worker with this code, recorded once in kv `deferral.tracking_required_since`
and never moved (shadow daemons, `tick --no-spawn` and dry runs only read it, so running
them from a new checkout against the production DB before deploy fixes nothing). Set the
config value explicitly for a controlled rollout. A finding deferred before that instant
keeps lifting without tracking (event `defer.grandfathered`) when any of these predates it:
a conversation's INTENTIONALLY_DEFERRED `conceded` row (by its run's start; old rows have
no link line, the oldest an empty body), an INTENTIONALLY_DEFERRED `thread.answered` event
from either path, the bot's own "**Deferred**" answer on the open thread, or the last
review published before the cutoff (not a conversation's verdict follow-up or a CI
update, neither of which has a verifier set) no longer
carrying a finding posted earlier, matched by hash or by file and title (a verifier's
deferral on a thread nobody replied to leaves no other trace). It is not grandfathered once
a review after the cutoff carried it again: it was standing, so deferring it now is a new
deferral. In a conversation, such a thread whose finding this commit's review does not
stand on is treated as settled (the lane sees `already_settled_as`): a restated deferral is
not re-vetted. Open bot
threads nobody replied to get the same note and resolution when a reviewer explicitly
withdrew that finding, so a dropped finding never lingers. If the commit already has a
review (same sha), the standing review is not re-posted; the thread answers are the
output, plus, only when the verdict moved, one short follow-up review ("Re-review after
discussion", marker `thepastaclaw-review-update v1`, no inline comments) that moves the
standing verdict (`review.verdict_updated`). The comparison is against the bot's latest
review state for that commit, follow-ups included, so a correction is posted once; a
review a maintainer dismissed is never re-asserted; a re-review that finds blockers after
a clean final review corrects that final verdict instead of stacking a preliminary
review. `reviewsys enqueue` on an already-reviewed head re-opens it the same way. Every
answer is an event `thread.answered`.

### Replies on an already-reviewed commit: the conversation lane

The paragraph above describes what happens when the reply arrives on a commit that has
*not* been reviewed yet (a push landed since): a normal review with the thread in context.
When the commit **already has a standing review** (the common case: someone answers a
finding on the reviewed head), re-running the pipeline is the wrong tool. It re-derives
the finding from scratch, never sees what it already said, and answers every reply with
the same "Still applies" paragraph; on dashpay/dash#7675 that produced five near-identical
restatements, no engagement with the maintainers' arguments, and no answer to a proposed
patch. So a `review_reply` head whose sha has a standing review runs **conversation mode**
instead (`reviewsys/converse.py`, step `converse`; no selector, triage, reviewer or
verifier lanes):

- One lane (`review_model_policy.conversation`, default: the Phase-2 model at high
  effort, agent `conversation`) gets every thread awaiting an answer with the **whole
  exchange in order, our own earlier answers included**, the finding body, the PR
  discussion, and any commits humans linked in the thread (`github.com/.../commit/<sha>`
  or `/pull/<n>/commits/<sha>`, up to 5, forks of this repository only; fetched into the
  mirror so `git show <sha>` works in the worktree; a commit that cannot be fetched is
  disclosed to the model with the reason and never fails the run).
- It answers per thread with `STILL_VALID | FIX_PENDING | WITHDRAWN |
  INTENTIONALLY_DEFERRED | DEFERRAL_NEEDS_TRACKING | NO_REPLY` and free prose. The rules
  it is given: verify claims against the code, never repeat a point already made,
  evaluate a proposed change on its merits and say whether it resolves the concern,
  concede when wrong, stay silent
  (`NO_REPLY`) when a reply is addressed to someone else or there is nothing new to add.
  Severity cannot change in a reply. There is no `FIXED`: the checkout is the reviewed
  commit, so a change that would resolve the finding (linked, sketched, or "changed it"
  but not pushed) is `FIX_PENDING`, which lifts nothing; the push is reviewed in full.
  When the author both argues the current code is correct and offers a change, the lane
  rules on the argument first (`WITHDRAWN` if they are right). A model that still answers
  `FIXED` gets `FIX_PENDING` (dashpay/dash#7778 lifted a blocker on an unpushed change).
- Posting: the prose is the comment (marker `thepastaclaw-thread-answer v1`, once per
  human reply and head, `@` defused, CodeRabbit retriggers discarded), with a quiet
  trailing note for FIX_PENDING / WITHDRAWN / INTENTIONALLY_DEFERRED (naming its tracking
  issue) / DEFERRAL_NEEDS_TRACKING instead of a bold verdict lead; WITHDRAWN threads are
  resolved (where the bot may). `NO_REPLY` posts
  nothing, is recorded as `thread.answered` with `action: no_reply`, and the decision is
  remembered per (finding, reply) in `kv` (`converse.silent:<repo>#<n>:<hash>`), so a later
  conversation on the same PR never posts a late second opinion to that message; the
  thread is re-considered only when someone speaks on it again; markers for PRs with no
  head queued inside the artifact retention window are pruned by `gc`. Replies from other
  bots (`*[bot]` logins, CodeRabbit) are part of the transcript but never count as a human
  waiting for an answer, and the router does not queue a `review_reply` head for them at
  all, so no bot-to-bot loop can start.
- Deferrals need a tracking issue (platform#5258: a MEMBER deferred a finding "to a change
  of its own", it was lifted under an APPROVE, and no issue was ever filed). The PR author
  counts as a maintainer by association, but the lane accepts a deferral only when it is
  reasonable (not something the PR introduced, made worse, or is by nature responsible
  for) **and tracked**. Its rules: a relevant issue or PR linked in the thread, the PR
  description or a PR comment counts (complete or not; an unrelated link does not) →
  `INTENTIONALLY_DEFERRED` with `tracking: {"url": …}`; reasonable but untracked →
  `INTENTIONALLY_DEFERRED` without `tracking` and a one-sentence acknowledgement, with no
  ask for a link (the system supplies it); a maintainer asking outright to "file it" →
  `INTENTIONALLY_DEFERRED` with `tracking: {"file": {repo, title, body}}` in the repo that
  owns the follow-up (the PR's, or a sister repo such as dashpay/rust-dashcore). A thread
  that already had the ask for a link is shown `tracking_asked`, and a maintainer answering
  it without one ("no tracking issue") keeps the deferral. Code enforces it (`converse.accept_deferrals`),
  for anything above a nitpick: a cited reference (URL, `owner/repo#N` or `#N`) must
  actually appear in the thread, the PR description or a PR comment, and must not be the
  PR itself; a lane that cites nothing is covered by a reference the maintainer's own
  latest reply points to as tracking (same cues as above); a malformed `tracking` is
  dropped, not a failed run. Otherwise a maintainer's deferral is `auto_file`: the worker
  finds or files its tracking issue unasked (dashpay/dash-evo-tool#1210 and #1161: a
  COLLABORATOR declined blockers as out of scope, the lane agreed and asked for a link, and
  the blockers stood for rounds after "no tracking issue", while a decline the bot disagreed
  with stopped blocking as DISPUTED after one answer). A lane that agreed but answered
  `DEFERRAL_NEEDS_TRACKING` is read as the same deferral, its reply replaced by "Agreed,
  this can follow in a change of its own, so I'm deferring it here." Silence never is: the
  lane is also silent when it holds the PR must not merge as it stands. A maintainer who
  declines to link one after the ask has the lane judge the deferral again on the current
  code, and only its renewed `INTENTIONALLY_DEFERRED` keeps it. Filed or found, the reply's note links
  the issue and the finding is lifted as any tracked deferral (thread status, the standing
  review's "Updated after discussion" block, counts, lead, verdict, check run). Where no
  issue can be had (see Filing below), the outcome becomes `DEFERRAL_NEEDS_TRACKING` with a
  system-written ask, made once per thread (kv `defer.asked:…`): "… Link one, or say so and
  I'll file it in `<repo>`." after the per-run cap, "I tried to file the tracking issue …
  could not confirm it was filed …" after a create that failed or may have gone through,
  and, where the bot may not file, "… Link one here, in the PR description or in a PR
  comment; or, if it should stay untracked, a maintainer can say so here." Where the bot
  cannot file here at all (`worker.CANNOT_FILE`: not allowed, or a create GitHub refused as
  it will keep refusing: issues disabled (410), "Resource not accessible by …" (403), no such
  repository (404); bad credentials, abuse detection or a deadline count as temporary), a
  maintainer's next deferral without a link then defers it untracked (`untracked_ok`;
  a search that failed, a cap, or a create that may have gone through keeps it held for a
  later run to file instead; "Deferring this
  without a tracking issue, at the maintainers' decision …", event
  `defer.accepted_untracked`): an explicit "no tracking" is an exit, never a dead end. An
  blocker deferred to an upstream change that did not qualify is asked for tracking and never
  lifted untracked, as before. An
  outside contributor's decline of a blocker is still `DEFERRAL_PENDING`, and only a
  maintainer (by association) has the bot file unasked; a non-blocking finding the PR author
  defers keeps the one-ask-then-untracked rule. The policy v12 thread lane cannot file: it
  asks once (recorded the same way) and accepts a maintainer's answer untracked. The
  maintainer-spoke-last rule still applies first. `DEFERRAL_NEEDS_TRACKING` lifts nothing;
  its note says the finding stands, and the root gets
  ``> ⏸️ **Needs a tracking issue** (not yet deferred)``.
- A backport's missing upstream follow-up is the exception. It is raised as blocking, and a
  maintainer may defer it to a later backport without a tracking issue, because the project
  tracks the upstream changes it has not taken: the conversation lane answers
  `INTENTIONALLY_DEFERRED` with `tracking: {"upstream": "bitcoin/bitcoin#N"}`, a full
  review's row carries `tracking` and `upstream_followup: true`, and code accepts it when a
  maintainer replied on the thread, the change is in a repository this one backports from
  (`upstream_repos` on the repo in the skills `config.json`, e.g. `bitcoin/bitcoin` and, for
  release-branch backports, the repo itself; without it the usual tracking rule applies) and
  its number is on the thread (`converse.upstream_followup`, `worker._upstream_link`). It also ends a dispute
  settled earlier on the same finding. The upstream link is recorded as the deferral's
  tracking and shown to later rounds, which are told not to ask for that upstream change
  again.
- What a quiet thread still hears (`update` on a reconciliation row): a finding that stands
  after the code under it changed gets the review's reason once per such push, and a reply
  first answered with a tracking ask that the review reads as a dispute gets that answer
  once and is then left to the maintainers as any dispute is.
- Filing (`worker._file_tracking_issues`, `worker._tracking_issue`; lanes stay read-only):
  only in a repo allowed by `[deferral] file_owners` (default `["dashpay"]`) or
  `file_repos`; elsewhere the reply asks the maintainer to file it. Never in a dry run
  (`--dry-run`, replays and so the v12 shadow runner, whose `gh` also refuses writes). A
  retry never files twice: kv `defer.issue:<repo>#<n>:<finding_hash>`, and
  `defer.issue_thread:<repo>#<n>:<root comment id>` for a re-hashed or retitled carry on the
  same thread, hold the issue URL and are checked first (two findings that only share a file
  and title never share an issue: one on record for another finding of the PR is never
  matched); they read `pending <claimed at>` from just before `gh issue create` until the
  URL is known, claimed in one write transaction (so two runs racing on the same finding
  cannot both create it), so a create that may have gone through (timeout, server error, no
  URL printed, a dead worker) is not repeated (later attempts ask the maintainer to check
  and link it) until the claim is an hour old: then it counts as abandoned
  (`defer.issue_pending_expired`), and the search below finds the issue the lost create made
  or it is filed again. A clean refusal (permissions, validation) clears them.
  Then `gh issue list -R <repo> --state all --search "<3 title terms> in:title"` (a failed
  search files nothing): an open issue whose title overlaps the proposed one by at least
  0.6 (content-word Jaccard; 0.8 when the bot files unasked, since nobody checks the
  match), else one closed as not planned (a follow-up a maintainer declined) by at least
  0.8, is linked instead (`defer.issue_linked`); one closed as completed is no tracking;
  otherwise `gh issue
  create` files it (`defer.issue_filed`) with the lane's description plus the PR, the
  thread comment URL, the maintainer who asked (no `@`) and a short quote of the finding,
  posted as the bot with no attribution footer. Unasked (`auto`), the issue is titled after
  the finding and its body stands on its own (`publish.auto_tracking_issue_body`: that it
  was found while reviewing the PR and deferred there, the finding's impact line, its file
  and lines with a permalink at the commit it was posted on, a quote of the finding, the
  PR and thread links, and that the bot filed it when it accepted the deferral; it claims
  no maintainer asked; its title is one line with `@` defused). At most 3 unasked issues are
  created per run (`AUTO_FILE_LIMIT`) and 10 per repository a day
  (`AUTO_FILE_DAILY_LIMIT`); the deferrals past them stay held and are asked for a link. Unasked filings record
  `defer.issue_auto_filed` / `defer.issue_auto_linked`, and every fallback
  `defer.issue_auto_fallback` with the reason.
  The reply's note links it ("Filed <url> for the follow-up. Deferred on a maintainer's
  call …") and the finding is lifted as any deferral. On failure (permissions, network):
  event `defer.file_failed`, the reply asks the maintainer to file and link it, and the
  finding stands. A thread already settled on this commit stays lifted either way, but a
  maintainer can still have the bot file its issue there (a failure reply then just asks
  for the link). The `conceded` row keeps the tracking link on a second line of its body
  (a later row without one keeps the earlier link); the corrected review summary and the
  root's Deferred line show it.
- Lifted findings on threads that stay open (where the bot has no write access, e.g.
  dashpay/platform, `resolveReviewThread` is refused; deferrals are never resolved) would
  still read as an open 🔴. The bot edits its own root comment instead: a quoted status
  line (``> ✅ **Withdrawn** at `<sha>` ``, `⏭️ **Deferred**`, …) under the finding marker,
  tagged `<!-- thepastaclaw-thread-status v1 -->`, replaced on change and removed when a
  later answer says the finding applies again, or a later review keeps it
  (`thread.answered` → `marked`). The full re-review path does the same for threads it
  would resolve. Dedupe strips the line before matching.
- The standing review's own body is corrected too, after every conversation: a lifted
  finding moves no verdict while another blocker stands, so without this the review kept
  saying "🔴 2 blocking" and listing a deferred finding as `[BLOCKING]` in its agent prompt
  (dashpay/dash#7892). `publish.with_lifted_findings` adds a quoted status block under the
  title (`<!-- thepastaclaw-review-status v1 -->`: what was settled, with which outcome,
  and how many blockers still stand), strikes the original counts through
  (`🔴 ~~2~~ 1 blocking`), and retags the lifted entries in the agent prompt
  (`[BLOCKING → DEFERRED …]`). Only a finding the review lists in its agent prompt is
  annotated, matched by file header, location and exact title, each entry at most once:
  a same-titled finding in another file keeps its tag, and a legacy thread the review
  never counted moves no number. Everything is derived from the original numbers and
  tags, so re-applying it is a no-op and an empty lifted set restores the original body.
  The edit (GraphQL `updatePullRequestReview`; the REST `PUT …/reviews/<id>` answers 404 to the bot on dashpay/dash) targets the review the publishing run recorded (else
  the newest one carrying the commit's `thepastaclaw-review-phase` marker); a failure is
  a `review.summary_update_failed` event, never a failed run, and only the next
  conversation on the PR retries it. `conceded` rows keep the lifting outcome in `body`.
  The lane's prompt lists the blockers still standing and marks threads already settled
  on this commit (`already_settled_as`, matched like concessions), so a maintainer
  pointing at a stale summary gets the concrete state once, not another
  acknowledgement. A settled thread stays lifted whatever a later answer says: a
  restated deferral there is not re-vetted for a maintainer, and the root keeps its
  status line.
- Verdict: the verdict on a commit is its full review minus what the discussion withdrew
  or deferred. A conversation never adds blockers. The standing set is the final verifier
  set (`verify2` rows, the fresh audit's when it ran) of the run that last published
  findings or the review for the sha (any `reviews` row but a conversation's own
  follow-up: a review that carried every finding onto existing threads posts none,
  dashpay/dash#7861),
  so findings dedupe carried onto other (even resolved) threads count; plus unresolved bot threads this database never posted (legacy). Threads from
  earlier heads that run re-adjudicated do not count. Lifted = `conceded` rows after that
  run, matched by hash or by file and title. Once no blocker stands, the follow-up
  **APPROVEs** (from `CHANGES_REQUESTED` or `COMMENTED`; nothing moves unless something
  above a nitpick of that set was lifted) when no blocker is left (a policy v12 pipeline:
  nothing above a nitpick), something of the verifier set was lifted, and that run is one
  the pipeline itself would approve on: Phase 2 `ok`, not degraded, and on a later review
  round (an earlier review of the PR exists) the fresh Phase-2 audit `ok` where it was due
  (that run had blockers, or the final review before it had: `_fresh_was_due`). The
  standing set of a run whose fresh audit kept nothing is empty, never the first pass's
  findings. A COMMENT never clears a
  REQUEST_CHANGES on GitHub, so anything less leaves a ready PR showing a blocking review
  (dashpay/dash#7778). If only the fresh audit is missing (it is skipped while blockers
  stand), the follow-up is COMMENT and the commit is re-queued once
  (`review.fresh_audit_requested`, kv `rereview.after_run:<run>` read by
  `scheduler.finish_run`; guard `converse.fresh_audit:<repo>#<n>:<sha>`), so the audit
  runs and approves through the normal same-sha path. Otherwise a standing
  `CHANGES_REQUESTED` moves to COMMENT and the body says why it is not an approval. The
  live head and the bot's reviews are re-read right before posting, so a push or a
  dismissal during the lane never gets an approval. The follow-up is the same short
  "Re-review after discussion" review, with provenance stating that no code was
  re-reviewed. A concession is persisted as a `conceded`-stage `findings` row for the
  sha, so findings conceded in earlier conversations stay lifted. A thread a maintainer
  resolved by hand, without the bot conceding it, still counts. In this lane a deferral lifts a blocker only when a
  maintainer (OWNER, MEMBER or COLLABORATOR, the PR author included) is among the replies
  since the bot's last answer, and is tracked (see above), and its thread stays open as the
  record; otherwise the reply is posted with a note that the blocker stands. (The full
  re-review path applies the tracking rule but not the maintainer check: a reviewer's
  tracked deferral drops the finding from the kept set.) A later
  full review of the same sha voids earlier concessions (it re-adjudicated them).
  Known gap: if the worker dies between posting a concession
  and recording it, that blocker keeps counting until the next push is reviewed.
- A conversation posts no "Re-review" summary review and never runs the fresh final
  gate: nothing about the code was re-reviewed, so there is nothing to summarise. The
  live head is re-checked before anything is posted, exactly as before publishing.
- Only a **final** standing review qualifies. A reply on a commit whose standing review
  is *preliminary* (blockers found, Phase 2 deferred) runs the full pipeline, because
  talking a blocker down there must still admit Phase 2 and produce a final review.
- Artifacts: `conversation.json` in the run dir (outcomes and private reasoning);
  invalid lane output is retried once with the rejection reason in the prompt, then
  fails the run (`contract`).

A reply on a commit with **no** standing review still runs the full review with the
thread in context, and `reviewsys enqueue` / a manual trigger on a reviewed commit still
forces a full re-review (with the reconciliation-based thread answers above), so the old
path remains available for "look at this again from scratch".

## Issue ledger and `reviewsys quality`

The ledger (`ledger.py`, schema v9) keeps one `issues` row per issue the bot raised on a PR,
keyed by the `finding_hash` it was first posted under (the hash in the GitHub marker; never
recomputed), with its anchor, status (`open`, `fixed`, `outdated`, `withdrawn`, `deferred`,
`deferral_pending`, `resolved`) and who set it. Each row is folded from `issue_events`, one per
fact (`posted`, `seen` (carried by a later verifier set), `outcome` (a thread answer that
reached GitHub), `thread`, `status`), so the order facts are recorded in does not matter.

Under policy v11 every run writes through to it and nothing reads it: publications, the full
path's thread answers, conversation replies and concessions, and the PR's threads (legacy
findings, hand-resolved threads) at context. A failed ledger write never fails a run; it is
logged and recorded as a `ledger.write_failed` event. `reviewsys ledger backfill` replays the
history recorded before the write-through (`findings` stage `posted`, later verifier sets,
`thread.answered` events, `conceded` rows; `--github` also syncs open and hand-resolved
threads). It is idempotent and safe beside the live writes: both derive the same key for the
same fact.

`reviewsys quality` reports, from the ledger plus `git diff -U0` on the mirrors (or
`--repo-path OWNER/NAME=PATH` clones; a repo without either is skipped with a note):

- late-find rate: posted blockers raised in round ≥ 2 on lines (anchor ±3) unchanged since
  the previous reviewed head;
- pushback: blockers with a later round that were withdrawn or deferred;
- re-raises: withdrawn or deferred issues posted again (same title, or same file ±15 lines)
  with their own lines unchanged;
- fate coverage: blockers with a later round whose fate is on record, the rest "vanished";
- silent drops: vanished blockers whose file did not change by the next reviewed head;
- contract failures, by class (reconciliation, echo field, other).

## Policy v12: unanchored finders, a thread lane, verdicts from the ledger

Inert until the skills config carries `review_model_policy.pipeline` (v12 design
`reviewsys-v12-design/DESIGN.md` §2–4); every switch defaults to v11 and a v11 config runs
exactly as v0.28 (main) does. The switches and where they live:

- `finders.anchoring: unanchored` — reviewer lanes become finders (`prompts.finder_prompt`,
  skills `prompts/v12/finder.md` around `prompts/v12/<role>.md`): no prior checklist,
  reconciliation, echo fields or confidence; the whole merge-base range every round, a
  pointer to what changed since the last review, and a settled list (≤10 withdrawn or
  deferred issues). Our own finding threads are left out of their evidence. Candidates get
  harness ids (`p2-general-3`, `findings.candidate_id`).
- `threads.lane` (needs `verifier.contract: v12`) — one thread lane (`converse.parse_threads`,
  skills `prompts/v12/thread.md`) owns every open issue's status and reply. On a new push it
  runs beside the first finders, only over a code-computed work set: threads with a human
  reply newer than ours, standing issues whose anchored code changed since they were last
  judged, and what the one-shot reconcile left. On a reply to a reviewed commit it replaces
  the conversation lane. FIXED where the code did not change is FIX_PENDING; a deferral needs
  a maintainer on both paths and, above a nitpick, a tracking issue or PR visible on the PR
  (the one the reply cites, or one the maintainer points to; `worker._accept_thread_deferrals`).
  The thread lane cannot have the bot file one, so an untracked deferral is asked for a link
  and the issue keeps standing. On a reply to a reviewed commit the standing review's body is
  updated for what the discussion lifted, and no discussion re-approves a commit whose CI
  failed after its approval (as under v11). A thread lane that fails leaves every issue as it
  was (no approval that round).
- `verifier.contract: v12` (needs unanchored finders) — one verify+match lane per phase
  (`worker._verify12`; ≤3 shards by file above 12 candidates), answering per candidate group:
  match (`new | open:<h> | settled:<h> | fixed:<h> | coderabbit:<id>`), verdict
  (`CONFIRMED | PLAUSIBLE | REFUTED`) with evidence, and the final wording. The code rules
  (`rules.apply_rules`): blocking needs CONFIRMED; `open:` corroborates (no new thread, and
  suppresses the thread lane's FIXED); `settled:` comes back only when `git diff` shows its
  anchor changed since it closed; `fixed:` refound is a regression. The verdict comes from the
  ledger: any standing blocker requests changes; APPROVE needs nothing above a nitpick
  standing, a full-strength final review and the confirmation pass when due. The body lists
  carried issues under "Still open from earlier rounds" instead of re-posting them. A shard
  that fails twice drops its candidates when none is blocking (no approval), else fails the run.
- `confirmation {roles, trigger}` — `no_blockers`: when no blocker stands on a full-strength
  run, the roles review the whole change once more and only their candidates are verified,
  against this round's own issues; `rereview`: the same on re-reviews only; `off`. Skipped in
  degraded mode. The #38 same-sha approval needs it, and queues one re-review when it is missing.
- `late_nonblocking: note` — this round's non-blocking issues on lines unchanged since the last
  final review go into a collapsed "Also noticed" (not posted, not in the ledger, never holding
  APPROVE); `post` posts them. Either way their count is an event (`v12.late_nonblocking`).
- `lane_env_isolation` — lanes start without CLAUDE.md discovery or Claude Code's git
  instructions; the reviewed repo's CLAUDE.md / AGENTS.md reach the prompts as evidence.
  `structured_output` — the finder, verify+match and thread lanes answer through
  `--json-schema` (`schemas.py`); correction turns stay the fallback.

Before switching v12 on, `reviewsys ledger reconcile` outdates what the backfilled ledger
still holds open but cannot stand (a closed PR's issues; an open PR's issues with no open
thread whose code changed); the first v12 round on a PR does the same if it was not run, and
until a PR is reconciled only issues with an open thread or last seen at the previous reviewed
head count toward its verdict.

## Ad hoc reviews (repos without a skill)

`@thepastaclaw review` on a PR in a repo that has no entry in the skills `config.json`
queues a review when the requester is trusted (same rule as replies). A repo that is
listed but `enabled: false` stays off no matter who asks. The worker runs with a
generic project note instead of `project.md`/`review.md` (plus
`skills/_default/review-core.md` from the skills repo if that file exists), offers every
discretionary specialist to the selector (always-run ones are repo-specific and stay
off), and discloses it: the provenance starts with "Ad hoc review: this repository has
no PastaClaw review skill …" and the gate comment carries "ad hoc (no repo skill)".
Open-PR polling still covers only enabled repos; ad hoc is mention-driven by design.

## Private repositories

A private repository is reviewed like any other, and its own PRs get the usual review,
gate comment, labels and check run. Nothing outside it names them:

- The daemon's `privacy` task asks GitHub (`GET repos/<owner>/<name>`, its `private` flag)
  about every repository the database holds a PR or head of, and every enabled one, and keeps
  the answer in kv (`repo.private:<owner/name>`), asked again after an hour (at most 20
  repositories a pass, the oldest answers first). It fails closed: a repository GitHub was
  never asked about, says it cannot see, or last answered for more than a day ago counts as
  private. A transient failure (rate limit, 5xx) keeps the previous answer and asks again on
  the next pass.
- The status page (`exporter.build_export`, `build_day_runs`) shows a PR of a repository not
  known to be public only as an anonymous entry, "private repository", built from allowlists
  so a field added later stays off until someone decides it is safe: its timing, tier, models,
  tokens, finding counts and verdict. Never its number, commit, title, author, links, triage
  reasoning, event details or the specialists that reviewed it (they name what the PR
  touches). Its v12 shadow rows are left out, and the rounds block counts public enabled
  repositories only.
- A deferral's tracking issue goes to another repository only when both are known public
  (the target is asked about on the spot). A private PR's is filed in its own repository
  instead (`defer.file_redirected`), so its finding never leaves it; a public PR's request for
  a repository not known to be public is the maintainer's to file, and the bot never searches
  or links that repository's issues.
- Post-merge audits skip such repositories (their reports go to another repository).

To review a repository the public skills `config.json` must not name, map it on the box to
the skills repo it is reviewed exactly like (skill, enabled, specialists including
`phase2_exclude_repos`, sister and upstream repos, backport tracker):

    [review_like]
    "acme/private-thing" = "acme/thing"

Write the alias as GitHub spells it: repository names are matched exactly. `doctor` lists it
with its skill. Only the skills config's data is carried over; `config.toml` lists keyed by
repository (`[checks] exclude_repos`, `[audit] exclude_repos`, `[deferral] file_repos`) name
the alias on their own. An alias of a repository the skills config does not list is dropped
(not polled; a mention is then an ad hoc review, as in any unlisted repository), and one the
skills config lists itself keeps its own entry; both are logged.

## Review-now label (skip the push debounce)

A PR carrying `pastaclaw:review-now` (`ingest.REVIEW_NOW_LABEL`, matched case-insensitively)
has its current head reviewed now, without the 30-minute push debounce: an agent that knows it
is done with a PR adds it instead of waiting (lklimek, 2026-11-27). The watch (below) runs
ingest within seconds of the label; failing that, ingest's next poll (every
`ingest_interval_seconds`, 3 minutes) sees it. Ingest asks for the head exactly as the gate
comment's **Request normal review** box does (`normal_request`: eligible at once, behind
priority reviews; overriding the draft and skip-label rules like any explicit request; a head
whose automatic run is under way becomes requested, so the run reviews it instead of
carrying an earlier review). Event `head.review_now`.

One label is one review: each commit is asked for once (kv `review_now:<repo>#<n>`), so a
label left on never re-reviews a finished head. A push while the review is still queued or
running is the new head, asked for at once too; a push after it ended waits out the debounce
(`ingest._review_now_due`). Once the requested review ended (done or failed, superseded with
the label no longer asking, or the PR closed), the ingest task takes the label off
(`labels.release_review_now`, event `label.review_now_released`; a label a person already took
off counts as released). Adding it again asks again, as ticking the box again does. A label
the bot cannot remove keeps its record, so nothing more is asked under it, is recorded once
(`label.review_now_unremovable`) and is tried again each pass.

The daemon creates the label (green, with a description) on each watched repo that lacks it,
once per start (`label.review_now_created`). That needs write access: where the bot has less
(dashpay/platform, dash-evo-tool, …) it is recorded once (`label.review_now_missing`) and
someone with write access creates it (GitHub also creates it when such a person first adds it
to a PR). Unlike the verdict labels, which a repo opts into by creating them, this one is
created unasked, because it does nothing until someone adds it. The verdict label sync leaves
it alone. A no-spawn or shadow daemon neither creates nor removes it.

Who may ask: anyone who can label the PR (triage access and up), a little wider than the
gate box (editing the bot's comment). The request is a normal-priority review, the same
quota as the box; on a `priority_authors` PR it is a priority one, as the box is.

### The watch: seconds, not the next poll (label and gate boxes)

A thread of the daemon (`watch.py`, every `[scheduling] watch_interval_seconds`, 10; 0 turns
it off) reads each enabled repo's issue events and its 30 most recently updated issue
comments with `If-None-Match`. GitHub answers an unchanged listing with a 304, which does not
count against the bot's rate limit (2026-11-27: `x-ratelimit-used` stayed put over 15 of
them), so the interval costs nothing; a changed listing costs one request (about 75 an hour
over the enabled repos). A new `labeled` event for the review-now label on a PR makes the
ingest task due now; a bot gate comment updated with a box ticked makes the queue-comment
task due now (the **Request priority review** and **Request normal review** boxes). The
thread touches no database and wakes the tick loop, which runs the task as the poll would
(event `watch.hit`), so a label or box both have seen asks for one review, not two. GitHub's
GraphQL, which ingest reads, can trail the REST event, so ingest runs once more 30 s after a
label hit. The watch reads nothing once it has spent 5% of the hourly limit in the last hour,
or while less than 10% is left until the limit resets; the polls carry on either way, and
catch what the watch misses (over 30 events in one interval, a tick in the same second as a
bot rewrite). Only a daemon that schedules runs it.

The tick loop runs a hit before its next task, and the gate-comment pass, which reads one
comment per PR and can take minutes, stops before its next read when a hit is waiting (it
runs again right after, going on where it stopped, so it still gets to the end; each PR's
comment is written right after its own read, and a ticked-box hit sends the pass back to the
start once, since the box may be on a PR it already read). A task that holds the loop over 10 s is logged.

### The webhook: the moment it happens

With `[webhook] enabled = true` the daemon also listens on `listen` (127.0.0.1:8787) for the
`pastaclaw-review` GitHub App's deliveries (`hook.py`), published by a tunnel. On Brody that is
the Cloudflare tunnel `reviewsys-hook` (unit `reviewsys-hook-tunnel.service`, config
`~/.cloudflared/reviewsys-hook.yml`), which sends only `https://reviewsys-hook.dashhq.org/github/webhook`
to the listener and answers 404 for everything else. A delivery counts only with an
`X-Hub-Signature-256` made with the secret in `secret_file` (`~/.reviewsys/webhook-secret`, 0600,
at least 32 characters; the daemon refuses a file others can read), compared in constant time;
an unsigned or wrongly signed one gets 401, a body over 1 MB 413. Two deliveries do anything:
`pull_request.labeled` with the review-now label and `issue_comment.edited` on the bot's gate
comment with a box ticked, both on an enabled repo; each is a hit like the watch's (event
`watch.hit … via webhook <event> <repo>#<n>`), and a redelivery of one already acted on is a
no-op. A POST without Content-Length gets 411; at most 16 requests are served at once (503). The App
needs the Pull requests and Issues read permissions and the Pull request and Issue comment
events. A receiver that cannot start (`webhook.failed`) leaves the watch and the polls, which
stay the fallback either way.

## Skip label (PRs that must not be reviewed)

A PR carrying a label from `[scheduling] skip_labels` (default `["tag:skip-review"]`,
matched case-insensitively; `[]` turns the feature off) gets no automatic review. Ingest
records the flag on `prs.skip_label` and, while it is set:

- queues no head for a new PR or push, and `enqueue_head` refuses every automatic trigger
  (`new_pr`, `new_push`, `ci_failed`); no CI watch is registered, so a CI failure after an
  APPROVE re-checks nothing;
- lets a reply under a finding re-open only a commit that was reviewed, never start a review
  of a new one ("fixed in abc" is no request);
- ends what is in flight: automatic heads of other commits are superseded (as a push would),
  a new PR/push head of the current commit is closed (`pr_skip_label`, event
  `head.skip_label`), and a CI check goes back to the review it re-opened with its watch
  ended. A requested review runs on whatever its commit (the poll can lag the router);
- is checked before the draft rule, so a labelled draft gets no "draft" comment either;
- leaves the PR out of the post-merge audit.

An existing gate comment is rewritten once per commit to "Not reviewed — a label on the PR
turns automatic review off; `@thepastaclaw review` still asks for one" (no boxes; no comment
is ever created), but not while a run is still in flight or after a requested review
finished on the commit. A box ticked on the comment before the label landed is honoured as
a request instead of being overwritten. An explicit request
(`@thepastaclaw review`, a review request) still runs, like on a draft. Removing the label
re-queues the current commit as a normal head, behind the push debounce.

## Unchanged diff: the earlier review stands

A push that leaves the PR's own diff as it was (an empty commit, a merge of the base, a
rebase onto it) changes nothing a reviewer read. dashpay's PR Hygiene controller
(`dashpay/stale_prs_are_bad`, `carried_heads`) already counts the bot's review of the
earlier commit for the new one, so reviewing it again only cost lanes and a 1–3 h wait.
Measured over 2026-09-03..10-21: 32 of 2,644 back-to-back reviews of a PR read a diff
identical to the one before (14 identical trees, 18 base merges or rebases), about 20 h of
runs.

Every live review run (not a conversation) records `heads.diff_print` after checkout:
sha256 of `git diff --full-index --no-renames <merge base> <head>` as raw bytes, with no
user or system git config. Two commits share
it exactly when every changed file holds the same content and the same patch against its
merge base, whatever the base or the history underneath. A conflict resolution inside a
merge commit changes the diff and gets a full review. When git cannot say, there is no
print, and a missing print never counts as unchanged.

A run on an automatic head (`new_pr`, `new_push`) stops after checkout (step `carry`,
event `head.carried`) when all of these hold:

- the **immediately preceding** head on the PR has the same print;
- no reply under a finding on the PR is newer than the last time a finished run read the
  threads (see the reply routing above);
- that head has a review, or carries one;
- the newest review is a **final** review on the primary models: not preliminary (its
  Phase 2 is still owed, and the hygiene controller only counts final reviews), not
  degraded, and not downgraded by a CI update (the push after those may win the full
  verdict back).

Then:

- `heads.carried_from` names the reviewed commit. No lane runs and no review is posted.
  The gate comment says "No change to this PR's diff since commit X (an empty commit, a
  merge of the base or a rebase onto it): that review stands — approved / changes
  requested / commented".
- `ingest.carried_from` resolves it for everything that asks for "the verdict on this
  commit": the verdict label (`labels.verdict_for`), the post-merge audit's clean check (a
  PR merged right after a clean rebase is not audited), and the CI watch. A carried
  APPROVE is watched like any other. When CI goes red, the commit is queued for a review
  of its own (priority, trigger `manual`) instead of the light CI check, which judges a
  review of this commit, and there is none. Red CI after a rebase is exactly what the base
  can break underneath an unchanged diff. Every failing check counts, including one that
  also failed on the earlier commit. The watch ends there: the review reads CI itself and
  watches anew if it approves. A carried commit whose own review failed for good is never
  re-opened by its watch.
- A person asking always gets a review. `@thepastaclaw review` or a review request on a
  carried commit re-opens it; on a commit reviewed itself only a fresh explicit ask does
  (a request still pending on GitHub, or a trusted person's new comment asking outright). A head promoted by a
  mention, while queued or while its run checks out, is not carried: the run re-reads the
  trigger in the transaction that would carry. One that lands after the carry, while the
  run finishes, queues a review for when it ends. A head superseded during checkout
  carries nothing. Once the commit has a review of its own, that
  review takes over from the carried one.
- A reply under a finding on a carried commit runs a full review, as before. The
  conversation lane answers only on a commit whose own final review stands.
- A predecessor superseded before any run recorded its print breaks the chain: what
  changed in between is unknown, so the next commit starts over.
- Carried runs take seconds. They are left out of the run-time median behind queue
  scheduling, and out of the dashboard's path timing. The label pass picks up a finished carry
  (it writes no `reviews` row) so the verdict label the push cleared comes back.

## Verdict labels (filtering by the bot's approval)

GitHub counts a review toward the merge decision only when the reviewer has write
access, so on repos where the bot has triage its APPROVE / REQUEST_CHANGES is visible
in the timeline but invisible to `review:approved` and the merge box, and there is no
`approved-by:<user>` search qualifier. The one per-reviewer filter triage can drive is
a label. A repo that creates `pastaclaw:approved`, `pastaclaw:changes-requested` and
`pastaclaw:commented` gets exactly one of them mirroring the bot's latest verdict on
the live head, and none while no verdict stands.

The label is reconciled from database state, not written by the worker: every minute
the `labels` daemon task takes the PRs touched since its last pass (a `reviews` row
written, a head created or re-queued, the PR closed) and makes GitHub match
`labels.wanted()`, which is the latest `reviews.event` for the PR's newest head. That
single rule covers a review on a new commit, a same-sha follow-up that moved the
verdict, a push seen by ingest or by the router (label cleared before the re-review
starts), a run that published after being superseded (its sha is no longer the newest
head, so the label stays cleared), a run that died between posting and recording, and a
dismissed review (recorded as `DISMISSED`, no label). The canonical event is used, so a
bot-authored PR gets `approved` even though the review itself was submitted as COMMENT.

Filter with `label:"pastaclaw:approved"` (PR list, saved searches, project boards).
Repos opt in by creating all three labels; the daemon checks that before it ever writes
to a repo (on write repos GitHub would otherwise create a missing label on add), and a
repo without them is recorded once as `label.sync_failed` and skipped until restart. Successful changes
are `label.synced` events; a canonical verdict recorded without a GitHub review (own PR)
is `review.verdict_recorded`. The first pass after deploy backfills every open PR once;
a transient GitHub failure holds the cursor and backs off five minutes.

Two things the label does not see: a human dismissing the bot's review on GitHub (the
label keeps the verdict the bot last recorded), and a hand-edited `pastaclaw:*` label on
a PR with no further activity (reconciliation only visits PRs that changed).

## Check run (review progress for tools and the merge box)

Each PR head commit the bot is responsible for carries one check run, named by
`[checks] name` (default `PastaClaw review`), so tools such as dashpay's PR Hygiene
controller can follow a review by watching a check instead of parsing comments or the
status page. The contract, per commit:

| status | conclusion | meaning |
|---|---|---|
| `queued` | | waiting: push debounce, its turn in line, or a retry backoff |
| `in_progress` | | a run is reviewing it (title names the step) |
| `completed` | `success` | final verdict APPROVE |
| `completed` | `neutral` | final verdict COMMENT (no changes requested), or an explicit maintainer dismissal (title and summary distinguish the override from a technical verdict) |
| `completed` | `failure` | final verdict REQUEST_CHANGES (also a run a Phase 1 gate stopped) |
| `completed` | `action_required` | the review service gave up (failed after retries, or ended without a verdict); `@thepastaclaw review` retries (GitHub's Re-run button does nothing: there is no webhook) |
| `completed` | `skipped` | the PR carries a skip label and nobody asked for a review of this commit |
| `completed` | `cancelled` | the commit stopped being the PR's head, or the PR closed or went back to draft, before it was reviewed |

Drafts and PRs the bot never reviews (bot authors, repos it does not review) get no check;
a draft's check appears when it is marked ready (a commit whose review was closed when the
PR went back to draft is re-queued once it is ready again). A review someone asks for on a
skip-labelled PR is tracked like any other. Check runs belong to a commit, not a PR, so
one commit open in two PRs of a repository carries one check.

A verdict carried over a push that left the diff unchanged stands for the new commit. A
final verdict is never reopened by later activity on the same commit (a conversation or
CI re-check): the check stays completed and its conclusion changes if the verdict does.
A commit that does go back to pending (a retry after `action_required`, a removed skip
label) gets a new check run of the same name, which GitHub shows instead of the old one.
`details_url` is the bot's review once there is one, otherwise the PR's queue comment. A
create whose response was lost is adopted on the next pass (this App's newest check of
that name on the commit) rather than duplicated, and a check GitHub no longer knows is
recreated.

A maintainer explicitly dismissing the exact bot review behind a check overrides its
original verdict: the existing check becomes `completed` / `neutral`, titled **Review
dismissed — maintainer override**. Its summary preserves the actor, reason, review ID,
reviewed SHA and dismissal time, and explicitly says this is non-blocking by maintainer
decision, **not** a claim that findings were fixed or technical validation passed. GitHub
enforces permission to dismiss another user's review; reconciliation requires the matching
`DISMISSED` bot review and a human `review_dismissed` timeline event, not an approval,
resolved thread, bot/self dismissal, or automatic stale-review dismissal caused by a push.
Later inline-only COMMENT reviews cannot hide the substantive review's dismissal. The
override is bound to that PR, review ID and exact reviewed SHA; it follows an explicitly
carried unchanged diff, but not a different newly reviewed head. Other checks and verdict
labels are untouched, and no review is enqueued or posted.

Confirmed evidence is stored in `kv` (`checks.dismissal:<repo>#<number>:<review_id>`) and
recorded as `check.review_dismissed`; the original `reviews.event` is retained as publication
history. Persistence precedes the App write so retries, restarts and stale API snapshots
cannot restore the dismissed verdict. Only a check that would say `failure` is looked up
live: an APPROVE, COMMENT or unfinished review costs no reads. A dismissal is final, so one
that does not qualify (a push, a bot) is stored under the same key with no actor (event
`check.dismissal_ignored`) and its timeline is never read again. A failing check whose
review still stands costs one read (the review) per visit: at most 20 per pass, least
recently checked first, and each no more often than every 10 minutes, so a maintainer's
dismissal shows on the check within about that long and F standing failures cost about 6F
reads an hour. Only a failing check that has never been read waits for that budget. Timeline reads
are paginated; both reads use the daemon's normal GitHub client with a 30 s timeout, leaving
the App's installation permissions limited to Checks. A failed read leaves the database
verdict standing for that pass (`failure` stays `failure`), is recorded once per check as
`check.dismissal_read_failed`, and never pauses check writes or drops the App installation;
a rate limit or timeout ends that pass's reads.

The `checks` daemon task (every `interval_seconds`, live daemon only) reconciles from the
database plus these live dismissal observations, without a cursor: each pass derives the wanted check
for every open PR's head in a reviewed repo, every commit being reviewed and every commit
whose check is still open (one with nothing left to say is closed as `cancelled`), and
writes only those whose rendered state differs from the last write (`check_runs` table, one
row per commit). At most 20 writes per pass, so enabling it backfills every open PR over a
few minutes; a transient GitHub failure ends the pass and pauses two minutes, and each call
times out after 30 s, so a hung GitHub cannot hold the tick loop. `check.synced` events
record a change of state (not every step title); `check.failed` a write GitHub refused
(not retried until the wanted state changes or the daemon restarts);
`check.installation_failed` an installation that cannot be used (that repo is skipped,
others carry on); `check.auth_failed` an App that cannot authenticate at all.

GitHub accepts check runs only from a GitHub App, so this needs one with **Checks: read and
write** (and the default Metadata: read), no webhook, installed on the repositories. Put its
id and private key in `config.toml`:

```toml
[checks]
enabled = true
app_id = "123456"                          # App id or client id
private_key = "~/.reviewsys/github-app.pem"  # chmod 600
```

The daemon signs a JWT with the key (`openssl`), looks up the installation covering each
repo (a repo without one is skipped and looked up again hourly, so installing the App on
more repos needs no restart) and writes with an installation token limited to
`checks: write`, through `gh` like everything else. These calls use the installation's own
rate limit, not the bot's PAT. `reviewsys checks` prints the planned check of every commit
without touching GitHub (dismissals reflect what the live daemon has already observed;
this command does not publish or refresh them); `reviewsys checks --app` authenticates and lists which enabled
repos have the installation; `reviewsys doctor` checks the App and that the key is not
readable by others when enabled. The check is informational: make it a required check only
once it has run reliably for a while. The CI watch (`ci.py`) does not count the bot's own
check, whatever it is named.

## CI after the verdict

Reviews often finish before CI does. At verdict time a failed code check is evidence the
verifier weighs (skills prompts: a related failure comments, a flake may still approve); there
is deliberately no "never approve on red" gate, because CI flakes. What changes after the
verdict is handled by `ci.py`:

- **Watch.** When a run publishes (or, on a bot-authored PR, records) an APPROVE, the worker
  re-reads the head's checks (the context snapshot can be an hour old). If code checks are
  still running, or one failed after the run read CI, it stores a watch in kv
  `ci.watch:<repo>#<n>:<sha>` (`ci.watch`). The failures the verifier already saw are kept as
  `known` and never judged again. A conversation that moves a verdict to APPROVE registers
  one with nothing known (no lane weighed CI for it).
- **`ci_watch` daemon task** (live daemon only, every `[ci] interval_seconds`, at most 30
  heads' checks read per pass, least recently read first; it writes nothing to GitHub; every
  check run is read, past the first page of 100, so a large matrix cannot hide one). Each
  watch is re-read after its head's status and every write is a compare-and-set, so a
  CI-check run settling a watch mid-pass is never overwritten with a stale copy. A
  watch is dropped when the PR's head moved, the PR closed, the head's verdict is no longer
  APPROVE, a CI update was already posted, or it is older than `[ci] watch_hours`
  (`ci.watch_dropped` / `ci.watch_expired`). Checks still running: kept. All complete with
  no new failure: dropped (`ci.watch_green`). A new failure (`failure`, `timed_out`,
  `startup_failure`, `action_required`, or a commit status `error`), even with other checks
  still running: the reviewed head is re-opened for a CI-check run (`ci.failed`,
  `Trigger.CI_FAILED`, priority, no debounce).
- **Meta checks never count**, pending or failed: names matching `[ci] ignore_checks` (a
  case-insensitive regex; default `config.DEFAULT_CI_IGNORE`: PR title and semantic-commit
  checks, codecov, policy, PR Hygiene, CodeRabbit / "CodeRabbit or PastaClaw review",
  milestone, label and conflict bookkeeping, CLA, DCO; `review` only as a word, so a
  deploy preview still counts).
- **The CI-check run** (`worker.step_ci_check`, step `ci_check`) reviews nothing and needs no
  checkout: it re-reads the checks (a re-run that passed ends it, `ci.recovered`) and the
  standing verdict, then one lane on the triage model (`ModelPolicy.ci_check_lane`; the
  selector model at low effort without triage) gets the failing checks, the last 200 lines
  of up to three failed GitHub Actions jobs' logs (`gh api …/actions/jobs/<id>/logs`, best
  effort), the changed files and the approving review's summary, and answers
  `{"related": "yes|no|unclear", "reason", "checks"}`. A lane with no usable answer after two
  attempts counts as `unclear` (`ci.check_degraded`); a quota failure flips the run to
  degraded mode and retries on the stand-in, like triage.
  - `yes` / `unclear`, and the bot's APPROVE still stands on this exact head: one follow-up
    review, "CI failed after approval" (event `COMMENT`, no inline comments, the
    `thepastaclaw-review-update v1` marker so `standing_verdict` counts it, plus
    `thepastaclaw-ci-update v1 sha=…`), lists the failing checks and why they look related
    (`review.verdict_updated`, `ci.related`). The verdict label follows (`commented`).
  - `no`: nothing is posted (`ci.unrelated` with the lane's reason); while other checks still
    run the watch goes on with the judged ones added to `known`.
  - A REQUEST_CHANGES or COMMENT is never touched, a dismissed review never re-asserted
    (`ci.verdict_moved`), and a head gets at most one CI update (`ci.already_updated`): kv
    `ci.updated:<repo>#<n>:<sha>`, and the marker on GitHub (an update posted just before a
    crash is recorded, not posted again). No re-review is queued; the next push gets one.
  - After a CI update a conversation on that commit never approves it again (only a review,
    which sees the failure, may), and the CI-check run never counts as the commit's
    publication in the conversation's accounting (`_standing_findings`).
  - A CI-check run gets two attempts; one that still fails (GitHub unreachable) leaves the
    head `done` as its review left it, ends the watch and records `ci.check_failed`: it is
    never a `failed` head and never pages. A cancel during the lane posts nothing.
- A CI-check head is not in line for a review: it gets no queue comment, leaves the gate
  comment the review wrote, has no progress estimate, and counts neither toward the backlog
  rule nor the median run time used by status. Whatever re-opens a reviewed commit (a
  reply on a finding, the priority box, `enqueue`) while it waits takes the head over, and
  the watch queues the CI check again afterwards if the APPROVE still stands and the check
  still fails (a new review that approves registers a fresh watch instead); a mention or
  review request does the same when it is a fresh explicit ask, and otherwise changes
  nothing, as on any reviewed commit. While it runs, the head is
  handed over too (a retry is their run) and a re-review is queued for right after it; a
  reply waits for the run to end as usual, then becomes a conversation.
- `reviewsys status` shows `ci watches: watching=N ci_check_queued=M`.

A COMMENT follow-up does not clear an APPROVE from GitHub's merge box on repos where the bot
has write access (GitHub counts a reviewer's latest APPROVE / REQUEST_CHANGES); the verdict
label and the review timeline carry the move.

## Queue comment and priority requests

As soon as a PR head is queued the daemon posts one stable gate comment linking to the queue and
estimated start on the dashboard. The comment carries a checkbox, **Request priority review**; ticking it
promotes the head to the priority lane (front of the queue, its lanes ahead of live lanes in every model
pool, no debounce), records `head.priority_requested` with the editor's login from the comment's edit
history, and re-renders the comment without the box. GitHub only renders the box as clickable to users
who can edit the comment, i.e. repository collaborators. Queue position and ETA remain on the dashboard.
The same comment is reused by the worker for "in progress" / "done" / "failed" states, so a PR never has
more than one bot status comment. Writes are capped at 25 per pass to respect GitHub's content-creation
limits; the rest catch up next pass.

A normal review keeps the box while it runs (Pasta, 2026-11-27: authors upgrade mid-review, not only
before it starts): its "in progress" body ends with **Request priority review**, and ticking it makes
the running review a priority one in place (`queue_status.promote_running`, `head.priority_requested`
"mid-review"; the comment then reads "· priority"). Nothing restarts and no work is lost: the worker
reads the head's priority as each lane gets in line and as it starts (`worker.main`'s
`lane_queue`), so every lane that lines up after the upgrade goes ahead of normal lanes in its
model pool, and every lane (or correction turn) that starts after it takes the fast tier; a lane
already waiting keeps its place in line, and a running one its tier. `runs.path` keeps the path the
run started on, for the timing figures. The box on an older commit's "in progress" body (left by
a push) asks for nothing. The `pastaclaw:review-now` label stays a normal request: it skips the
debounce but does not make a review priority.

A draft PR, and a new head still waiting out the push debounce (not priority, not a retry), get the
"Review not started yet" body instead, with two boxes: **Request normal review** (queue it now) and
**Request priority review**. Each PR gets exactly one of the two bodies per pass, and a body equal to
what GitHub has is never rewritten.

A box ticked by hand always starts a review of the commit (Pasta, 2026-11-26: "The manual tick on a
PR always overrides"): on a draft, which then stays queued or running while the PR is still a draft;
on a skip-labelled PR, including a labelled draft whose ticked review failed and got the draft body
back; and, on a draft or labelled PR, on a commit whose head a force-push back to it left superseded.
Unticked drafts and other skipped heads stay skipped.

A priority run's gpt lanes can also run in fast mode (`[scheduling] fast_priority`, off by default
since 2026-12-09, when the OpenAI accounts ran out of weekly quota: "not worth it"): every
lane of the run sends `X-Reviewsys-Tier: priority` (Claude Code's `ANTHROPIC_CUSTOM_HEADERS`), and a
CLIProxyAPI `payload.override` rule matching that header sets OpenAI's `service_tier: priority`, the
tier Codex's fast mode uses, which spends plan quota faster. Without the proxy rule the header does
nothing.

### Per-author priority lanes: a contributor's own key

A contributor may lend their own OpenAI/Codex key to the reviews they care about: when the
**Request priority review** box is ticked on a PR whose author is one of the key owner's
GitHub logins, every GPT lane of that review (prep, verifiers, Phase-2 reviewers, repair)
runs on the owner's endpoint instead of the shared pool (`author_lanes.py`).
Everything else stays on the shared pool: normal reviews, priority reviews asked for any other
way (a mention, a review request, `enqueue`, a reply), other authors' PRs, non-GPT lanes
(Phase-1 ladder rungs, stand-ins, the refusal fallback) and comparison lanes. A box ticked
mid-review counts from the next lane on (`heads.priority_box`, set by both box paths).

- **Owners** are host-only TOML files, one per owner, in `[author_lanes] dir`
  (`~/.reviewsys/author-lanes`, mode 0700; each file 0600, or it is skipped; a directory others
  can read is not used at all). The file name is the owner's name. `logins` maps the owner to
  PR authors (case-insensitive; a login two files claim stays with the first by file name).
  The default kind, `responses`, is the owner's own OpenAI Responses-API endpoint (Codex's
  `model_providers` fields):

  ```toml
  # ~/.reviewsys/author-lanes/lklimek.toml
  logins = ["lklimek", "Claudius-Maginificent"]
  base_url = "https://sub2api.manago.cloud/v1"        # default https://api.openai.com/v1
  model_catalog_url = "https://sub2api.manago.cloud/v1/models"   # optional; --probe reads it
  wire_api = "responses"                               # the only one supported
  requires_openai_auth = false                         # the bearer token is the auth
  bearer_token = "..."                                 # the secret
  [headers]                                            # optional, on every upstream request
  x-openai-actor-authorization = "local-image-extension"
  # [models]                                           # optional: policy model -> upstream
  # "gpt-6.2-sol" = "gpt-6.2-sol"
  ```

  `kind = "cliproxy"` is for a credential that lives in a CLIProxyAPI instead (`base_url` that
  proxy's Anthropic endpoint, `api_key` its client key, `model_prefix` the credential's
  `prefix`). CLIProxyAPI cannot bind a client key to particular accounts; it routes by model
  prefix (`lklimek/gpt-6.2-sol` goes only to credentials with `prefix: lklimek`), and only with
  `force-model-prefix: true` are prefixed credentials kept out of unprefixed requests. The
  shared pool's proxy runs without it, so an owner's credential never goes there: it would
  serve every review.
- **The author relay.** Claude Code speaks the Anthropic Messages API only, so a `responses`
  owner's lanes go through a CLIProxyAPI on `127.0.0.1:8329` on the production host
  (`[author_lanes] relay_url`; `deploy/author-relay.sh`, kept alive by the reviewsys user's
  cron; client key in `relay_key_file`, 0600). `reviewsys author-lanes --sync-relay` writes its
  whole config (`relay_config`, 0600; the relay reloads it by itself) from the owner files:
  `force-model-prefix: true`, request logs off, and per owner one Codex API-key entry,
  `prefix: <owner>`, `base-url` the owner's, `disable-cooling`, the owner's `models` as aliases,
  and headers copied from each request: `Authorization` from
  `X-Reviewsys-Owner-Authorization`, each extra header from
  `X-Reviewsys-Hdr-<name>-Authorization`. The relay stores no token and no header value; the
  lane sends them on every request. Every transport name contains "authorization", which
  CLIProxyAPI masks in the logs it writes. Run `--sync-relay` after adding or changing an owner.
- **Keys reach a lane only through its environment**: `ANTHROPIC_BASE_URL`,
  `ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` (the endpoint's client key),
  `ANTHROPIC_CUSTOM_HEADERS` (the bearer token and extra headers; merged with the fast tier's
  header, one per line), `CLAUDE_CODE_MAX_RETRIES=3` and `REVIEWSYS_AUTHOR_LANE=1`, which tells the box's
  launcher (`~/.openclaw/bin/claude`) to keep that endpoint instead of setting the shared one;
  the launcher also accepts `<prefix>/gpt-*` models. A launcher without that change sends the
  lane to the shared proxy, which rejects the prefixed model, so the lane falls back rather
  than running on the shared pool while counted as the owner's. Keys are never in a lane
  spec's repr, the lane's argv, config.toml, the database, events, logs or the status export,
  and every value the lane writes (`stdout.json`, `stderr.txt`, its result) has them cut out
  (`[redacted]`), should an upstream error ever quote one.
- **Fallback.** An owner lane that fails (exits non-zero: the key refused or out of quota, the
  relay down, the launcher rejecting it; not a timeout, a stop, a content refusal or the
  model running out of turns or budget, which the worker handles as before), or whose
  correction turn fails so, reruns at once, whole, on the shared pool in the same lane, its
  attempt's files moved to `own-key-attempt/`. The owner is then skipped for
  `[author_lanes] cooldown_minutes` (15; kv `author_lanes.down:<owner>`), so the run's other
  lanes and other runs go straight to the shared pool. The worker only sees the shared rerun,
  so an owner's 429 never flips the system into degraded mode. Event
  `author_lanes.fallback` says why (Claude Code's API error, else the upstream HTTP status
  and its message, else stderr's first line; keys cut out). While the system is
  degraded, its stand-ins replace the GPT lanes before they are routed, so no owner endpoint
  is used until it ends; in pause mode owner lanes keep running (only the shared family
  waits).
  A later review of the same commit (a reply, a CI failure, a manual re-review) is no box
  tick: it runs on the shared pool.
- **Capacity.** Owner lanes take slots in a pool of their own, `author-<owner>`
  (`[scheduling] lane_pools."author-lklimek"`, default 3), never the shared `gpt` pool's.
- **Recorded** on the run: `runs.own_key_owner`, `own_key_lanes` (lanes the owner's endpoint
  ran), `own_key_fallbacks` and `own_key_fallback_reason` (the latest fallback's reason, as
  in the event); event `author_lanes.used` on the first lane it ran. A running lane of a
  private repository shows as the GPT lane it stands in for. The dashboard shows an
  "own key: lklimek · N lanes" pill on the run (live and in the day table), for public
  repositories only; with a fallback it adds the reason in fixed words only ("HTTP 404 (model
  not served)"), never the endpoint's own text.
- `reviewsys author-lanes` lists the owners (never their keys or header values), their
  cooldowns and what is wrong with any file; `--sync-relay` writes the relay's config;
  `--probe` reads each owner's model catalog (with its token and headers) and sends one real
  one-word lane to each endpoint through the launcher, as a review lane would;
  `--clear-cooldown OWNER` uses an owner again at once.

### Live progress in the dashboard

While a run is in progress the gate comment has one static line with the commit and a link to the dashboard
run (`#run=<id>`). The dashboard carries the moving progress bar, steps and estimates; the `PastaClaw
review` check run names the current step. The worker writes the in-progress body once, then changes the same
comment only when the review reaches a final state or a user ticks the priority checkbox.

## Review rounds per PR

Average review rounds per PR is a team metric (target: mean <= 4, never above 5).
`reviewsys rounds [--days N] [--weeks N] [--repo OWNER/NAME] [--all-repos] [--json]` prints it for a
stand-up; `export-status` carries the same data as the `rounds` key of `status.json`, and the
dashboard shows it in "Review rounds per PR".

- A **round** is a distinct head commit of a PR that got its own review from the bot, including
  one stopped at the Phase-1 gate (a preliminary REQUEST_CHANGES still makes the author push
  again): a `reviews` row with `phase` `preliminary` or `final` and `imported=0`, counted once
  per `(repo, number, sha)`. Carried heads have no `reviews` row of their own. A conversation
  run's follow-up review, a CI update and a verdict-only record all reuse the sha already
  reviewed, so they add no round.
- **Completed PRs** are those with `prs.state != 'open'`, with at least one round. Nothing
  records a merge or close time apart from the poll: when it stops seeing a PR open it sets
  `state='closed'` and `updated_at` to that moment, and a closed PR is not touched again. That
  `updated_at` is the completion time used for the window, the weekly (ISO week) buckets and the
  rolling 7 and 28 day means. Merged and abandoned (closed unmerged) PRs are both `closed`, so
  both count as completed.
- Per repo and overall: n, mean, median, p90, max, share with more than 5 rounds, and rounds
  to the first APPROVE (the position of the first round whose sha got an APPROVE, among PRs
  that got one). `APPROVE` and the backfilled GitHub state `APPROVED` both count.
- A repo is flagged "above target" (mean > 4) or "above ceiling" (mean > 5) only at n >= 5; the
  JSON carries `above_target` / `above_ceiling` booleans.
- `windows` holds the same per-repo and overall stats for PRs completed in the last 7, 14, 28,
  56, 90, 180 and 365 days (plus `--days` if it is none of those), keyed by the day count; the
  dashboard's "last N days" picker switches between them and remembers the choice per browser.
- The watch list is the open PRs already at 5 or more rounds.
- Only enabled repos count (everywhere, trend and watch list included); the CLI takes
  `--all-repos` to include the rest.

## Status dashboard: priority vs normal timing

The public status page (`site/`, fed by `reviewsys export-status`, see
`deploy/publish-observability.sh`) compares the two paths a live review takes, over the
runs that started in the last 7 days (`history.path_timing` in `status.json`, each figure a
median, a p90 and its sample count n):

- **Path** (`runs.path`, the day table's `priority` / `post-merge audit` badges and its
  path filter) is fixed when the scheduler starts the run: a live head with
  `heads.priority` set (a mention, a review request, a ticked priority box, a reply under a
  finding, `enqueue`) is priority, every other live head is normal, an audit head is audit.
  It is the split the pool lines rank lanes by. It is recorded on the run because the head
  changes afterwards: a reply re-queues a finished head as priority, and an audit takes over
  a merged head. Runs from before the column were filled from their head, except where the
  head was queued again after they started (unknown, left out). Post-merge audits are left
  out (they only take capacity live review leaves idle, nobody waits on them), and so are
  conversations (replies on a reviewed commit: seconds long, not reviews).
- **Wait to start**: the day table's "Waited" figure, from the head's `queued_at` (or the
  end of the head's previous run, for a retry) to the run's start. The normal path's
  debounce is part of it. Every run that started counts, failed and cancelled ones too:
  they waited just as long before anyone knew how they would end.
- **Review time**: start to finish of completed runs only (a failure ends early).
- **Slot wait in run**: of those completed runs, the time the run only waited for model
  slots (at least one lane in a pool's line, none running), read from the stall credit
  added to `runs.deadline_at` (see below) less the run timeout configured now (so a change
  to `run_timeout_minutes` skews it until the window has passed). It exists since v0.23.0;
  earlier runs waited for their slot before they started, inside their wait to start, and
  are not counted here.

The "longer than usual" mark on an active run (a running step past 1.5× its typical
duration, `progress.estimate`) compares the run with recent reviews of its own tier *and*
path; a path with fewer than five recent reviews of the tier falls back to the tier's
reviews of both paths, and an audit is measured against both. The PR's gate comment uses the
same estimate ([live progress](#live-progress-in-the-gate-comment)). The day view filters
its runs by path.

A failed step of an active run shows its error under the run (collapsed or not) and as the
red pill's tooltip, e.g. a single-stage Phase 1 that failed while Phase 2 is still going.
The page is public and the error text can quote model output about a private PR, upstream
replies, hosts or keys, so the export never carries it: `exporter.public_error` rebuilds a
line from known words only (the lane named at the start of the message, a fixed failure
phrase, attempts and correction turns), e.g. "phase1/general: answer had no JSON object (2
attempts, 2 correction turns)"; anything unrecognised is just "failed". The full text stays
in the step and the events. A lane in a correction turn is listed live as
"general (correction 1)".

## Liveness model

The daemon spawns `reviewsys worker --run-id N` in its own session. The worker
heartbeats every 15 s and checks for cancellation; the reaper fails any run
whose heartbeat is older than 5 min, whose deadline passed, or whose process is
gone, and requeues the head with backoff (`infra` up to 3 attempts, `contract`
twice, `fatal` never; a stale head is no failure at all, see
[above](#final-approval-after-an-iterative-review)). Runs in flight are recounted from the DB every tick. The run
deadline (`run_timeout_minutes`, 360) does not count time a run only waits for model
slots: while at least one of its lanes waits for a slot and none runs, the worker pushes
`runs.deadline_at` out by that stretch (in one-minute slices while it lasts, so a long
wait is never reaped mid-stall; at most two run timeouts in all, so a line that never
moves still ends in a timeout). Lane timeouts start when the lane process starts.

Reviews are not limited by a run count. The owner's rule (2026-10): "instead of limits
for PRs, only limit for models; if we have open model slots, do it. That way we get Muse
out of the way ASAP; and prioritize verify over finder jobs." So every eligible head
starts on the next tick (one run per PR; priority heads first), and each of its lanes
waits for a slot in its model's pool ([below](#parallel-reviewer-lanes-and-model-slots)).
A run whose Phase 1 is on Muse or GLM gets on with it while gpt is busy, instead of
waiting for another run to end. No role moves to another model because its pool is
busy. `[scheduling] max_runs` (default 30, 0 = none) is only a runaway guard on runs in
flight, live and audit together. Audit heads start (up to the audit concurrency) only
when no live head is left waiting.

The `gpt` pool scales with the OpenAI (Codex) accounts that can take work, because the
primary models are limited per ChatGPT account (~3 concurrent streams, weekly
quota), not globally. Each usable account adds `max_concurrent + priority_overflow`
streams (2 + 1; the names are historical, from when they sized the run slots): six
usable accounts give 18. `account_scale_max` can bound the number of accounts counted
(default 0 = all of them). The proxy's account weights do not change the size (weight 0
parks an account). Every 2 min the daemon reads the proxy's `auth-files`
(its record of each credential's cooldowns and `X-Codex-*-Used-Percent` quota
headers; nothing is sent to OpenAI). An account is usable when it is enabled, not
parked, and not cooling down for itself or for the sentinel model: it is spent to
the end. The exception is `account_reserves` in the box's `config.toml`, keyed by account
email (the list lives only on the box, since this repository is public): at
that floor reviewsys *disables the account in the proxy*, so no client eats into
the reserve, and re-enables it once the window that hit the floor has reset. It
alerts on both, and it never re-enables an account an operator disabled. With no
reading, or one older than 20 min,
the `gpt` pool falls back to one unit (3). `reviewsys status` prints the effective
`runs: max N (0 = unlimited); lane pools: gpt N (reason), ...` line.

### Parallel reviewer lanes and model slots

Within a phase the general reviewer and the selected specialists run side by side
(`phase_parallelism` per run: default 0 = every lane of the phase at once; 1 restores
the one-after-another flow). They
never read each other's output, so only the verifier after them waits for all of them;
the phases themselves run in order, except on a `single_stage` tier. Measured 2026-09-23..27 (193 two-phase
reviews, 2–6 reviewers per phase), this cuts a full review from ~65 to a projected
~38 min; a cap of 3 already gets ~95% of that.

A run no longer holds one model session at a time, so every lane (reviewers, verifiers,
triage, selector, repair, conversation) first takes a slot in its model family's
machine-wide pool (`lanepool.py`): an exclusive `flock` on one of N files under
`work/lane-slots`, held while the lane runs and dropped by the kernel if the worker dies.
These pools are the only concurrency limit on reviews. `gpt` lanes get the per-account
stream budget (above); the other families take `lane_pools` (`muse = 8, glm = 6,
gemini = 6` by default, from the measured headroom: Muse 100 RPM per team at ~3.7
req/min per lane, peak 11 in flight with no 429s). A lane waiting for a slot simply
starts later.

Every lane waits in its pool's line: a ticket file per waiter under
`lane-slots/<pool>.queue`, named `rank-run_id-time-pid-thread`. Ranks: 1 priority-run
side lane, 2 live-run side lane, 3 priority-run reviewer, 4 live-run reviewer, 5 audit side
lane, 6 audit reviewer; a side lane is anything that is not a parallel reviewer (verifiers,
triage, selector, repair, conversation). The line is first come, first served by review,
not by lane: priority runs, then live, then audits; within each the older run first; within
a run its side lanes before its reviewers; then arrival. So an older PR's Phase 2 goes ahead
of a newer PR's verify1 (2026-12-08: ranked side lanes first, every new PR's verify1 passed
every older PR's Phase 2 while the gpt pool was short). The head of the line may take any slot its kind allows; the top slot of
a pool with more than one is kept for side lanes, so reviewers never take it. A side lane
with only reviewers ahead of it may take the top slot (and only that one) without being
the head, so a verifier never waits behind a reviewer queue. A ticket left by a dead
worker is pruned by the next waiter. So at the static 2 + 1 budget a Phase-2 run gets two
gpt reviewers at a time; each usable OpenAI account adds three more slots. (Each change of
the line's order or format moves it to a new directory, `<pool>.wait` to `.line` to
`.queue`: workers still on the old code during a deploy keep their own line, since two
orders over one directory can each see the other's ticket at the head and idle the pool;
both generations take the same slot files. The `.queue` line also counts the live tickets
of the old `.line` in its order (and prunes its dead ones): those runs started before the deploy, so they
go first instead of a new run racing them for every free slot.)

One lane failing for good (twice, and on every Phase-1 rung) fails the phase; its
siblings are stopped (`lanes.status = cancelled`) instead of spending quota on an
abandoned phase, their `reason` naming the lane that failed and how ("stopped:
phase1/rust-quality output failed the contract (...)"; "stopped: phase2 failed (...)" for the
Phase-1 lanes of a single-stage run). A failed Phase 1 no longer fails the run: whether a reviewer lane died on
every rung, the gate verifier died twice, or either returned output that breaks the
contract, Phase 1 is dropped and the run goes on with Phase 2 alone, exactly like the
backlog rule (the step that failed, `phase1` or `verify1`, is marked `failed` with
`fell_through`; event `phase1.failed_fallthrough`; review titled "Final validation —
Phase 2 only (Phase 1 failed)"). It still fails the run for a `trivial` tier (no Phase 2),
for an audit (it needs the complete finding set and is retried instead), and for a FATAL
error such as a broken prompt template. A failed Phase 2 fails the run as before. A Phase-1 rung that dies moves the whole run down
the ladder once: lanes still on the dead rung follow when they fail, lanes not yet
started go straight to the new rung. Provenance and finding rows keep role order.

## Alerts (Slack via `openclaw message send`)

Only: a head failed after all retries, watchdog (an eligible head whose PR has no run in
flight + `max_runs` not reached + nothing started for 30 min, or ingest stale/erroring),
daemon start/stop.
Everything else is in `events` and `reviewsys status`.

Degraded mode is a page, not an alert: only a person can add or re-enable an
OpenAI account. Entering it posts to `page_target` (#claw) with `page_mentions`
(pasta) @-mentioned, and copies the operator DM. The page lists every
account as usable, out, or parked for its reserve, with its reset time. At most
one @-mention page goes out per hour: it re-pages hourly until the mode clears,
and if the probe flaps back into the mode within the hour, only the DM hears about
it. When the probe sees the models answer again, the all-clear goes to the same
places without mentions. An undelivered page is retried on the next pass. If an
operator forces the mode on or off, only the DM hears about it.

## Development

Reviewsys runs Claude Code in plan mode with the per-invocation setting
`permissions.disableAutoMode="disable"`. This disables Claude Code's separate
LLM permission-classifier requests for review lanes and doctor probes while
retaining plan mode and ordinary permission rules. Shared Claude settings and
other applications are unaffected.

    make sync    # uv sync --group dev
    make check   # ruff + mypy --strict + pytest

Tests are hermetic: fake `gh` (scripted responses), fake `claude` lanes
(canned JSON), real SQLite in tmp. `tests/golden/final-review.md` is the exact
review body for the reference two-phase run.

## Deploy

    export REVIEWSYS_HOST=user@host    # the production host; there is no default
    deploy/deploy.sh                   # live, latest green main commit
    deploy/deploy.sh v0.14.0           # optional immutable tag/ref rollback
    deploy/deploy.sh main --shadow     # ingest + route only (macOS host only)

Deploys a ref (by default `main`) only when its CI `check` run is green, into
`~/.reviewsys` on `REVIEWSYS_HOST`, and restarts the daemon. The host has no default on
purpose: production has moved before, and a deploy to a retired host starts a second
daemon on a stale database. `REVIEWSYS_SSH_KEY` names an identity file when ssh needs one.
The resolved commit is checked out detached, so each deployment remains
reproducible and can be rolled back to a tag or commit ref.

On a Linux host the daemon is the systemd unit `reviewsys.service` (`Restart=always`,
`KillMode=process`, so running reviews survive a restart). The script restarts it with
`sudo -n systemctl restart` and fails unless the unit's main pid changed. On a macOS host
without a GUI session launchd never supervises the user; the daemon runs detached
(`deploy/start-daemon.sh`) and a one-line cron watchdog (`deploy/reviewsys-watchdog.sh`,
installed by `deploy.sh`) restarts it within a minute if it dies. `~/.reviewsys/mode`
records live/shadow for the watchdog.

## Operations (on the box)

    R="$HOME/.reviewsys/venv/bin/reviewsys --config $HOME/.reviewsys/config.toml"
    $R status [--json]            # queue counts, active runs, CI watches, watchdog verdict
    $R doctor                     # gh, claude, skills, proxy models
    $R enqueue OWNER/REPO N       # priority review of a PR's live head
    $R cancel --run-id N          # cooperative cancel of an active run
    $R retry OWNER/REPO N         # re-queue a PR whose head ended `failed`
    $R rename-repo OLD NEW        # after a GitHub rename: stop the daemon, run this, update the
                                  # skills config (and config.toml where it names the repo), start
                                  # it, `retry` the heads that failed meanwhile
    $R degraded [on|off|auto]     # show / force the stand-in-models mode (see above)
    $R author-lanes [--probe]     # key owners' endpoints for priority lanes (no keys shown)
    $R import-legacy PATH         # one-off: mark legacy queue.json `done` rows as reviewed
    $R ledger backfill [--repo R --number N] [--github]  # replay history into the ledger
    $R ledger reconcile [--repo R --number N]            # policy v12: one-shot, before the flip
    $R ledger show OWNER/REPO N [--history] [--json]     # a PR's issues (and their events)
    $R quality [--since DATE] [--json]                   # review-quality metrics (see above)

Where to look when something is off, in order:

1. `sqlite3 ~/.reviewsys/review.db "select ts,kind,repo,number,run_id,substr(detail,1,160) from events order by id desc limit 40"`
2. `~/.reviewsys/daemon.log` (rotated, 20 MB × 5) and `daemon.stderr.log` (crash output only)
3. `~/.reviewsys/work/runs/run-N/attempts/*/` — `prompt.md`, `stdout.json`, `lane-meta.json`
   (`turns`, `cost_usd`, `subtype`, `session_id`), `transcript.jsonl.gz` and
   `first-request.json.gz` (`zcat`) for every lane of a run; a lane's correction turns in its
   `correction-N/`, the repair lane in `repair/`
4. `~/.reviewsys/watchdog.log` — every restart the cron watchdog performed

Config knobs (`~/.reviewsys/config.toml`, restart the daemon after editing):
`max_runs` (safety cap on runs in flight, live + audit; 0 = none),
`max_concurrent` / `priority_overflow` (their sum is the `gpt` lane streams per usable
OpenAI account), `account_scale_max` (accounts counted: 0 = every usable one, 1 = no
scaling), `account_reserves`,
`page_target` / `page_mentions` (`[identity]`, degraded-mode pages), `debounce_minutes`,
`phase_parallelism` (reviewer lanes per phase per run, 0 = all), `lane_pools` (lanes in flight per
model family across all runs; `gpt` always follows the per-account budget),
`lane_timeout_minutes` (wall-clock bound per lane), `lane_budget_usd` (runaway
guard passed as `claude --max-budget-usd`; it is the CLI's list-price estimate,
not real spend, so keep it well above a normal $3–10 lane). `[lanes] deny_exec` (see
[Reviews are static](#reviews-are-static-lanes-never-build)), `[lanes] correction_turns`
(default 2, 0..5; see [Output contract](#output-contract-normalization-correction-turns-repair)),
`[lanes] claude_config_dir` (the Claude Code config dir lanes keep their sessions in; every
reviewsys process exports it as `CLAUDE_CONFIG_DIR`, so the session cleanup, gc and `doctor` look
where the lanes write. It must match a launcher that forces its own: the box's
`~/.openclaw/bin/claude` sets `~/.claude-proxy`, so the box config sets that; unset = inherited,
else `~/.claude`).

`[ci] enabled` / `interval_seconds` / `watch_hours` / `ignore_checks` (see
[CI after the verdict](#ci-after-the-verdict)).

`[retention] artifact_days` (0 = keep run artifacts forever, the default: they are the
only per-lane record for later analysis; with lane transcripts a few hundred MB a day),
`[retention] event_days` (0 = keep the `events` table forever, the default: thread outcomes
and verdict updates exist nowhere else; a positive value makes `gc` delete older events;
handled inbox rows are still pruned after 30 days),
`worktree_budget_gb` (run worktrees and shared sister checkouts together),
`min_free_gb` (an hourly alert while the work volume has less free, default 20; 0 = never).
`[context] sister_owners`, `sister_max_repos` (0 = no sister checkouts),
`sister_budget_minutes` (see [Review context](#review-context-sister-repos-and-base-drift)).
`[deferral] file_owners` / `file_repos` (where the bot may file a deferral's tracking
issue) and `tracking_required_since` (see
[the conversation lane](#replies-on-an-already-reviewed-commit-the-conversation-lane)). The
grandfathering of older deferrals reads `thread.answered` events from before that instant,
so a positive `[retention] event_days` can let one of them flip back to standing.

Never edit code under `~/.reviewsys/src` on the box; deploy a tag.

`config.toml` wins over the skills repo's `config.json` for any key it defines, so a
slot change made only in the skills repo has no effect on the box. `doctor` prints the
effective `review slots` line (`runs: max N ...; lane pools: ...`) for exactly this
reason. Do not run `reviewsys tick` while the daemon is live -- it refuses, because two
schedulers could start the same head twice; `tick --no-spawn` never schedules and is
safe any time.

### Notes after the legacy cutover (2026-09)

- Legacy reviews were imported with `import-legacy`, so a later push on a PR
  legacy already reviewed is classified `new_push`. Prior *findings* were not
  imported: the first reviewsys round on such a PR is prompted as a first round,
  but `dedupe.find_duplicate` still matches existing inline comments by the
  byte-compatible `finding_hash` marker, so nothing is re-posted.
- The legacy pipeline (`review-dispatcher`, `review_watcher.py`,
  `review-bot-cron`, `review_status_updater.py`, `reviews/queue.json`) is
  decommissioned. Do not restart or repair it.
