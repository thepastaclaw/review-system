"""Finding and verifier output contracts, plus byte-compatible identity hashes.

`finding_hash` and `finding_dedupe_key` MUST stay byte-identical to the legacy
implementation: they are embedded in HTML markers on already-posted GitHub
comments and drive cross-round deduplication.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any

from .models import FailKind, ReviewError

SEVERITIES = ("blocking", "suggestion", "nitpick")
# Review models sometimes use CodeRabbit/GitHub-style priority labels.  Accept only the
# conventional P0-P3 aliases and map them to our three published severity levels; unknown
# labels remain contract errors so malformed output is still caught.
SEVERITY_ALIASES = {"p0": "blocking", "p1": "blocking", "p2": "suggestion", "p3": "nitpick"}
CATEGORIES = (
    "bug",
    "security",
    "logic",
    "performance",
    "style",
    "naming",
    "docs",
    "test-coverage",
    "architecture",
    "general",
    "backport-prereq",
)
# a missing or weaker test never blocks on its own (dashpay/dash#8269: a blocker asked for a
# test that accepts a malformed block under assumevalid to prove a performance commit skips
# the signature check); a defect in the untested code is reported as that defect instead.
# Spellings a model writes for the category; the stored category (part of the hash) is kept.
NEVER_BLOCKING_CATEGORIES = frozenset(
    {"test-coverage", "test_coverage", "test coverage", "tests", "test", "testing", "coverage"}
)
# DISPUTED only restates a settled dispute (`converse.DISPUTED`); the orchestrator decides one
REVALIDATION_STATUSES = (
    "STILL_VALID",
    "FIXED",
    "OUTDATED",
    "INTENTIONALLY_DEFERRED",
    "WITHDRAWN",
    "DISPUTED",
)
# Shortest abbreviation of a commit sha (git's default) or a finding hash that the output
# normalization below will expand to the one full value it names.
MIN_SHA_PREFIX = 7
# `considered_dismissed[]` in a reviewer's output is optional context for the verifier and the
# audits, so it is cut down rather than rejected
DISMISSED_KEYS = ("area", "concern", "why_dismissed")
MAX_DISMISSED = 30
MAX_DISMISSED_CHARS = 400

_NORMALIZE_RE = re.compile(r"[^\w\s]|_")
_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*\})\s*```", re.S)
_HEX_RE = re.compile(r"[0-9a-f]+")
_STATUS_SEP_RE = re.compile(r"[\s\-]+")


def finding_hash(file: str, category: str, title: str) -> str:
    """SHA-256 of '{file}:{category}:{title}', truncated to 12 hex chars. Legacy-compatible."""
    raw = f"{file}:{category}:{title.lower().strip()}"
    return hashlib.sha256(raw.encode()).hexdigest()[:12]


def normalize_finding_text(text: str | None) -> str:
    if text is None:
        return ""
    return " ".join(_NORMALIZE_RE.sub(" ", str(text).lower()).split())


def finding_dedupe_key(file: str, category: str, title: str, body: str) -> str:
    """Stable hash over normalized file/category/title/body, 16 hex chars. Legacy-compatible."""
    norm = "|".join(
        [
            (file or "").lower().strip(),
            (category or "general").lower().strip(),
            normalize_finding_text(title),
            normalize_finding_text(body),
        ]
    )
    return hashlib.sha256(norm.encode()).hexdigest()[:16]


# an impact is one sentence, repeated in the inline comment, the body and the agent prompt
MAX_IMPACT_CHARS = 400


def clean_impact(value: Any) -> str | None:
    """A finding's `impact` as one line of at most MAX_IMPACT_CHARS (a longer one is cut at a
    word boundary and ends in an ellipsis), or None when it is missing, empty or not text."""
    if not isinstance(value, str):
        return None
    text = " ".join(value.split())
    if len(text) > MAX_IMPACT_CHARS:
        cut = text[: MAX_IMPACT_CHARS - 1]
        if text[len(cut)] != " " and " " in cut:
            cut = cut.rsplit(" ", 1)[0]
        text = cut.rstrip(" ,;:.") + "…"
    return text or None


@dataclass(slots=True)
class Finding:
    file: str
    title: str
    body: str
    severity: str = "nitpick"
    category: str = "general"
    line_start: int | None = None
    line_end: int | None = None
    confidence: float | None = None
    suggestion: str | None = None
    source: str = "unknown"
    prior_hash: str | None = None  # finding_hash carried from a prior round (STILL_VALID)
    root_id: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)
    # policy v12: the harness-assigned id of the finder candidate (`p2-general-3`), or of the
    # first member of the verifier group it was composed from; never a model's
    candidate_id: str | None = None
    # one sentence: who hits the problem, when, and what they see or lose; optional (older
    # outputs and models that omit it), never part of the hash or the dedupe key
    impact: str | None = None

    @property
    def hash(self) -> str:
        return finding_hash(self.file, self.category, self.title)

    @property
    def dedupe_key(self) -> str:
        return finding_dedupe_key(self.file, self.category, self.title, self.body)

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "file": self.file,
            "title": self.title,
            "body": self.body,
            "severity": self.severity,
            "category": self.category,
            "line_start": self.line_start,
            "line_end": self.line_end,
            "confidence": self.confidence,
            "suggestion": self.suggestion,
            "source": self.source,
        }
        if self.prior_hash:
            d["finding_hash"] = self.prior_hash
        if self.root_id:
            d["root_id"] = self.root_id
        if self.candidate_id:
            d["candidate_id"] = self.candidate_id
        if self.impact:
            d["impact"] = self.impact
        d.update(self.extra)
        return d

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, source: str | None = None) -> Finding:
        if not isinstance(raw, dict):
            raise ReviewError(FailKind.CONTRACT, f"finding is not an object: {type(raw).__name__}")
        title = str(raw.get("title") or "").strip()
        file = str(raw.get("file") or "").strip()
        if not title:
            raise ReviewError(FailKind.CONTRACT, "finding has no title")
        sev = str(raw.get("severity") or "nitpick").strip().lower()
        sev = SEVERITY_ALIASES.get(sev, sev)
        if sev not in SEVERITIES:
            raise ReviewError(FailKind.CONTRACT, f"finding {title!r} has invalid severity {sev!r}")
        cat = str(raw.get("category") or "general").strip().lower() or "general"
        ls, le = raw.get("line_start"), raw.get("line_end")
        ls = int(ls) if isinstance(ls, int | float) and not isinstance(ls, bool) else None
        le = int(le) if isinstance(le, int | float) and not isinstance(le, bool) else ls
        conf = raw.get("confidence")
        conf = float(conf) if isinstance(conf, int | float) and not isinstance(conf, bool) else None
        sugg = raw.get("suggestion")
        known = {
            "file",
            "title",
            "body",
            "severity",
            "category",
            "line_start",
            "line_end",
            "confidence",
            "suggestion",
            "source",
            "finding_hash",
            "root_id",
            "impact",
        }
        extra = {k: v for k, v in raw.items() if k not in known}
        # a hash or nothing: the marker is looked up in sets of hashes downstream
        if not isinstance(extra.get("reintroduced_finding_hash", ""), str):
            del extra["reintroduced_finding_hash"]
        return cls(
            file=file,
            title=title,
            body=str(raw.get("body") or "").strip(),
            severity=sev,
            category=cat,
            line_start=ls,
            line_end=le,
            confidence=conf,
            suggestion=str(sugg) if isinstance(sugg, str) and sugg.strip() else None,
            source=source or str(raw.get("source") or "unknown"),
            prior_hash=str(raw["finding_hash"]) if raw.get("finding_hash") else None,
            root_id=str(raw["root_id"]) if raw.get("root_id") else None,
            extra=extra,
            impact=clean_impact(raw.get("impact")),
        )


@dataclass(slots=True)
class ReviewerOutput:
    summary: str
    findings: list[Finding]
    out_of_scope: list[dict[str, Any]]
    review_phase: str
    head_sha: str
    prior_reconciliation: list[dict[str, Any]]
    raw: dict[str, Any]  # the output as the verifier is shown it: normalized (see `normalized`)
    # what `normalize_reviewer_output` fixed deterministically, e.g. "review_phase 'final' ->
    # 'preliminary'"; the worker records each non-empty list as a `lane.output_normalized` event
    normalized: list[str] = field(default_factory=list)
    # what the lane looked at and decided was fine (`considered_dismissed[]`); optional,
    # cleaned by `clean_considered_dismissed`, shown to the verifier, never published
    considered_dismissed: list[dict[str, str]] = field(default_factory=list)


@dataclass(slots=True)
class VerifierOutput:
    summary: str
    review_action: str
    findings: list[Finding]
    dropped: list[dict[str, Any]]
    out_of_scope: list[dict[str, Any]]
    coderabbit_reactions: list[dict[str, Any]]
    prerequisite_adjudications: list[dict[str, Any]]
    adjudication_complete: bool
    review_phase: str
    raw: dict[str, Any]
    # the verifier's own `prior_finding_reconciliation` rows: it is the canonical source of
    # truth, so its status and reason for a prior finding outrank any reviewer lane's
    prior_reconciliation: list[dict[str, Any]] = field(default_factory=list)
    normalized: list[str] = field(default_factory=list)  # as ReviewerOutput.normalized
    # policy v12 (verifier contract "v12"), all empty under v11:
    # the ledger's standing issues from earlier rounds, carried (never re-posted): they count
    # toward the verdict, the gate and the body's "Still open from earlier rounds"
    carried: list[Finding] = field(default_factory=list)
    # later-round non-blocking findings collapsed into "Also noticed" (`late_nonblocking` note)
    noted: list[Finding] = field(default_factory=list)
    # policy v11 later rounds (late.py): new non-blocking findings on code unchanged since the
    # previous final review, listed once in the body as optional follow-ups, never posted inline
    followups: list[Finding] = field(default_factory=list)
    # the code rules' account of this answer (`rules.Outcome`): matches, corroborations
    rules: Any = None

    @property
    def blocker_count(self) -> int:
        return sum(1 for f in (*self.findings, *self.carried) if f.severity == "blocking")


def parse_json_object(text: str) -> dict[str, Any]:
    """Parse the model's stdout as one JSON object, tolerating fences and prose around it."""
    text = text.strip()
    if not text:
        raise ReviewError(FailKind.CONTRACT, "empty model output")
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            return obj
    except json.JSONDecodeError:
        pass
    m = _FENCE_RE.search(text)
    if m:
        try:
            obj = json.loads(m.group(1))
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
    start, end = text.find("{"), text.rfind("}")
    if start >= 0 and end > start:
        try:
            obj = json.loads(text[start : end + 1])
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
    raise ReviewError(FailKind.CONTRACT, f"model output is not a JSON object: {text[:160]!r}")


# ---- deterministic output normalization ----
#
# `review_phase` and `head_sha` are echo fields: the worker tells the lane both and checks
# that they come back. A reviewer that did its job but wrote `"review_phase": "final"` (or
# left both out, as a Gemini lane did on run 2883 after 28 minutes of good work) used to fail
# the whole phase; and the context-free repair model, which never saw either value, got them
# wrong in 44% of repaired outputs (2026-09-26..10-01: 'complete', 'planning', '', head_sha cut
# to 8-14 hex). So both are set to what the worker knows, with a note, never silently. The one
# thing still rejected is a head_sha naming another commit: that lane may have reviewed the
# wrong code. Prior-finding hashes get the same treatment where exactly one prior hash fits.
#
# Policy v12 goes one step further (`stamp_echo`): lanes are not asked for the echo fields at
# all, so the harness pre-fills them before the normalization above runs. A missing one is
# expected and goes unnoted, and so does any `review_phase` or a non-sha `head_sha` ("HEAD",
# "<sha>") a lane volunteers. A volunteered value that looks like a sha is still checked as
# above, since it says which code the lane read.


def _expand(value: str, full: set[str]) -> str | None:
    """The one value of `full` that `value` names: itself, a prefix of it (at least
    MIN_SHA_PREFIX hex chars), or an over-long copy with it as the prefix. None when it names
    none or more than one (an ambiguous prefix is never guessed)."""
    v = value.strip().lower()
    lowered = {f.lower(): f for f in full}
    if v in lowered:
        return lowered[v]
    if not _HEX_RE.fullmatch(v):
        return None
    hits = {
        f
        for low, f in lowered.items()
        if (len(v) >= MIN_SHA_PREFIX and low.startswith(v)) or v.startswith(low)
    }
    return hits.pop() if len(hits) == 1 else None


def _status_spelling(status: str) -> str:
    """A reconciliation status written another way (`still valid`, `Still-Valid`, `FIXED.`)
    as its REVALIDATION_STATUSES spelling; anything else unchanged. Only spelling: a word from
    another vocabulary (the verifier's REFUTED, INTENTIONAL_EXCLUSION) is a judgment call left
    to the lane's correction turn."""
    canon = _STATUS_SEP_RE.sub("_", status.strip().strip(".,;:!").upper())
    return canon if canon in REVALIDATION_STATUSES else status


def _normalize_phase(out: dict[str, Any], expected: str, notes: list[str]) -> None:
    got = out.get("review_phase")
    if got == expected:
        return
    shown = "missing" if got in (None, "") else repr(got)
    notes.append(f"review_phase {shown} -> {expected!r}")
    out["review_phase"] = expected


def _normalize_head(out: dict[str, Any], head_sha: str, notes: list[str]) -> None:
    got = out.get("head_sha")
    if got == head_sha:
        return
    text = str(got or "").strip().lower()
    if not text:
        notes.append("head_sha missing -> assigned head")
    elif len(text) <= len(head_sha) and _expand(text, {head_sha}) is not None:
        notes.append(f"head_sha {got!r} -> {head_sha}")
    else:
        raise ReviewError(
            FailKind.CONTRACT,
            f"reviewer output head_sha={text[:16]!r} is not the assigned head {head_sha[:12]!r}",
        )
    out["head_sha"] = head_sha


def _full_hash(item: Any, prior: set[str], notes: list[str], label: str) -> Any:
    """`item` (a reconciliation row or finding) as a copy carrying the one prior hash its
    `finding_hash` names, noted; anything else unchanged."""
    if not isinstance(item, dict):
        return item
    item = dict(item)
    h = str(item.get("finding_hash") or "")
    full = _expand(h, prior) if h else None
    if full is not None and full != h:
        notes.append(f"{label} hash {h!r} -> {full!r}")
        item["finding_hash"] = full
    return item


def _normalize_prior_hashes(out: dict[str, Any], prior: set[str], notes: list[str]) -> None:
    """Reconciliation rows and carried findings whose `finding_hash` names exactly one prior
    hash get that hash; reconciliation statuses get their canonical spelling. A row's
    `dispute_answered` is dropped: it is an input fact from the bot's own record of what it
    posted, and a lane that echoes or invents it would tell the verifier, which is shown the
    reviewers' rows, that a dispute was answered when it never was."""
    recon = out.get("prior_finding_reconciliation")
    if isinstance(recon, list):
        rows = [_full_hash(row, prior, notes, "reconciliation") for row in recon]
        for row in rows:
            if isinstance(row, dict) and row.pop("dispute_answered", None) is not None:
                notes.append(
                    f"reconciliation {row.get('finding_hash')!r}: dispute_answered dropped"
                )
            st = row.get("status") if isinstance(row, dict) else None
            if isinstance(st, str) and (canon := _status_spelling(st)) != st:
                notes.append(f"reconciliation status {st!r} -> {canon!r}")
                row["status"] = canon
        out["prior_finding_reconciliation"] = rows
    findings = out.get("findings")
    if isinstance(findings, list):
        out["findings"] = [_full_hash(f, prior, notes, "carried finding") for f in findings]


def _prefill_echo(out: dict[str, Any], expected_phase: str, head_sha: str) -> None:
    """Policy v12: the harness's echo values, written over whatever a lane that was never
    asked for them put there, except a `head_sha` that looks like a commit (left for
    `_normalize_head` to check). `head_sha` "" for a verifier, which has none."""
    out["review_phase"] = expected_phase
    if not head_sha:
        return
    got = str(out.get("head_sha") or "").strip().lower()
    if len(got) < MIN_SHA_PREFIX or not _HEX_RE.fullmatch(got):
        out["head_sha"] = head_sha


def normalize_reviewer_output(
    raw: dict[str, Any],
    *,
    expected_phase: str,
    head_sha: str,
    prior_hashes: set[str],
    stamp_echo: bool = False,
) -> tuple[dict[str, Any], list[str]]:
    """A copy of `raw` with the echo fields and unambiguous prior-hash slips fixed, and one
    note per fix (`stamp_echo`: the echo fields pre-filled first, see above). Raises
    (CONTRACT) only for a head_sha that names another commit."""
    out = dict(raw)
    notes: list[str] = []
    if stamp_echo:
        _prefill_echo(out, expected_phase, head_sha)
    _normalize_phase(out, expected_phase, notes)
    _normalize_head(out, head_sha, notes)
    if prior_hashes:
        _normalize_prior_hashes(out, prior_hashes, notes)
    return out, notes


def _reconciliation_problems(
    recon: list[Any],
    findings: list[Finding],
    prior_hashes: set[str],
    settled_hashes: set[str],
) -> list[str]:
    """Every way the reconciliation breaks the contract, not just the first, so a correction
    turn can fix them all at once."""
    problems: list[str] = []
    seen: dict[str, str] = {}
    for row in recon:
        if not isinstance(row, dict):
            problems.append("a reconciliation row is not an object")
            continue
        h, st = str(row.get("finding_hash") or ""), str(row.get("status") or "")
        if h not in prior_hashes:
            problems.append(f"bad reconciliation row hash={h!r} status={st!r}: not a prior hash")
        elif h in seen:
            problems.append(f"bad reconciliation row hash={h!r} status={st!r}: hash repeated")
        elif st not in REVALIDATION_STATUSES:
            problems.append(f"bad reconciliation row hash={h!r} status={st!r}: unknown status")
        else:
            seen[h] = st
    missing = prior_hashes - set(seen)
    if missing:
        problems.append(f"reconciliation missing prior hashes: {sorted(missing)}")
    carried = {f.prior_hash for f in findings if f.prior_hash}
    still_valid = {h for h, st in seen.items() if st == "STILL_VALID"}
    if carried != still_valid:
        problems.append(
            f"STILL_VALID set {sorted(still_valid)} != carried findings {sorted(carried)}"
        )
    disputed = {h for h, st in seen.items() if st == "DISPUTED"}
    problems.extend(_settled_finding_problems(findings, settled_hashes, still_valid, disputed))
    return problems


def _settled_finding_problems(
    findings: list[Finding],
    settled_hashes: set[str],
    still_valid: set[str],
    disputed: set[str],
) -> list[str]:
    problems: list[str] = []
    unsettled_disputed = disputed - settled_hashes
    if unsettled_disputed:
        problems.append(
            "DISPUTED is only for a prior finding already settled as disputed: "
            + ", ".join(sorted(unsettled_disputed))
        )
    settled_still_valid = settled_hashes & still_valid
    if settled_still_valid:
        problems.append(
            "settled prior findings cannot be STILL_VALID: "
            + ", ".join(sorted(settled_still_valid))
        )
    revived = {
        h
        for f in findings
        for h in settled_hashes & {f.hash, f.prior_hash or f.hash}
        if f.extra.get("reintroduced_finding_hash") != h
    }
    if revived:
        problems.append(
            "settled prior findings need reintroduced_finding_hash and new evidence: "
            + ", ".join(sorted(revived))
        )
    return problems


def clean_considered_dismissed(value: Any) -> list[dict[str, str]]:
    """The `considered_dismissed` entries a reviewer gave, tolerantly: non-object entries are
    dropped, at most MAX_DISMISSED are kept, and each of the three string fields is cut to
    MAX_DISMISSED_CHARS. Anything but a list is an empty list; it never fails a lane."""
    if not isinstance(value, list):
        return []
    rows = [r for r in value if isinstance(r, dict)][:MAX_DISMISSED]
    return [
        {k: str(r.get(k) or "").strip()[:MAX_DISMISSED_CHARS] for k in DISMISSED_KEYS} for r in rows
    ]


def parse_reviewer_output(
    raw: dict[str, Any],
    *,
    expected_phase: str,
    head_sha: str,
    source: str,
    prior_hashes: set[str],
    stamp_echo: bool = False,
    settled_hashes: set[str] | None = None,
) -> ReviewerOutput:
    raw, notes = normalize_reviewer_output(
        raw,
        expected_phase=expected_phase,
        head_sha=head_sha,
        prior_hashes=prior_hashes,
        stamp_echo=stamp_echo,
    )
    findings_raw = raw.get("findings")
    if not isinstance(findings_raw, list):
        raise ReviewError(FailKind.CONTRACT, "reviewer output: findings must be a list")
    findings = [Finding.from_dict(f, source=source) for f in findings_raw]
    recon = raw.get("prior_finding_reconciliation") or []
    if not isinstance(recon, list):
        raise ReviewError(FailKind.CONTRACT, "prior_finding_reconciliation must be a list")
    if prior_hashes:
        problems = _reconciliation_problems(recon, findings, prior_hashes, settled_hashes or set())
        if problems:
            raise ReviewError(FailKind.CONTRACT, "; ".join(problems))
    oos = raw.get("out_of_scope_findings") or []
    dismissed = clean_considered_dismissed(raw.get("considered_dismissed"))
    if "considered_dismissed" in raw:
        # the verifier is shown `raw`, so it gets the cleaned list
        raw = {**raw, "considered_dismissed": dismissed}
    return ReviewerOutput(
        summary=str(raw.get("summary") or "").strip(),
        findings=findings,
        out_of_scope=[o for o in oos if isinstance(o, dict)] if isinstance(oos, list) else [],
        review_phase=expected_phase,
        head_sha=head_sha,
        prior_reconciliation=[r for r in recon if isinstance(r, dict)],
        raw=raw,
        normalized=notes,
        considered_dismissed=dismissed,
    )


def capped_severity(category: str, severity: str) -> str:
    """`severity`, with a blocking finding of a NEVER_BLOCKING_CATEGORIES category lowered to
    a suggestion."""
    if severity == "blocking" and category.strip().lower() in NEVER_BLOCKING_CATEGORIES:
        return "suggestion"
    return severity


def _cap_never_blocking(findings: list[Finding], notes: list[str]) -> None:
    for f in findings:
        sev = capped_severity(f.category, f.severity)
        if sev != f.severity:
            notes.append(f"{f.category} finding {f.title!r} {f.severity} -> {sev}")
            f.severity = sev


def parse_verifier_output(
    raw: dict[str, Any],
    *,
    expected_phase: str,
    expected_coderabbit_ids: list[int],
    prior_hashes: set[str] | None = None,
    stamp_echo: bool = False,
    settled_hashes: set[str] | None = None,
) -> VerifierOutput:
    """`review_phase` is an echo field here too (the prompt states it, nothing reads it back),
    so it is normalized like a reviewer's (stamped under policy v12); prior hashes in the
    verifier's own reconciliation rows are expanded the same way (they decide the thread
    answers), never validated."""
    raw = dict(raw)
    notes: list[str] = []
    if stamp_echo:
        _prefill_echo(raw, expected_phase, "")
    _normalize_phase(raw, expected_phase, notes)
    if prior_hashes:
        _normalize_prior_hashes(raw, prior_hashes, notes)
    if raw.get("adjudication_complete") is not True:
        raise ReviewError(FailKind.CONTRACT, "verifier: adjudication_complete must be true")
    adj = raw.get("prerequisite_adjudications")
    if not isinstance(adj, list):
        raise ReviewError(FailKind.CONTRACT, "verifier: prerequisite_adjudications must be a list")
    if "@coderabbitai review" in json.dumps(raw).lower():
        raise ReviewError(
            FailKind.CONTRACT, "verifier output contains a forbidden CodeRabbit retrigger"
        )
    findings_raw = raw.get("findings")
    if not isinstance(findings_raw, list):
        raise ReviewError(FailKind.CONTRACT, "verifier: findings must be a list")
    findings = [Finding.from_dict(f) for f in findings_raw]
    _cap_never_blocking(findings, notes)
    # only the settled identities (and DISPUTED, a settled status only) are checked: the
    # verifier's reconciliation stays unvalidated otherwise (`worker._reconciliation` fills
    # in what it leaves out)
    rows = [r for r in raw.get("prior_finding_reconciliation") or [] if isinstance(r, dict)]
    still_valid = {str(r.get("finding_hash")) for r in rows if r.get("status") == "STILL_VALID"}
    disputed = {str(r.get("finding_hash")) for r in rows if r.get("status") == "DISPUTED"}
    problems = _settled_finding_problems(findings, settled_hashes or set(), still_valid, disputed)
    if problems:
        raise ReviewError(FailKind.CONTRACT, "; ".join(problems))
    reactions = raw.get("coderabbit_reactions")
    if not isinstance(reactions, list):
        raise ReviewError(FailKind.CONTRACT, "verifier: coderabbit_reactions must be a list")
    by_id: dict[int, dict[str, Any]] = {}
    for r in reactions:
        if not isinstance(r, dict) or r.get("comment_id") is None:
            raise ReviewError(FailKind.CONTRACT, "coderabbit reaction without comment_id")
        cid = int(r["comment_id"])
        if cid in by_id:
            raise ReviewError(FailKind.CONTRACT, f"duplicate coderabbit reaction {cid}")
        if r.get("action") not in {"agree", "disagree", "extend"}:
            raise ReviewError(FailKind.CONTRACT, f"invalid coderabbit action {r.get('action')!r}")
        if r["action"] in {"disagree", "extend"} and not str(r.get("reply") or "").strip():
            raise ReviewError(
                FailKind.CONTRACT, f"coderabbit {r['action']} on {cid} requires a reply"
            )
        by_id[cid] = r
    if set(by_id) != set(expected_coderabbit_ids):
        raise ReviewError(
            FailKind.CONTRACT,
            f"coderabbit reactions cover {sorted(by_id)}, expected {sorted(expected_coderabbit_ids)}",
        )
    action = str(raw.get("review_action") or "COMMENT").upper()
    return VerifierOutput(
        summary=str(raw.get("summary") or "").strip(),
        review_action=action,
        findings=findings,
        dropped=[d for d in (raw.get("dropped_findings") or []) if isinstance(d, dict)],
        out_of_scope=[o for o in (raw.get("out_of_scope_findings") or []) if isinstance(o, dict)],
        coderabbit_reactions=list(by_id.values()),
        prerequisite_adjudications=[a for a in adj if isinstance(a, dict)],
        adjudication_complete=True,
        review_phase=expected_phase,
        raw=raw,
        prior_reconciliation=[
            r
            for r in (raw.get("prior_finding_reconciliation") or [])
            if isinstance(r, dict) and r.get("finding_hash") and r.get("status")
        ],
        normalized=notes,
    )
