"""Shared fixtures: temp config + skills dir, in-memory-ish SQLite, fake gh and fake claude lanes."""

from __future__ import annotations

import dataclasses
import json
import re
import subprocess
import urllib.parse
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from reviewsys import config as cfg_mod
from reviewsys import db as db_mod
from reviewsys import lane as lane_module
from reviewsys.gh import Gh
from reviewsys.lane import LaneResult, LaneSpec
from reviewsys.notify import Notifier

SKILLS_CONFIG = {
    "version": 2,
    "repos": [
        {"owner": "dashpay", "name": "platform", "skill_path": "skills/platform/", "enabled": True},
        {
            "owner": "dashpay",
            "name": "grovedb",
            "skill_path": "skills/grovedb/",
            "enabled": False,
            "disabled_reason": "ban",
        },
    ],
    "settings": {
        "max_concurrent_reviews": 2,
        "priority_review_overflow_slots": 1,
        "agent_timeout_minutes": 180,
        "comment_budget": 10,
        "selector_model": "gpt-5.6-terra",
        "debounce_minutes": 30,
    },
    "review_model_policy": {
        "name": "glm-tiered-astra-final-v3",
        "version": 3,
        "fingerprint": "3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f",
        "phase2_enabled": True,
        "phase1": {
            "reviewer": {"agent": "phase1-reviewer", "model": "glm-5.3-flash", "reasoning": "max"},
            "verifier": {"agent": "sol-verifier", "model": "gpt-5.6-sol", "reasoning": "high"},
        },
        "phase2": {
            "reviewer": {"agent": "phase2-reviewer", "model": "gpt-6-astra", "reasoning": "high"},
            "verifier": {"agent": "astra-verifier", "model": "gpt-6-astra", "reasoning": "high"},
        },
        "triage": {
            "agent": "triage",
            "model": "gpt-6-astra",
            "reasoning": "low",
            "fallback_tier": "normal",
            "tiers": {
                "trivial": {"phase1": "high", "phase2": None},
                "low": {"phase1": "high", "phase2": "medium"},
                "normal": {"phase1": "max", "phase2": "high"},
                "critical": {"phase1": "max", "phase2": "xhigh"},
            },
        },
    },
    "specialists": [
        {
            "id": "security-auditor",
            "prompt": "prompts/security-auditor.md",
            "repos": ["dashpay/platform"],
            "description": "security",
        },
        {
            "id": "always-on",
            "prompt": "prompts/always-on.md",
            "repos": ["dashpay/platform"],
            "description": "always",
            "always_run": True,
        },
    ],
}

REVIEW_AGENT_MD = """# Code Review Agent for {repo}
{project_skill}
{review_skill}
PR #{pr_number}: {pr_title}
{pr_description}
base={base_branch} head={head_sha}
{incremental_context}
{incremental_instructions}
"""
VERIFIER_MD = """# Verifier
{review_skill}
PR #{pr_number} in {repo} head {head_sha}
Claude:
{claude_findings}
Codex:
{codex_findings}
CR:
{coderabbit_findings}
budget {comment_budget}
"""


# policy v12 templates (prompts/v12/): minimal, every slot the harness fills
V12_TEMPLATES = {
    "finder": "# Finder: {lane_title}\n{repo} #{pr_number} {pr_title}\n{pr_description}\n"
    "base={base_branch} head={head_sha} range={coverage_from}\n{project_skill}\n{review_skill}\n"
    "## Method\n{method}\n## Context\n{context}\n",
    "general": "General method for {repo}: scan, removed code, callers.",
    "security-auditor": "Security method.",
    "always-on": "Always-on method.",
    "verifier": "# Verify+match {repo} #{pr_number} head {head_sha}\n{phase_note}\n"
    "## Candidates\n{candidates}\n## CodeRabbit\n{coderabbit}\n## Ledger\n{ledger}\n{context}\n",
    "thread": "# Threads {repo} #{pr_number} at {head_sha}\n{mode_note}\nverdict {standing_verdict}\n"
    "{issues}\n{linked_commits}\n{discussion}\n",
}


@pytest.fixture
def skills_dir(tmp_path: Path) -> Path:
    d = tmp_path / "skills"
    (d / "prompts").mkdir(parents=True)
    (d / "skills" / "platform").mkdir(parents=True)
    (d / "config.json").write_text(json.dumps(SKILLS_CONFIG))
    (d / "prompts" / "review-agent.md").write_text(REVIEW_AGENT_MD)
    (d / "prompts" / "verifier-agent.md").write_text(VERIFIER_MD)
    (d / "prompts" / "security-auditor.md").write_text(
        REVIEW_AGENT_MD.replace("Code Review Agent", "Security Auditor")
    )
    (d / "prompts" / "always-on.md").write_text(
        REVIEW_AGENT_MD.replace("Code Review Agent", "Always On")
    )
    (d / "skills" / "platform" / "project.md").write_text("PROJECT SKILL")
    (d / "skills" / "platform" / "review.md").write_text("REVIEW SKILL")
    (d / "prompts" / "v12").mkdir()
    for name, text in V12_TEMPLATES.items():
        (d / "prompts" / "v12" / f"{name}.md").write_text(text)
    return d


@pytest.fixture
def cfg(tmp_path: Path, skills_dir: Path) -> cfg_mod.Config:
    toml = (
        cfg_mod.DEFAULT_TOML.replace(
            'db = "~/.reviewsys/review.db"', f'db = "{tmp_path}/review.db"'
        )
        .replace('work = "~/.reviewsys/work"', f'work = "{tmp_path}/work"')
        .replace('skills = "~/Projects/skills"', f'skills = "{skills_dir}"')
        .replace('claude = "~/.openclaw/bin/claude"', '"claude" = "/nonexistent/claude"')
    )
    p = tmp_path / "config.toml"
    p.write_text(toml)
    # ageing (scheduler.age_heads) off: tests queue heads long in the past; its own tests
    # turn it on. The disk alert likewise: it would read the real volume
    return dataclasses.replace(cfg_mod.load(p), priority_after_hours=0, min_free_gb=0)


@pytest.fixture
def conn(cfg: cfg_mod.Config):
    c = db_mod.connect(cfg.db_path)
    yield c
    c.close()


class _GhFailure(Exception):
    """Raised inside FakeGh dispatch to simulate a non-zero gh exit."""


class FakeGh(Gh):
    """Scripted gh: `routes` maps a (method, endpoint-prefix) or graphql opname to a response or callable."""

    def __init__(self) -> None:
        super().__init__("gh", runner=self._runner)
        self.calls: list[list[str]] = []
        self.dismissals: list[tuple[str, str]] = []
        self.dismiss_error = ""
        self.routes: dict[str, Any] = {}
        self.posted_reviews: list[dict[str, Any]] = []
        self.submitted_reviews: list[dict[str, Any]] = []
        self.pending_reviews: dict[str, dict[str, Any]] = {}
        self.deleted_pending_reviews: list[str] = []
        self.standalone_replies: list[dict[str, Any]] = []
        self.gate_bodies: list[str] = []
        self.replies: list[dict[str, Any]] = []
        self.reactions: list[dict[str, Any]] = []
        self.open_prs: dict[str, list[dict[str, Any]]] = {}
        self.notifications: list[dict[str, Any]] = []
        self.inline: list[dict[str, Any]] = []
        self.issue_comments: list[dict[str, Any]] = []
        self.threads: list[dict[str, Any]] = []
        self.labels: list[str] = []  # current PR labels
        self.label_calls: list[tuple[str, str]] = []  # (method, label) mutations
        self.labels_defined = True  # False: repo has no pastaclaw:* labels -> the add 404s
        self.pr: dict[str, Any] = {
            "title": "T",
            "body": "B",
            "base": {"ref": "develop"},
            "head": {"sha": "a" * 40},
            "user": {"login": "someone"},
            "state": "open",
            "draft": False,
            "html_url": "https://x",
            "merged": False,
        }
        self.diff = "diff --git a/f.rs b/f.rs\n+++ b/f.rs\n@@ -1,3 +10,5 @@\n+x\n"
        self.files = [{"filename": "f.rs"}]
        self.fail_next: list[str] = []
        # False: the bot lacks write access, so resolveReviewThread is refused (dashpay/dash)
        self.can_resolve = True
        self.comment_edits: list[tuple[int, str]] = []  # (comment id, new body) via PATCH
        self.review_edits: list[tuple[int, str]] = []  # (review id, new body) via PUT
        self.open_issues: list[dict[str, Any]] = []  # what `gh issue list` finds
        self.closed_issues: list[dict[str, Any]] = []  # ... with `--state closed` or `all`
        self.created_issues: list[dict[str, Any]] = []  # `gh issue create` calls
        self.issue_create_error = ""  # set: `gh issue create` fails with this message

    def _runner(
        self, argv: Sequence[str], stdin: str | None, timeout: int
    ) -> subprocess.CompletedProcess[str]:
        args = list(argv)[1:]
        self.calls.append(args)
        if self.fail_next:
            msg = self.fail_next.pop(0)
            return subprocess.CompletedProcess(args, 1, "", msg)
        try:
            out = self._dispatch(args, stdin)
        except _GhFailure as exc:
            return subprocess.CompletedProcess(args, 1, "", str(exc))
        return subprocess.CompletedProcess(
            args, 0, out if isinstance(out, str) else json.dumps(out), ""
        )

    def _labels(self, ep: str, method: str, body: dict[str, Any] | None) -> Any:
        if method == "GET":
            return [{"name": n} for n in self.labels]
        if method == "DELETE":
            name = urllib.parse.unquote(ep.rsplit("/labels/", 1)[1])
            self.label_calls.append(("DELETE", name))
            if name not in self.labels:  # what GitHub answers for a label not on the issue
                raise _GhFailure("gh: Label does not exist (HTTP 404)")
            self.labels = [n for n in self.labels if n != name]
            return {}
        if method == "POST":
            for name in (body or {})["labels"]:  # GitHub auto-creates missing labels here
                self.label_calls.append(("POST", name))
                if name not in self.labels:
                    self.labels.append(name)
            return [{"name": n} for n in self.labels]
        raise AssertionError(f"unrouted label call {method} {ep}")

    def _dispatch(self, args: list[str], stdin: str | None) -> Any:
        if args[:2] == ["pr", "diff"]:
            return self.diff
        if args[:2] == ["issue", "list"]:
            state = args[args.index("--state") + 1] if "--state" in args else "open"
            opened = [{"state": "OPEN", **i} for i in self.open_issues]
            closed = [{"state": "CLOSED", **i} for i in self.closed_issues]
            return {"open": opened, "closed": closed, "all": opened + closed}[state]
        if args[:2] == ["issue", "create"]:
            if self.issue_create_error:
                raise _GhFailure(self.issue_create_error)
            repo, n = args[args.index("-R") + 1], 9000 + len(self.created_issues)
            title = args[args.index("--title") + 1]
            self.created_issues.append({"repo": repo, "title": title, "body": stdin, "number": n})
            return f"https://github.com/{repo}/issues/{n}\n"
        if args[:2] == ["api", "graphql"]:
            if "--input" in args and stdin:
                payload = json.loads(stdin)
                q = str(payload.get("query") or "")
                gql_vars = payload.get("variables") or {}
            else:
                q = next(a for a in args if a.startswith("query="))
                gql_vars = {}
            if "states: [PENDING]" in q:
                return {
                    "data": {
                        "repository": {
                            "pullRequest": {
                                "id": "PR_1",
                                "reviews": {"nodes": [{"id": pid} for pid in self.pending_reviews]},
                            }
                        }
                    }
                }
            if "addPullRequestReview(" in q:
                inp = gql_vars.get("input") or {}
                pid = f"PRR_pending_{len(self.pending_reviews) + len(self.submitted_reviews) + 1}"
                self.pending_reviews[pid] = {
                    "commit_id": inp.get("commitOID", ""),
                    "comments": [
                        {
                            "path": t["path"],
                            "line": t["line"],
                            "side": t.get("side", "RIGHT"),
                            "body": t["body"],
                            **(
                                {"start_line": t["startLine"], "start_side": t["startSide"]}
                                if "startLine" in t
                                else {}
                            ),
                        }
                        for t in (inp.get("threads") or [])
                    ],
                    "replies": [],
                }
                return {
                    "data": {
                        "addPullRequestReview": {
                            "pullRequestReview": {"id": pid, "state": "PENDING"}
                        }
                    }
                }
            if "addPullRequestReviewThread(" in q:
                inp = gql_vars.get("input") or {}
                pid = str(inp.get("pullRequestReviewId") or "")
                if pid not in self.pending_reviews:
                    raise _GhFailure(f"unknown pending review {pid}")
                t = {
                    "path": inp["path"],
                    "line": inp["line"],
                    "side": inp.get("side", "RIGHT"),
                    "body": inp["body"],
                    **(
                        {"start_line": inp["startLine"], "start_side": inp["startSide"]}
                        if "startLine" in inp
                        else {}
                    ),
                }
                self.pending_reviews[pid]["comments"].append(t)
                return {"data": {"addPullRequestReviewThread": {"thread": {"id": "PRRT_new"}}}}
            if "addPullRequestReviewThreadReply(" in q:
                inp = gql_vars.get("input") or {}
                pid = str(inp.get("pullRequestReviewId") or "")
                if pid not in self.pending_reviews:
                    raise _GhFailure(f"unknown pending review {pid}")
                self.pending_reviews[pid]["replies"].append(
                    {"thread_id": inp["pullRequestReviewThreadId"], "body": inp["body"]}
                )
                return {
                    "data": {"addPullRequestReviewThreadReply": {"comment": {"id": "PRRC_reply"}}}
                }
            if "submitPullRequestReview(" in q:
                inp = gql_vars.get("input") or {}
                pid = str(inp.get("pullRequestReviewId") or "")
                if pid not in self.pending_reviews:
                    raise _GhFailure(f"unknown pending review {pid}")
                pending = self.pending_reviews.pop(pid)
                body_text = str(inp.get("body") or "")
                rid = (
                    5000 + len(self.posted_reviews)
                    if body_text
                    else 9000 + len(self.submitted_reviews)
                )
                event_name = str(inp["event"])
                states = {"REQUEST_CHANGES": "CHANGES_REQUESTED", "APPROVE": "APPROVED"}
                record = {
                    "id": rid,
                    "commit_id": pending["commit_id"],
                    "event": event_name,
                    "body": body_text,
                    "comments": pending["comments"],
                    "replies": pending["replies"],
                }
                self.submitted_reviews.append(record)
                for rep in pending["replies"]:
                    self.replies.append({"body": rep["body"]})
                if body_text:
                    self.posted_reviews.append(
                        {
                            "id": rid,
                            "commit_id": pending["commit_id"],
                            "body": body_text,
                            "event": event_name,
                            "comments": pending["comments"],
                        }
                    )
                return {
                    "data": {
                        "submitPullRequestReview": {
                            "pullRequestReview": {
                                "id": f"PRR_{rid}",
                                "fullDatabaseId": str(rid),
                                "url": f"https://github.com/r/pull/1#pullrequestreview-{rid}",
                                "state": states.get(event_name, "COMMENTED"),
                            }
                        }
                    }
                }
            if "deletePullRequestReview(" in q:
                inp = gql_vars.get("input") or {}
                pid = str(inp.get("pullRequestReviewId") or "")
                self.pending_reviews.pop(pid, None)
                self.deleted_pending_reviews.append(pid)
                return {"data": {"deletePullRequestReview": {"pullRequestReview": {"id": pid}}}}
            if "pullRequests(" in q:
                name = next(a for a in args if a.startswith("name=")).split("=", 1)[1]
                owner = next(a for a in args if a.startswith("owner=")).split("=", 1)[1]
                return {
                    "data": {
                        "repository": {
                            "pullRequests": {
                                "pageInfo": {"hasNextPage": False},
                                "nodes": self.open_prs.get(f"{owner}/{name}", []),
                            }
                        }
                    }
                }
            if "reviewThreads(" in q:
                return {
                    "data": {
                        "repository": {
                            "pullRequest": {
                                "reviewThreads": {
                                    "pageInfo": {"hasNextPage": False},
                                    "nodes": self.threads,
                                }
                            }
                        }
                    }
                }
            if "resolveReviewThread" in q:
                if not self.can_resolve:
                    raise _GhFailure(
                        "gh: thepastaclaw does not have the correct permissions to execute `ResolveReviewThread`"
                    )
                return {
                    "data": {"resolveReviewThread": {"thread": {"id": "t", "isResolved": True}}}
                }
            if "dismissPullRequestReview" in q:
                if self.dismiss_error:
                    raise _GhFailure(self.dismiss_error)
                node = next(a for a in args if a.startswith("id=")).split("=", 1)[1]
                message = next(a for a in args if a.startswith("message=")).split("=", 1)[1]
                self.dismissals.append((node, message))
                return {"data": {"dismissPullRequestReview": {"pullRequestReview": {"id": node}}}}
            if "updatePullRequestReview" in q:
                node = next(a for a in args if a.startswith("id=")).split("=", 1)[1]
                new_body = next(a for a in args if a.startswith("body=")).split("=", 1)[1]
                rid = int(node.removeprefix("PRR_"))
                self.review_edits.append((rid, new_body))
                for r in self.posted_reviews:
                    if r["id"] == rid:
                        r["body"] = new_body
                return {"data": {"updatePullRequestReview": {"pullRequestReview": {"id": node}}}}
            if "userContentEdits" in q and "graphql:userContentEdits" in self.routes:
                return {"data": self.routes["graphql:userContentEdits"]}
            if "node(id:" in q:
                return {
                    "data": {
                        "node": {
                            "pullRequestReviewThread": {
                                "id": "t",
                                "isResolved": False,
                                "comments": {"nodes": []},
                            }
                        }
                    }
                }
            return {"data": {}}
        if args[0] == "api":
            ep = args[1]
            method = args[args.index("--method") + 1] if "--method" in args else "GET"
            body = json.loads(stdin) if stdin else None
            if "/issues/comments/" in ep and method == "PATCH":
                new_body = (body or {})["body"]
                self.gate_bodies.append(new_body)
                route = self.routes.get(ep)
                if isinstance(route, dict):
                    self.routes[ep] = {**route, "body": new_body}
                return {"id": 77}
            if ep in self.routes:
                return self.routes[ep]
            if "/issues/" in ep and "/labels" in ep:
                return self._labels(ep, method, body)
            if "/labels/" in ep and method == "GET":  # repo label definition lookup
                if not self.labels_defined:
                    raise _GhFailure("HTTP 404: Not Found")
                return {"name": urllib.parse.unquote(ep.rsplit("/labels/", 1)[1])}
            if "/check-runs" in ep:
                return {"check_runs": []}
            if ep.startswith("repos/") and "/commits/" in ep and "/status" in ep:
                return {"state": "success", "statuses": []}
            if ep.startswith("/notifications"):
                return self.notifications
            if ep == "user":
                return {"login": "thepastaclaw"}
            if ep == "rate_limit":
                return {"resources": {"core": {"remaining": 5000}}}
            if "/pulls/" in ep and ep.endswith("/reviews") and method == "POST":
                rid = 5000 + len(self.posted_reviews)
                record = {"id": rid, **(body or {})}
                self.posted_reviews.append(record)
                self.submitted_reviews.append(record)
                return {
                    "id": rid,
                    "html_url": f"https://github.com/r/pull/1#pullrequestreview-{rid}",
                }
            if "/pulls/" in ep and "/reviews/" in ep and method == "PUT":
                # what dashpay/dash answers the bot for its own review: use the mutation
                raise _GhFailure("gh: Not Found (HTTP 404)")
            if "/pulls/" in ep and "/reviews" in ep:
                states = {"REQUEST_CHANGES": "CHANGES_REQUESTED", "APPROVE": "APPROVED"}
                return [
                    {
                        "id": r["id"],
                        "node_id": f"PRR_{r['id']}",
                        "user": {"login": "thepastaclaw"},
                        "body": r.get("body", ""),
                        "state": r.get("state") or states.get(r.get("event", ""), "COMMENTED"),
                    }
                    for r in self.posted_reviews
                ]
            if "/pulls/" in ep and "/comments/" in ep and ep.endswith("/replies"):
                self.replies.append(body or {})
                self.standalone_replies.append(body or {})
                return {"id": 1}
            if "/pulls/comments/" in ep and method == "PATCH":
                cid = int(ep.rsplit("/", 1)[1])
                new_body = (body or {})["body"]
                self.comment_edits.append((cid, new_body))
                for t in self.threads:
                    for c in t["comments"]["nodes"]:
                        if c["databaseId"] == cid:
                            c["body"] = new_body
                return {"id": cid}
            if "/pulls/comments/" in ep and ep.endswith("/reactions"):
                self.reactions.append(body or {})
                return {"id": 1}
            if "/pulls/" in ep and "/comments" in ep:
                return self.inline
            if "/pulls/" in ep and "/files" in ep:
                return self.files
            if "/issues/" in ep and ep.endswith("/comments") and method == "POST":
                self.gate_bodies.append((body or {})["body"])
                self.issue_comments.append(
                    {
                        "id": 77,
                        "user": {"login": "thepastaclaw"},
                        "body": (body or {})["body"],
                        "_issue": ep.split("/comments")[0],  # posted ones stay on their PR
                    }
                )
                return {"id": 77}
            if "/issues/" in ep and "/comments" in ep:
                issue = ep.split("/comments")[0]
                return [c for c in self.issue_comments if c.get("_issue", issue) == issue]
            if "/pulls/" in ep:
                return self.pr
            if ep.startswith("https://api.github.com/") or (
                ep.startswith("repos/") and "/comments/" in ep
            ):
                return self.routes.get(ep, {"body": "", "user": {"login": "x"}})
        raise AssertionError(f"unrouted gh call: {args}")


@pytest.fixture(autouse=True)
def _lane_sandbox_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Lanes here are fakes; whether this host could apply the real sandbox (it cannot from
    inside another one) must not decide test outcomes. test_static_lanes covers the probe."""
    monkeypatch.setattr(lane_module, "sandbox_problem", lambda profile: "")


@pytest.fixture(autouse=True)
def _claude_config_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Lane session cleanup (lane.forget_session, gc) looks under the Claude Code config dir:
    never the developer's own ~/.claude in tests."""
    d = tmp_path / "claude-config"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(d))
    return d


@pytest.fixture
def gh() -> FakeGh:
    return FakeGh()


class FakeLanes:
    """Canned model outputs keyed by role for reviewer lanes and by phase for verifiers."""

    def __init__(self, head_sha: str) -> None:
        self.head = head_sha
        self.calls: list[LaneSpec] = []
        self.reviewer: dict[str, Any] = {}
        self.verifier: dict[str, Any] = {}
        self.selector: Any = {"selected": ["security-auditor"], "reasoning": "rust crypto"}
        self.triage: Any = {"tier": "normal", "reasoning": "ordinary change"}
        self.conversation: Any = {"threads": []}
        self.ci_check: Any = {"related": "yes", "reason": "the failing test covers f.rs"}
        # the late confirmation lane: title -> verdict ("blocking" by default), or a callable
        # (reported briefs) -> answer
        self.confirm: dict[str, str] | Callable[[list[dict[str, Any]]], Any] = {}
        # the step-back lane: an answer, or a callable (raised briefs) -> answer; None says
        # the rounds are converging
        self.stepback: Any = None
        self.broken_once: set[str] = set()
        self.timeout_roles: set[str] = set()
        self.dead_models: set[str] = set()  # every lane on these models exits 1
        self.dead_stderr = "API Error: 429 rate limited"  # what a dead lane says
        # policy v12 lanes, recognised by their prompts' output sections:
        # finder lanes: role -> {"summary", "candidates"}, a list of candidates, or a callable
        # returning either
        self.candidates: dict[str, Any] = {}
        # verify+match: (phase label, candidate briefs, prompt) -> answer; default confirms
        # every candidate as its own new group. Labels: verify1, verify2, confirm
        self.verify12: Callable[[str, list[dict[str, Any]], str], dict[str, Any]] | None = None
        # thread lane: finding_hash -> {"status", "reply"}; default STILL_VALID / NO_REPLY
        self.thread_out: dict[str, dict[str, Any]] = {}
        self.v12_calls: list[tuple[str, str, list[str]]] = []  # (kind, label, ids)
        self._v12_sessions: dict[str, str] = {}  # session -> the v12 prompt it answered

    def prep_output(self) -> Any:
        """The prep lane answers both: `triage` and `selector` set each half; a non-dict one
        becomes an invalid half (a string tier, a non-list selection), both non-dicts no JSON."""
        t, s = self.triage, self.selector
        if not isinstance(t, dict) and not isinstance(s, dict):
            return f"{t} {s}"
        out: dict[str, Any] = {}
        if isinstance(t, dict):
            out.update(tier=t.get("tier"), tier_reasoning=t.get("reasoning"))
        else:
            out["tier"] = t
        if isinstance(s, dict):
            out.update(selected=s.get("selected"), selection_reasoning=s.get("reasoning"))
        else:
            out["selected"] = s
        return out

    def v12_output(self, spec: LaneSpec) -> Any:
        """A policy v12 lane's answer, or None for any other lane. A correction turn in a v12
        lane's session is answered as its first turn was (the fake does not learn)."""
        p = spec.prompt
        if spec.resume and spec.session_id in self._v12_sessions:
            p = self._v12_sessions[spec.session_id]
        elif spec.session_id:
            self._v12_sessions[spec.session_id] = p
        if "## Output: candidates" in p:
            out = self.candidates.get(spec.role, self.candidates.get("default", []))
            out = out() if callable(out) else out
            out = {"summary": "ok", "candidates": out} if isinstance(out, list) else out
            self.v12_calls.append(("finder", spec.role, []))
            return out
        if "## Output: verified groups" in p:
            m = re.search(r"```json candidates\n(.*?)\n```", p, re.S)
            cands = json.loads(m.group(1)) if m else []
            label = (
                "verify1"
                if "gate verification" in p
                else "confirm"
                if "second, independent pass" in p
                else "verify2"
            )
            self.v12_calls.append(("verify", label, [c["id"] for c in cands]))
            if self.verify12 is not None:
                return self.verify12(label, cands, p)
            return confirm_all(cands)
        if "## Output: thread outcomes" in p:
            m = re.search(r"```json issues\n(.*?)\n```", p, re.S)
            hashes = [i["finding_hash"] for i in json.loads(m.group(1))] if m else []
            self.v12_calls.append(("thread", spec.role, hashes))
            return {
                "threads": [
                    {
                        "finding_hash": h,
                        **{"status": "STILL_VALID", "reply": "NO_REPLY"},
                        **self.thread_out.get(h, {}),
                    }
                    for h in hashes
                ]
            }
        return None

    def __call__(self, spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        self.calls.append(spec)
        artifact_dir.mkdir(parents=True, exist_ok=True)
        if spec.role in self.timeout_roles:
            return LaneResult(exit_code=None, stdout="", stderr="", duration_s=1, timed_out=True)
        if spec.model in self.dead_models:
            return LaneResult(exit_code=1, stdout="", stderr=self.dead_stderr, duration_s=1)
        v12 = self.v12_output(spec)
        if v12 is not None:
            out = v12
        elif spec.role == "selector":
            out = self.selector
        elif spec.role == "triage":
            out = self.triage
        elif spec.role == "prep":
            out = self.prep_output()
        elif spec.role == "conversation":
            out = self.conversation
        elif spec.role == "ci_check":
            out = self.ci_check
        elif spec.role == "confirm":
            m = re.search(r"```json reported\n(.*?)\n```", spec.prompt, re.S)
            reported = json.loads(m.group(1)) if m else []
            if callable(self.confirm):
                out = self.confirm(reported)
            else:
                verdicts = self.confirm
                out = {
                    "decisions": [
                        {
                            "id": r["id"],
                            "verdict": verdicts.get(r["title"], "blocking"),
                            "failure": "a reachable failure",
                            "reason": "read the code",
                        }
                        for r in reported
                    ]
                }
        elif spec.role == "stepback":
            m = re.search(r"```json raised\n(.*?)\n```", spec.prompt, re.S)
            briefs = json.loads(m.group(1)) if m else []
            out = self.stepback(briefs) if callable(self.stepback) else self.stepback
            if out is None:
                out = {
                    "diagnosis": "converging",
                    "themes": [],
                    "recommendation": {"kind": "continue_normal", "text": ""},
                    "decision_made": "yes",
                }
        elif spec.role == "repair":
            # the broken payload is the original JSON with its closing brace removed
            out = json.loads(spec.prompt.split("Do not add fences.\n\n", 1)[1] + "}")
        elif spec.role == "verifier":
            # a correction turn (`spec.resume`) is told the phase it must echo
            prelim = ("must be `preliminary`", '`review_phase` is exactly "preliminary"')
            phase = "preliminary" if any(p in spec.prompt for p in prelim) else "final"
            out = self.verifier.get(phase) or self.verifier["default"]
            out = {**out, "review_phase": phase}
        else:
            prelim = ("set to `preliminary`", '`review_phase` is exactly "preliminary"')
            phase = "preliminary" if any(p in spec.prompt for p in prelim) else "final"
            base = self.reviewer.get(spec.role) or self.reviewer["default"]
            out = {**base, "review_phase": phase, "head_sha": self.head}
        text = json.dumps(out)
        if spec.role in self.broken_once:
            self.broken_once.discard(spec.role)
            text = text[:-1]  # truncated JSON: unrecoverable by the tolerant parser
        return LaneResult(
            exit_code=0,
            stdout=json.dumps(
                {"result": text, "usage": {"input_tokens": 100, "output_tokens": 10}}
            ),
            stderr="",
            duration_s=1,
            tokens_in=100,
            tokens_out=10,
            result_text=text,
        )


def group(c: dict[str, Any], **kw: Any) -> dict[str, Any]:
    """A verify+match group confirming candidate brief `c` as new, overridable."""
    return {
        "members": [c["id"]],
        "match": "new",
        "verdict": "CONFIRMED",
        "evidence": f"{c['file']}:{c.get('line_start')} shows it",
        "severity": c["severity"],
        "title": c["title"],
        "body": c.get("body") or "body",
        **kw,
    }


def confirm_all(cands: list[dict[str, Any]]) -> dict[str, Any]:
    return {"summary": "Verified.", "groups": [group(c) for c in cands]}


@pytest.fixture
def lanes() -> FakeLanes:
    return FakeLanes("a" * 40)


class FakeNotifier(Notifier):
    def __init__(self, cfg: cfg_mod.Config) -> None:
        super().__init__(
            cfg, runner=lambda argv: subprocess.CompletedProcess(list(argv), 0, "", "")
        )


@pytest.fixture
def notifier(cfg: cfg_mod.Config) -> FakeNotifier:
    return FakeNotifier(cfg)


@pytest.fixture(autouse=True)
def _fast_lane_slots(monkeypatch):
    """A lane waiting for a pool slot re-checks every second in production; tests would
    spend most of their time asleep."""
    from reviewsys import lanepool

    monkeypatch.setattr(lanepool, "POLL_SECONDS", 0.005)


@pytest.fixture
def binary_diff_gh(tmp_path: Path) -> Gh:
    """Real subprocess boundary: Git may print a small binary blob as a text hunk."""
    import sys

    diff = (
        "diff --git a/f.rs b/f.rs\n"
        "--- a/f.rs\n+++ b/f.rs\n@@ -1,3 +10,5 @@\n+café 東京 🦀\n"
        "diff --git a/key-hash.bin b/key-hash.bin\n"
        "new file mode 100644\n--- /dev/null\n+++ b/key-hash.bin\n@@ -0,0 +1 @@\n"
    ).encode() + (
        b"+Dc\xa1\xa9\x94\xd5\x04\x0ei\xc0\x90\xb6\x98]z\xf2\x95\xbf\xd1\x1a\n"
        b"\\ No newline at end of file\n"
        b"diff --git a/proof.bin b/proof.bin\n"
        b"Binary files /dev/null and b/proof.bin differ\n"
    )
    script = tmp_path / "gh-binary-diff"
    script.write_text(f"#!{sys.executable}\nimport sys\nsys.stdout.buffer.write({diff!r})\n")
    script.chmod(0o755)
    return Gh(str(script))


# ---- policy v12 tests (tests/v12_support.py) ----


@pytest.fixture
def wide_diff(gh: FakeGh) -> None:
    """Every line the v12 tests anchor on in f.rs is in the PR's diff, so findings post inline
    (`pytestmark = pytest.mark.usefixtures("wide_diff")`)."""
    gh.diff = "diff --git a/f.rs b/f.rs\n+++ b/f.rs\n@@ -1,3 +1,60 @@\n+x\n"


@pytest.fixture
def git(monkeypatch: pytest.MonkeyPatch) -> Any:
    """`worker._lines_changed` and `_map_lines` answered by `v12_support.Git` (a sha-aware fake
    history)."""
    from reviewsys import worker
    from tests.v12_support import Git

    g = Git()
    monkeypatch.setattr(worker, "_lines_changed", g)
    monkeypatch.setattr(worker, "_map_lines", g.map)
    return g


@pytest.fixture
def v12(cfg: cfg_mod.Config, skills_dir: Path) -> cfg_mod.Config:
    """The fixture config under the policy v12 pipeline (`v12_support.V12`)."""
    from tests.v12_support import v12_cfg

    return v12_cfg(cfg, skills_dir)


@pytest.fixture(autouse=True)
def _no_live_shadow(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The status export reads the live shadow's database when there is one: never the
    developer's ~/.reviewsys-shadow in tests."""
    monkeypatch.setenv("REVIEWSYS_SHADOW_ROOT", str(tmp_path / "no-shadow"))
