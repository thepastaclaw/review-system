"""Per-author priority lanes: a key owner's own OpenAI/Codex endpoint runs the GPT lanes of a
priority review (the gate comment's box ticked) of a PR authored by one of the owner's GitHub
logins. Every other lane and every other review stays on the shared pool.

Owners live in host-only files, one TOML file per owner under `[author_lanes] dir`
(`~/.reviewsys/author-lanes`), never in config.toml or the repository. The directory must be
0700 and each file 0600, or nothing in it is used. The file's name is the owner's name. Two
kinds, `responses` (the default) and `cliproxy`:

    # ~/.reviewsys/author-lanes/lklimek.toml: the owner's own Responses-API endpoint
    logins = ["lklimek", "Claudius-Maginificent"]   # PR authors whose priority reviews use it
    base_url = "https://sub2api.manago.cloud/v1"     # default https://api.openai.com/v1
    model_catalog_url = "https://sub2api.manago.cloud/v1/models"   # optional, for --probe
    wire_api = "responses"                          # the only wire API supported
    requires_openai_auth = false                    # no ChatGPT login: the bearer token is it
    bearer_token = "..."                            # the secret
    [headers]                                       # optional, sent on every request
    x-openai-actor-authorization = "local-image-extension"
    [models]                                        # optional: policy model -> upstream model
    "gpt-6.2-sol" = "gpt-6.2-sol"

    # a credential that lives in a CLIProxyAPI instead
    kind = "cliproxy"
    base_url = "http://127.0.0.1:8329"              # the proxy's Anthropic endpoint
    api_key = "..."                                 # its client key
    model_prefix = "lklimek"                        # the credential's prefix

`responses`: Claude Code speaks the Anthropic Messages API only, so a Responses endpoint is
reached through the author relay, a CLIProxyAPI on the production host (`[author_lanes]
relay_url`, client key in `relay_key_file`). `reviewsys author-lanes --sync-relay` writes its
config (`relay_config`) from the owner files: one Codex API-key entry per owner, `prefix:
<owner>`, `base-url` the owner's, whose `Authorization` and extra headers are copied from the
request (`$X-Reviewsys-Owner-Authorization`, `$X-Reviewsys-Hdr-<name>-Authorization`). The
relay stores no token or header value: each lane sends them, from its environment, on every
request. The transport names all contain "authorization", which CLIProxyAPI masks in its logs.

`cliproxy`: CLIProxyAPI binds no client key to particular accounts; it routes by model prefix
(a credential's `prefix: lklimek` takes `lklimek/gpt-6.2-sol`), so `model_prefix` names the
owner's credentials. Without `force-model-prefix: true` unprefixed requests may use a prefixed
credential too, so an owner's credential belongs on a proxy the shared pool does not use.

Keys reach a lane only through its environment (`ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN`,
`ANTHROPIC_CUSTOM_HEADERS`), with `REVIEWSYS_AUTHOR_LANE=1` telling a launcher that sets its
own endpoint to keep these. They are never in the spec's repr, the lane's argv, the database,
the events or the status export, and the lane's output files have them cut out.

An owner lane that fails (the key is refused or out of quota, the endpoint is down, the
launcher rejects it) reruns at once on the shared pool, and the owner is left alone for
`cooldown_minutes` (kv `author_lanes.down:<owner>`), so the rest of the run and other runs go
straight to the shared pool. Its lanes take slots in a pool of their own (`author-<owner>`,
`[scheduling] lane_pools` or POOL_SLOTS), never the shared gpt pool's. The run records the
owner and its lane and fallback counts (`runs.own_key_*`), shown on the dashboard.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .db import event, fmt_ts, kv_get, kv_set, now, now_dt, parse_ts, tx
from .lane import (
    BASE_LANE_ENV,
    CLAUDE_SETTINGS,
    CUSTOM_HEADERS,
    LaneResult,
    LaneSpec,
    _extract_result,
    redact,
)

if TYPE_CHECKING:
    from .config import AuthorLanesConfig, Config
    from .lane import LaneRunner

log = logging.getLogger(__name__)

KINDS = ("responses", "cliproxy")
WIRE_APIS = ("responses",)
DEFAULT_BASE_URL = "https://api.openai.com/v1"
POOL_PREFIX = "author-"
POOL_SLOTS = 3
# how often a GPT lane waiting in the shared line asks whether it may move to the owner
REROUTE_SECONDS = 5.0
MARKER_ENV = "REVIEWSYS_AUTHOR_LANE"
# what a lane sends the relay, which copies it upstream; "authorization" in every name makes
# CLIProxyAPI mask the value in any log it writes
OWNER_AUTH_HEADER = "X-Reviewsys-Owner-Authorization"
HEADER_TRANSPORT = "X-Reviewsys-Hdr-{}-Authorization"
# extra headers an owner may not set: the relay owns these
RESERVED_HEADERS = frozenset(
    {"authorization", "host", "content-length", "content-type", "transfer-encoding", "connection"}
)
_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,39}$")
_HEADER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{0,63}$")
RELAY_PLACEHOLDER_KEY = "reviewsys-owner-key-arrives-per-request"
DOWN_KEY = "author_lanes.down:"
# where an owner attempt's files go when its lane reruns on the shared pool in the same dir
OWN_ATTEMPT_DIR = "own-key-attempt"
PROBE_TIMEOUT_S = 180
# Claude Code retries an API error 10 times with backoff (minutes for a refused key); an owner
# lane has the shared pool behind it, so it gives up after a few and falls back
MAX_RETRIES = "3"
# Claude Code's result subtypes for a lane that hit its own limits, not an endpoint failure
MODEL_LIMITS = ("error_max_turns", "error_max_budget_usd")


def transport_header(name: str) -> str:
    return HEADER_TRANSPORT.format(name)


@dataclass(frozen=True, slots=True)
class Owner:
    name: str
    logins: frozenset[str]  # lower case
    kind: str
    base_url: str  # responses: the upstream; cliproxy: the proxy Claude Code talks to
    model_prefix: str
    path: Path
    api_key: str = field(repr=False)  # responses: the bearer token; cliproxy: the client key
    relay_url: str = ""  # responses: where lanes send it
    relay_key: str = field(default="", repr=False)  # responses: the relay's client key
    headers: tuple[tuple[str, str], ...] = field(default=(), repr=False)
    models: tuple[tuple[str, str], ...] = ()  # policy model -> upstream model
    model_catalog_url: str = ""
    wire_api: str = "responses"
    requires_openai_auth: bool = False

    @property
    def pool(self) -> str:
        return f"{POOL_PREFIX}{self.name}"

    @property
    def secrets(self) -> tuple[str, ...]:
        values = (self.api_key, self.relay_key, *(v for _, v in self.headers))
        return tuple(dict.fromkeys(x for x in values if x))

    def model(self, model: str) -> str:
        return f"{self.model_prefix}/{model}" if self.model_prefix else model

    def env(self) -> tuple[tuple[str, str], ...]:
        if self.kind == "cliproxy":
            url, key, headers = self.base_url, self.api_key, []
        else:
            url, key = self.relay_url, self.relay_key
            headers = [f"{OWNER_AUTH_HEADER}: Bearer {self.api_key}"]
            headers += [f"{transport_header(k)}: {v}" for k, v in self.headers]
        pairs = [
            (MARKER_ENV, "1"),
            ("ANTHROPIC_BASE_URL", url),
            ("ANTHROPIC_API_KEY", key),
            ("ANTHROPIC_AUTH_TOKEN", key),
            ("CLAUDE_CODE_MAX_RETRIES", MAX_RETRIES),
        ]
        if headers:
            pairs.append((CUSTOM_HEADERS, "\n".join(headers)))
        return tuple(pairs)

    def upstream_headers(self) -> dict[str, str]:
        """What the upstream gets on every request (the catalog read sends the same)."""
        return {"Authorization": f"Bearer {self.api_key}", **dict(self.headers)}

    def describe(self) -> str:
        """One line with no secret in it (header names, never their values)."""
        logins = ", ".join(sorted(self.logins))
        if self.kind == "cliproxy":
            prefix = f", model prefix {self.model_prefix}" if self.model_prefix else ""
            return f"{self.name}: cliproxy at {self.base_url}{prefix}; PRs by {logins}"
        extra = f", headers {', '.join(k for k, _ in self.headers)}" if self.headers else ""
        return (
            f"{self.name}: {self.wire_api} API at {self.base_url} via the relay as "
            f"{self.model_prefix}/*{extra}; PRs by {logins}"
        )


@dataclass(frozen=True, slots=True)
class Owners:
    owners: tuple[Owner, ...] = ()
    problems: tuple[str, ...] = ()  # never quote a file's contents

    def for_author(self, author: str) -> Owner | None:
        login = author.strip().lower()
        if not login:
            return None
        return next((o for o in self.owners if login in o.logins), None)


def _private(st: os.stat_result) -> bool:
    return not st.st_mode & (stat.S_IRWXG | stat.S_IRWXO)


def _url(data: dict[str, Any], key: str, default: str = "") -> str:
    value = data.get(key, default)
    if not isinstance(value, str) or not value.startswith(("http://", "https://")):
        raise ValueError(f"{key} must be an http(s) URL")
    if "@" in urllib.parse.urlsplit(value).netloc:
        raise ValueError(f"{key} must not carry credentials; use bearer_token or headers")
    return value.rstrip("/")


def _secret(data: dict[str, Any], *keys: str) -> str:
    for key in keys:
        value = data.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    raise ValueError(f"{keys[0]} is missing")


def _str_table(data: dict[str, Any], key: str) -> dict[str, str]:
    table = data.get(key, {})
    if not isinstance(table, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in table.items()
    ):
        raise ValueError(f"{key} must be a table of strings")
    return dict(table)


def _parse(path: Path, name: str, data: dict[str, Any], relay: tuple[str, str]) -> Owner:
    if not _NAME.match(name):
        raise ValueError("the file name must be a lower-case owner name (a-z, 0-9, -, _)")
    logins = data.get("logins")
    if not isinstance(logins, list) or not logins or not all(isinstance(x, str) for x in logins):
        raise ValueError("logins must be a non-empty list of GitHub logins")
    kind = data.get("kind", "responses")
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {', '.join(KINDS)}")
    logins_set = frozenset(x.strip().lower() for x in logins if x.strip())
    if kind == "cliproxy":
        prefix = data.get("model_prefix", "")
        if not isinstance(prefix, str) or "/" in prefix or any(c.isspace() for c in prefix):
            raise ValueError("model_prefix must be one word")
        return Owner(
            name=name,
            logins=logins_set,
            kind=kind,
            base_url=_url(data, "base_url"),
            model_prefix=prefix.strip(),
            path=path,
            api_key=_secret(data, "api_key"),
        )
    wire = data.get("wire_api", "responses")
    if wire not in WIRE_APIS:
        raise ValueError(f"wire_api must be one of {', '.join(WIRE_APIS)}")
    auth = data.get("requires_openai_auth", False)
    if not isinstance(auth, bool):
        raise ValueError("requires_openai_auth must be true or false")
    headers = _str_table(data, "headers")
    for k, v in headers.items():
        if not _HEADER.match(k) or k.lower() in RESERVED_HEADERS:
            raise ValueError(f"header {k!r} is not allowed")
        if "\r" in v or "\n" in v or not v.strip():
            raise ValueError(f"header {k} needs a one-line value")
    models = _str_table(data, "models")
    if any(not k.startswith("gpt-") or not v.strip() for k, v in models.items()):
        raise ValueError("models maps a policy gpt-* model to an upstream model name")
    relay_url, relay_key = relay
    if not relay_url or not relay_key:
        raise ValueError("no author relay: [author_lanes] relay_url and relay_key_file")
    catalog = _url(data, "model_catalog_url") if "model_catalog_url" in data else ""
    return Owner(
        name=name,
        logins=logins_set,
        kind=kind,
        base_url=_url(data, "base_url", DEFAULT_BASE_URL),
        model_prefix=name,
        path=path,
        api_key=_secret(data, "bearer_token", "api_key"),
        relay_url=relay_url,
        relay_key=relay_key,
        headers=tuple(sorted((k, v.strip()) for k, v in headers.items())),
        models=tuple(sorted(models.items())),
        model_catalog_url=catalog,
        wire_api=wire,
        requires_openai_auth=auth,
    )


def relay_key(path: Path) -> tuple[str, str]:
    """The relay's client key from `path` (0600), and a problem ("" when none)."""
    try:
        st = path.stat()
        if not _private(st):
            return "", f"{path}: others can read it (chmod 600)"
        return path.read_text().strip(), ""
    except FileNotFoundError:
        return "", ""
    except OSError as exc:
        return "", f"{path}: {exc.strerror}"


def load_config(settings: AuthorLanesConfig) -> Owners:
    """`load` with the configured relay."""
    key, problem = relay_key(settings.relay_key_file)
    owners = load(settings.dir, relay_url=settings.relay_url, relay_key=key)
    if problem:
        return dataclasses.replace(owners, problems=(problem, *owners.problems))
    return owners


def load(directory: Path, *, relay_url: str = "", relay_key: str = "") -> Owners:
    """Every enabled owner in `directory`. A directory others can read is not used at all; a
    file others can read, or one that does not parse, is skipped. A login claimed by two
    owners stays with the first (by file name)."""
    try:
        st = directory.stat()
    except FileNotFoundError:
        return Owners()
    except OSError as exc:
        return Owners(problems=(f"{directory}: {exc.strerror}",))
    if not stat.S_ISDIR(st.st_mode):
        return Owners(problems=(f"{directory}: not a directory",))
    if not _private(st):
        return Owners(problems=(f"{directory}: others can read it (chmod 700); not used",))
    owners: list[Owner] = []
    problems: list[str] = []
    claimed: dict[str, str] = {}
    for path in sorted(directory.glob("*.toml")):
        name = path.stem
        try:
            fst = path.lstat()
            if not stat.S_ISREG(fst.st_mode):
                raise ValueError("not a regular file")
            if not _private(fst):
                raise ValueError("others can read it (chmod 600)")
            with path.open("rb") as f:
                data = tomllib.load(f)
            enabled = data.get("enabled", True)
            if not isinstance(enabled, bool):
                raise ValueError("enabled must be true or false")
            if not enabled:
                continue
            owner = _parse(path, name, data, (relay_url, relay_key))
        except tomllib.TOMLDecodeError:
            problems.append(f"{path.name}: not valid TOML; skipped")
            continue
        except (OSError, ValueError) as exc:
            problems.append(f"{path.name}: {exc}; skipped")
            continue
        taken = sorted(x for x in owner.logins if x in claimed)
        for login in taken:
            problems.append(f"{path.name}: {login} already belongs to {claimed[login]}; left there")
        owner = dataclasses.replace(owner, logins=owner.logins - set(taken))
        if not owner.logins:
            continue
        for login in owner.logins:
            claimed[login] = name
        owners.append(owner)
    return Owners(owners=tuple(owners), problems=tuple(problems))


def relay_config(owners: Owners, settings: AuthorLanesConfig, key: str) -> dict[str, Any]:
    """The relay's whole CLIProxyAPI config (JSON is YAML): its client key, and one Codex
    API-key entry per `responses` owner that copies the token and the owner's headers from
    each request. No owner secret is in it."""
    host, _, port = settings.relay_url.split("://", 1)[-1].partition(":")
    entries = []
    for o in owners.owners:
        if o.kind != "responses":
            continue
        entry: dict[str, Any] = {
            "api-key": RELAY_PLACEHOLDER_KEY,
            "prefix": o.name,
            "base-url": o.base_url,
            # the credential is whatever key each request carries: one refused key must not
            # bench the entry for the next request
            "disable-cooling": True,
            "headers": {
                "Authorization": "$" + OWNER_AUTH_HEADER,
                **{k: "$" + transport_header(k) for k, _ in o.headers},
            },
        }
        if o.models:
            entry["models"] = [{"name": up, "alias": ours} for ours, up in o.models]
        entries.append(entry)
    return {
        "host": host or "127.0.0.1",
        "port": int(port.split("/")[0] or 8329),
        "tls": {"enable": False},
        "remote-management": {
            "allow-remote": False,
            "secret-key": "",
            "disable-control-panel": True,
        },
        "auth-dir": str(settings.relay_config.parent / "auth"),
        "api-keys": [key],
        "debug": False,
        "logging-to-file": True,
        "logs-max-total-size-mb": 200,
        "request-log": False,
        "usage-statistics-enabled": False,
        "force-model-prefix": True,
        "request-retry": 1,
        "max-retry-interval": 5,
        "disable-image-generation": True,
        "routing": {"strategy": "round-robin"},
        "codex-api-key": entries,
    }


def write_relay_config(owners: Owners, settings: AuthorLanesConfig) -> Path:
    """Write the relay's config (0600, atomically); the relay picks it up by itself."""
    key, problem = relay_key(settings.relay_key_file)
    if not key:
        raise ValueError(problem or f"no relay key in {settings.relay_key_file}")
    path = settings.relay_config
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    body = (
        "# written by `reviewsys author-lanes --sync-relay` from ~/.reviewsys/author-lanes;"
        " do not edit\n" + json.dumps(relay_config(owners, settings, key), indent=1) + "\n"
    )
    tmp = path.with_name(path.name + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(body)
    os.replace(tmp, path)
    return path


def catalog(owner: Owner, timeout: float = 20) -> tuple[list[str] | None, str]:
    """The model ids the owner's `model_catalog_url` lists, read with the owner's token and
    headers (None and why when it cannot be read; never the token)."""
    if not owner.model_catalog_url:
        return None, "no model_catalog_url"
    req = urllib.request.Request(owner.model_catalog_url, headers=owner.upstream_headers())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as exc:
        return None, f"HTTP {exc.code}"
    except (OSError, ValueError) as exc:
        return None, redact(type(exc).__name__ + ": " + str(exc), owner.secrets)[:160]
    items = data.get("data") if isinstance(data, dict) else data
    if not isinstance(items, list):
        return None, "no model list in the answer"
    return [str(x.get("id")) for x in items if isinstance(x, dict) and x.get("id")], ""


def owner_for_run(cfg: Config, conn: sqlite3.Connection, repo: str, number: int) -> Owner | None:
    """The owner whose endpoint may run this PR's priority lanes, or None."""
    row = conn.execute(
        "SELECT author FROM prs WHERE repo=? AND number=?", (repo, number)
    ).fetchone()
    author = str(row["author"] or "") if row else ""
    if not author:
        return None
    owners = load_config(cfg.author_lanes)
    for problem in owners.problems:
        log.warning("author lanes: %s", problem)
    return owners.for_author(author)


def box_ticked(conn: sqlite3.Connection, head_id: int) -> bool:
    """The head is priority because someone ticked its gate comment's box: a queued head's
    trigger says so, a running one (upgraded mid-review keeps its trigger) its flag."""
    row = conn.execute(
        "SELECT priority, trigger, priority_box FROM heads WHERE id=?", (head_id,)
    ).fetchone()
    return bool(
        row and row["priority"] and (row["priority_box"] or row["trigger"] == "priority_request")
    )


def down_until(conn: sqlite3.Connection, owner: str) -> str | None:
    """When the owner's cooldown ends, if it has not."""
    until = kv_get(conn, DOWN_KEY + owner)
    if until and parse_ts(until) > now_dt():
        return until
    return None


def _cool(conn: sqlite3.Connection, cfg: Config, owner: str) -> None:
    until = fmt_ts(now_dt() + timedelta(minutes=cfg.author_lanes.cooldown_minutes))
    with tx(conn):
        kv_set(conn, DOWN_KEY + owner, until)


def owner_failed(res: LaneResult) -> bool:
    """The owner's endpoint failed the lane, not the model or the review: a non-zero exit that
    is no content refusal (the worker has its own fallback for those) and no answer to judge.
    A lane stopped, timed out or never started is none of the endpoint's doing."""
    if not res.started or res.cancelled or res.timed_out or res.answered or res.refused:
        return False
    if res.subtype in MODEL_LIMITS and not res.api_error:
        return False  # the model ran out of turns or budget: the endpoint answered
    return res.exit_code != 0


def _is_gpt(model: str) -> bool:
    return model.split("-", 1)[0] == "gpt"


def _keep_attempt(artifact_dir: Path) -> None:
    """Move the failed owner attempt's files aside, so the shared rerun starts clean. Best
    effort: the rerun overwrites what could not be moved."""
    if not artifact_dir.is_dir():
        return
    dest = artifact_dir / OWN_ATTEMPT_DIR
    try:
        shutil.rmtree(dest, ignore_errors=True)
        dest.mkdir()
        for entry in list(artifact_dir.iterdir()):
            if entry.name != OWN_ATTEMPT_DIR:
                shutil.move(str(entry), dest / entry.name)
    except OSError as exc:
        log.warning("owner attempt in %s not kept aside: %s", artifact_dir, exc)


def public_lane(pool: str, model: str) -> tuple[str, str]:
    """`pool` and `model`, with an owner's lane shown as the GPT lane it stands in for."""
    if not pool.startswith(POOL_PREFIX):
        return pool, model
    return "gpt", model.split("/", 1)[-1]


def failure_reason(res: LaneResult) -> str:
    """Why the owner's endpoint failed a lane, from Claude Code's own error report: the API
    error line, else the upstream HTTP status with Claude Code's message (a model the endpoint
    does not serve is a 404 with no "API Error" prefix), else stderr, else the exit code."""
    if res.api_error:
        return res.api_error
    if res.api_error_status is not None:
        said = next(iter(res.result_text.strip().splitlines()), "")
        return f"HTTP {res.api_error_status}" + (f": {said}" if said else "")
    return res.first_stderr_line or f"exit {res.exit_code}"


_STATUS_RE = re.compile(r"^(?:API Error: |HTTP )(\d{3})\b")
_STATUS_SAYS = {
    401: "key refused",
    403: "forbidden",
    404: "model not served",
    429: "rate or quota limit",
}


def public_reason(why: str) -> str:
    """A fallback reason for the public page, from fixed vocabulary only: the upstream HTTP
    status and what it means, never the endpoint's own words (they can name hosts, accounts
    or key fragments). The full reason stays in the run row and the event."""
    m = _STATUS_RE.match(why)
    if not m:
        return "endpoint error"
    code = int(m.group(1))
    says = _STATUS_SAYS.get(code) or ("endpoint error" if code >= 500 else "")
    return f"HTTP {code}" + (f" ({says})" if says else "")


def _record(
    conn: sqlite3.Connection, run_id: int, owner: Owner, *, fallback: bool, why: str = ""
) -> None:
    column = "own_key_fallbacks" if fallback else "own_key_lanes"
    reason = ", own_key_fallback_reason=?" if fallback else ""
    with tx(conn):
        conn.execute(
            f"UPDATE runs SET own_key_owner=COALESCE(own_key_owner, ?), {column}={column}+1"
            f"{reason} WHERE id=?",
            (owner.name, *((why,) if fallback else ()), run_id),
        )
        row = conn.execute("SELECT own_key_lanes FROM runs WHERE id=?", (run_id,)).fetchone()
        if not fallback and row and row["own_key_lanes"] == 1:
            event(
                conn,
                "author_lanes.used",
                run_id=run_id,
                detail=f"GPT lanes on {owner.name}'s own endpoint ({owner.kind})",
            )


def routed(
    runner: LaneRunner,
    conn: Callable[[], sqlite3.Connection],
    cfg: Config,
    run_id: int,
    owner: Owner | None,
    eligible: Callable[[], bool],
) -> LaneRunner:
    """`runner` (the gated one), with every GPT lane of the shared pool sent to `owner`'s
    endpoint while `eligible()` and the owner is not cooling down. It is asked as each lane
    starts, and every REROUTE_SECONDS while a lane waits for a shared slot or out a paused
    pool: a box ticked mid-review moves the waiting lanes too (`LaneSpec.leave_line`), never
    one already running.
    A failed owner lane reruns on the shared pool. Comparison lanes (their own pool) and other
    models are never routed."""
    if owner is None:
        return runner

    def use_owner() -> bool:
        try:
            return eligible() and down_until(conn(), owner.name) is None
        except sqlite3.Error as exc:
            log.warning("run %s: author lane check failed (%s); shared pool", run_id, exc)
            return False

    def run(spec: LaneSpec, artifact_dir: Path, worktree: Path) -> LaneResult:
        if spec.pool is not None or not _is_gpt(spec.model):
            return runner(spec, artifact_dir, worktree)
        if not use_owner():
            asked = [time.monotonic()]

            def leave() -> bool:
                if time.monotonic() - asked[0] < REROUTE_SECONDS:
                    return False
                asked[0] = time.monotonic()
                return use_owner()

            res = runner(dataclasses.replace(spec, leave_line=leave), artifact_dir, worktree)
            if not res.left_line:
                return res
            try:
                c = conn()
                with tx(c):
                    event(
                        c,
                        "author_lanes.promoted",
                        run_id=run_id,
                        detail=f"{owner.name} {spec.role}: left the shared line for the "
                        "owner's endpoint",
                    )
            except sqlite3.Error as exc:
                log.warning("run %s: could not record the lane promotion: %s", run_id, exc)
        own = dataclasses.replace(
            spec,
            model=owner.model(spec.model),
            pool=owner.pool,
            env=(*spec.env, *owner.env()),
            secrets=(*spec.secrets, *owner.secrets),
        )
        res = runner(own, artifact_dir, worktree)
        if not res.started:
            return res
        # a correction turn the endpoint failed would hand the owner's error to the caller,
        # whose quota check could pause the shared pool: the whole lane reruns instead
        failed = next((t for t in (res, *res.followups) if owner_failed(t)), None)
        if failed is None:
            try:
                _record(conn(), run_id, owner, fallback=False)
            except sqlite3.Error as exc:
                log.warning("run %s: could not record the author lane: %s", run_id, exc)
            return res
        why = redact(failure_reason(failed), owner.secrets)[:300]
        log.warning(
            "run %s: %s's endpoint failed %s (%s); shared pool", run_id, owner.name, spec.role, why
        )
        try:
            c = conn()
            _cool(c, cfg, owner.name)
            _record(c, run_id, owner, fallback=True, why=why)
            with tx(c):
                event(
                    c,
                    "author_lanes.fallback",
                    run_id=run_id,
                    detail=f"{owner.name} {spec.role}: {why}; shared pool, owner skipped "
                    f"for {cfg.author_lanes.cooldown_minutes} min",
                )
        except sqlite3.Error as exc:
            log.warning("run %s: could not record the author lane fallback: %s", run_id, exc)
        _keep_attempt(artifact_dir)
        return runner(spec, artifact_dir, worktree)

    return run


def pool_limit(cfg: Config, pool: str) -> int | None:
    """An owner pool's slot count: `[scheduling] lane_pools.<pool>`, else POOL_SLOTS."""
    if not pool.startswith(POOL_PREFIX):
        return None
    return cfg.lane_pools.get(pool, POOL_SLOTS)


def probe(owner: Owner, claude_bin: str, model: str) -> tuple[bool, str]:
    """One real one-word lane on the owner's endpoint through the launcher, as a review lane
    runs: proves the launcher keeps the endpoint, the model prefix routes and the key works."""
    argv = [
        claude_bin,
        "--bare",
        "--settings",
        CLAUDE_SETTINGS,
        "--permission-mode",
        "plan",
        "--model",
        owner.model(model),
        "--effort",
        "low",
        "--output-format",
        "json",
        "--no-session-persistence",
        "--print",
        "Reply with exactly the word ok and nothing else.",
    ]
    env = {**os.environ, **BASE_LANE_ENV, **dict(owner.env())}
    try:
        r = subprocess.run(
            argv, capture_output=True, text=True, env=env, timeout=PROBE_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, redact(str(exc), owner.secrets)[:200]
    res = LaneResult(exit_code=r.returncode, stdout=r.stdout, stderr=r.stderr, duration_s=0)
    try:
        _extract_result(res)
    except Exception as exc:  # an unreadable envelope is the probe's answer
        return False, redact(f"unreadable output: {exc}", owner.secrets)[:200]
    if r.returncode != 0 or not res.ok:
        why = res.first_stderr_line or res.result_text or f"exit {r.returncode}"
        return False, redact(why, owner.secrets)[:200]
    return True, f"answered {res.result_text.strip()[:40]!r}"


def report(cfg: Config, conn: sqlite3.Connection | None, owners: Owners) -> Iterable[str]:
    """`reviewsys author-lanes`: the owners, their state and what is wrong, no secrets."""
    yield f"author lanes: {cfg.author_lanes.dir}"
    if not owners.owners and not owners.problems:
        yield "  no owners"
    for o in owners.owners:
        until = down_until(conn, o.name) if conn is not None else None
        state = f"cooling down until {until}" if until else "ready"
        yield f"  {o.describe()} [{state}]"
    for p in owners.problems:
        yield f"  problem: {p}"


def clear_cooldown(conn: sqlite3.Connection, owner: str) -> None:
    with tx(conn):
        kv_set(conn, DOWN_KEY + owner, now())
