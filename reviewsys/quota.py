"""Remaining subscription quota, read through CLIProxyAPI's management API.

Phase 1 runs on a ladder of candidate models (`review_model_policy.phase1.candidates` in the
skills config): the first one whose subscription still has quota is used, so the included
Antigravity (Gemini) and Z.AI (GLM) allowances are spent before the pay-per-token last rung.

The proxy itself has no "remaining quota" endpoint; it does expose `POST /api-call`, which
sends an arbitrary request signed with one of its stored credentials. Each provider's own
quota endpoint is called that way, so the credentials never leave the proxy:

- antigravity: `v1internal:retrieveUserQuotaSummary` (what the Antigravity IDE shows): groups
  of 5h + weekly buckets with a `remainingFraction`. Since about 2026-10-22 it lists only
  "Claude and GPT models"; Gemini quota is per model in `v1internal:fetchAvailableModels`
  (`quotaInfo`), read for a group the summary lacks (`ANTIGRAVITY_GROUP_MODELS`). Each host is
  asked for both before the next, `daily-cloudcode-pa` first, as the Antigravity client and the
  proxy do: the prod host answers too, but with every bucket full while the daily host reports
  real usage.
- local: the metrics page of an inference server of our own (`[local_engines.<name>]` in
  config.toml), read directly. Its window is the free share of `max_requests`; an engine that
  does not answer, or with review lanes already waiting for its pool, is passed over.
- zai: `api.z.ai/api/monitor/usage/quota/limit` (what the Z.AI console shows): a 5h and a
  weekly `CREDIT_LIMIT` with `percentage` used.

A candidate is usable when the *smallest* remaining fraction across its windows is at least
`quota_reserve`. A lookup failure counts as "no quota" for that rung: the run moves down the
ladder rather than gambling on a lane that may die on 429 an hour in, and the last rung is
never gated.
"""

from __future__ import annotations

import http.client
import json
import logging
import os
import re
import sqlite3
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

from .config import EFFORT_LEVELS, LaneModel, LocalEngine, QuotaSource, min_effort
from .db import fmt_ts, kv_get, kv_set, now_dt, parse_ts, tx

log = logging.getLogger(__name__)

PROXY_URL = os.environ.get("REVIEWSYS_PROXY_URL", "http://127.0.0.1:8317")
MANAGEMENT_KEY_PATH = Path.home() / ".cli-proxy-api" / "management-key"
TIMEOUT_S = 30  # localhost proxy, but the box is shared with CI builds and stalls under load
RETRIES = 2  # attempts per lookup before the cached reading is used
CACHE_MAX_AGE = timedelta(
    hours=1
)  # a reading this fresh still gates a rung when the live one fails

# in the order the proxy's own management UI tries them. The prod host alone is wrong, not
# down: on 2026-09-22 it said Gemini weekly 100% left while daily said 0.7% and the proxy had
# the model in a 48 h quota cooldown, so every run burned two 429'd lanes on a dead rung.
ANTIGRAVITY_QUOTA_URLS = (
    "https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary",
    "https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary",
)
# same hosts and order; the prod host may share the summary's "always full" fault
ANTIGRAVITY_MODELS_URLS = (
    "https://daily-cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels",
    "https://cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels",
)
# a quota group the summary no longer lists -> (`apiProvider`, model-key prefix) of its models
ANTIGRAVITY_GROUP_MODELS = {"gemini models": ("API_PROVIDER_GOOGLE_GEMINI", "gemini-")}
# the endpoints answer 403 "no valid license" to anything but an Antigravity client UA
ANTIGRAVITY_USER_AGENT = "antigravity/cli/1.0.13 (aidev_client; os_type=darwin; arch=arm64)"
ZAI_QUOTA_URL = "https://api.z.ai/api/monitor/usage/quota/limit"
ZAI_HOST = "api.z.ai"


class QuotaError(Exception):
    """The remaining quota could not be determined."""


@dataclass(frozen=True, slots=True)
class Window:
    name: str  # "5h" | "weekly" | ...
    remaining: float  # 0..1
    reset_at: str | None = None

    def describe(self) -> str:
        return f"{self.name} {round(self.remaining * 100)}% left"


@dataclass(frozen=True, slots=True)
class QuotaStatus:
    account: str
    windows: tuple[Window, ...]

    @property
    def remaining(self) -> float:
        return min((w.remaining for w in self.windows), default=0.0)

    def describe(self) -> str:
        return ", ".join(w.describe() for w in self.windows) or "no windows reported"


class Management:
    """Thin client for the proxy's management API (`~/.cli-proxy-api/management-key`)."""

    def __init__(self, base_url: str = PROXY_URL, key_path: Path = MANAGEMENT_KEY_PATH) -> None:
        self.base_url = base_url.rstrip("/")
        self.key_path = key_path
        self._key: str | None = None

    def _headers(self) -> dict[str, str]:
        if self._key is None:
            try:
                self._key = self.key_path.read_text().strip()
            except OSError as exc:
                raise QuotaError(f"management key unreadable: {exc}") from exc
        return {"Authorization": f"Bearer {self._key}", "Content-Type": "application/json"}

    def get(self, path: str) -> Any:
        return self._call("GET", path, None)

    def post(self, path: str, body: dict[str, Any]) -> Any:
        return self._call("POST", path, json.dumps(body).encode())

    def patch(self, path: str, body: dict[str, Any]) -> Any:
        return self._call("PATCH", path, json.dumps(body).encode())

    def _call(self, method: str, path: str, data: bytes | None) -> Any:
        req = urllib.request.Request(
            f"{self.base_url}/v0/management/{path.lstrip('/')}",
            data=data,
            method=method,
            headers=self._headers(),
        )
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
                return json.loads(resp.read() or b"null")
        except urllib.error.HTTPError as exc:
            raise QuotaError(f"management {method} {path}: HTTP {exc.code}") from exc
        except (
            urllib.error.URLError,
            http.client.HTTPException,
            OSError,
            json.JSONDecodeError,
        ) as exc:  # a connection dropped mid-response surfaces as HTTPException/OSError
            raise QuotaError(f"management {method} {path}: {exc}") from exc

    def api_call(
        self,
        auth_index: str,
        method: str,
        url: str,
        *,
        body: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, Any]:
        """Send `url` upstream signed with the credential `auth_index`; `$TOKEN$` is the
        proxy's placeholder for that credential's access token / API key."""
        payload: dict[str, Any] = {
            "auth_index": auth_index,
            "method": method,
            "url": url,
            "header": {
                "Authorization": "Bearer $TOKEN$",
                "Content-Type": "application/json",
                **(headers or {}),
            },
        }
        if body is not None:
            payload["data"] = body
        res = self.post("api-call", payload)
        if not isinstance(res, dict):
            raise QuotaError(f"api-call {url}: unexpected response")
        status = int(res.get("status_code") or 0)
        raw: Any = res.get("body") or ""
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except json.JSONDecodeError as exc:
            raise QuotaError(f"api-call {url}: HTTP {status}, non-JSON body") from exc
        if status != 200:
            raise QuotaError(f"api-call {url}: HTTP {status}: {str(raw)[:160]}")
        return status, parsed


# ---- providers ----


def _dicts(obj: Any, key: str) -> list[dict[str, Any]]:
    """`obj[key]` as a list of dicts; the proxy is Go, so absent slices arrive as `null`, and
    an element of an unexpected type is dropped rather than crashing the read."""
    value = obj.get(key) if isinstance(obj, dict) else None
    return [x for x in value if isinstance(x, dict)] if isinstance(value, list) else []


def _fraction_left(value: Any) -> float:
    """A remaining fraction; a missing field is 0 (proto3 JSON omits zero-valued fields)."""
    try:
        return min(1.0, max(0.0, float(value)))
    except (TypeError, ValueError):
        return 0.0


def _collect[C](
    provider: str, credentials: list[tuple[str, C]], windows_of: Callable[[C], tuple[Window, ...]]
) -> list[QuotaStatus]:
    """Read every credential; one bad one must not hide a good one. Raises only when none
    could be read, with every per-account error in the message."""
    out: list[QuotaStatus] = []
    errors: list[str] = []
    for account, credential in credentials:
        try:
            out.append(QuotaStatus(account=account, windows=windows_of(credential)))
        except QuotaError as exc:
            errors.append(f"{account}: {exc}")
    if not out:
        raise QuotaError(
            f"{provider}: " + ("; ".join(errors) or "no usable credential in the proxy")
        )
    return out


def _antigravity_windows(
    mgmt: Management, source: QuotaSource, credential: tuple[str, str]
) -> tuple[Window, ...]:
    """The first endpoint that answers with the group wins: per host, daily first, the
    summary and then (for a group in `ANTIGRAVITY_GROUP_MODELS`) the per-model quota."""
    auth_index, project = credential
    if not auth_index or not project:
        raise QuotaError("credential has no auth_index/project_id")
    errors: list[str] = []
    models = ANTIGRAVITY_GROUP_MODELS.get((source.group or "").lower())

    def summary(data: Any) -> tuple[Window, ...]:
        return _summary_windows(data, source.group)

    def per_model(data: Any) -> tuple[Window, ...]:
        return _model_windows(data, *models) if models else ()

    attempts: list[tuple[str, str, Callable[[Any], tuple[Window, ...]]]] = []
    for summary_url, models_url in zip(
        ANTIGRAVITY_QUOTA_URLS, ANTIGRAVITY_MODELS_URLS, strict=True
    ):
        attempts.append((summary_url, "summary", summary))
        if models:
            attempts.append((models_url, "models", per_model))
    for url, kind, parse in attempts:
        where = f"{url.split('/')[2].split('.')[0]} {kind}"
        try:
            _, data = mgmt.api_call(
                auth_index,
                "POST",
                url,
                body=json.dumps({"project": project}),
                headers={"User-Agent": ANTIGRAVITY_USER_AGENT},
            )
        except QuotaError as exc:
            errors.append(f"{where}: {str(exc).removeprefix(f'api-call {url}: ')}")
            continue
        windows = parse(data)
        if windows:
            return windows
        errors.append(f"{where}: no quota group {source.group!r} in response")
    raise QuotaError("; ".join(errors))


def _summary_windows(data: Any, group: str | None) -> tuple[Window, ...]:
    return tuple(
        Window(
            name=str(bucket.get("window") or bucket.get("bucketId") or "?"),
            remaining=_fraction_left(bucket.get("remainingFraction")),
            reset_at=str(bucket["resetTime"]) if bucket.get("resetTime") else None,
        )
        for g in _dicts(data, "groups")
        if not group or str(g.get("displayName", "")).lower() == group.lower()
        for bucket in _dicts(g, "buckets")
    )


def _model_windows(data: Any, provider: str, prefix: str) -> tuple[Window, ...]:
    """The tightest `quotaInfo` among the group's chat models (`apiProvider` and key prefix;
    the editor's tab-completion models report their own, untouched quota). The chat models
    have shown one shared fraction, so the lowest is what a lane will meet."""
    models = data.get("models") if isinstance(data, dict) else None
    infos = [
        m["quotaInfo"]
        for key, m in (models.items() if isinstance(models, dict) else ())
        if str(key).startswith(prefix)
        and isinstance(m, dict)
        and m.get("apiProvider") == provider
        and isinstance(m.get("quotaInfo"), dict)
    ]
    if not infos:
        return ()
    tightest = min(infos, key=lambda info: _fraction_left(info.get("remainingFraction")))
    reset = tightest.get("resetTime")
    return (
        Window(
            name="models",
            remaining=_fraction_left(tightest.get("remainingFraction")),
            reset_at=str(reset) if reset else None,
        ),
    )


def _antigravity(mgmt: Management, source: QuotaSource) -> list[QuotaStatus]:
    """Every enabled Antigravity credential in the proxy (`source.account` pins one email)."""
    credentials = [
        (
            str(f.get("email") or f.get("auth_index") or "?"),
            (str(f.get("auth_index") or ""), str(f.get("project_id") or "")),
        )
        for f in _dicts(mgmt.get("auth-files"), "files")
        if f.get("provider") == "antigravity"
        and not f.get("disabled")
        and not f.get("unavailable")
        and (not source.account or str(f.get("email") or "") == source.account)
    ]
    return _collect("antigravity", credentials, lambda c: _antigravity_windows(mgmt, source, c))


def _zai_window_name(unit: int, number: int) -> str:
    """Z.AI reports a window as a count plus a unit code: 3 is hours, 6 is weeks."""
    if unit == 3:
        return f"{number}h"
    if unit == 6:
        return "weekly" if number == 1 else f"{number}w"
    return f"unit{unit}x{number}"


def _zai_windows(mgmt: Management, auth_index: str) -> tuple[Window, ...]:
    _, data = mgmt.api_call(auth_index, "GET", ZAI_QUOTA_URL)
    body = data.get("data") if isinstance(data, dict) else None
    windows: list[Window] = []
    for limit in _dicts(body, "limits"):
        if limit.get("type") != "CREDIT_LIMIT":
            continue
        try:
            used = float(limit.get("percentage") or 0.0)
            unit, number = int(limit.get("unit") or 0), int(limit.get("number") or 0)
        except (TypeError, ValueError):
            continue
        reset = limit.get("nextResetTime")
        windows.append(
            Window(
                name=_zai_window_name(unit, number),
                remaining=max(0.0, 1.0 - used / 100.0),
                reset_at=str(reset) if reset is not None else None,
            )
        )
    if not windows:
        raise QuotaError("no CREDIT_LIMIT windows in response")
    return tuple(windows)


def _zai(mgmt: Management, source: QuotaSource) -> list[QuotaStatus]:
    """Every api.z.ai key in the proxy's `openai-compatibility` providers (`source.account`
    narrows to one provider name)."""
    credentials: list[tuple[str, str]] = []
    for prov in _dicts(mgmt.get("openai-compatibility"), "openai-compatibility"):
        if prov.get("disabled") or ZAI_HOST not in str(prov.get("base-url", "")):
            continue
        if source.account and str(prov.get("name")) != source.account:
            continue
        for entry in _dicts(prov, "api-key-entries"):
            auth_index = str(entry.get("auth-index") or "")
            if auth_index:
                credentials.append((f"{prov.get('name')}/{auth_index[:6]}", auth_index))
    return _collect("zai", credentials, lambda idx: _zai_windows(mgmt, idx))


LOCAL_TIMEOUT_S = 5
_LOCAL_REQUESTS = re.compile(
    r"^vllm:num_requests_(running|waiting)(?:\{[^}]*\})?[ \t]+(\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)[ \t\r]*$",
    re.MULTILINE,
)


def _metrics_page(url: str) -> str:
    with urllib.request.urlopen(url, timeout=LOCAL_TIMEOUT_S) as resp:
        return bytes(resp.read()).decode("utf-8", "replace")


def read_local(
    name: str,
    engine: LocalEngine | None,
    waiting: int = 0,
    fetch: Callable[[str], str] | None = None,
) -> QuotaStatus:
    if engine is None:
        raise QuotaError(f"no [local_engines.{name}] in config.toml")
    if waiting:
        return QuotaStatus(account=name, windows=(Window("lanes (review lanes waiting)", 0.0),))
    try:
        page = (fetch or _metrics_page)(engine.metrics_url)
    except (OSError, http.client.HTTPException) as exc:
        raise QuotaError(f"local engine {name} does not answer: {exc}") from exc
    counts = _LOCAL_REQUESTS.findall(page)
    if {kind for kind, _ in counts} != {"running", "waiting"}:
        raise QuotaError(f"local engine {name}: missing running or waiting request count")
    busy = sum(float(n) for _, n in counts)
    return QuotaStatus(
        account=name, windows=(Window("capacity", max(0.0, 1.0 - busy / engine.max_requests)),)
    )


def read(mgmt: Management, source: QuotaSource) -> QuotaStatus:
    """The account with the most quota left for `source` (the proxy fails over between
    accounts, so the best one is what a lane will effectively get). Anything unexpected in
    the proxy's or the upstream's answer surfaces as QuotaError, never as a bare exception."""
    try:
        if source.provider == "antigravity":
            statuses = _antigravity(mgmt, source)
        elif source.provider == "zai":
            statuses = _zai(mgmt, source)
        else:
            raise QuotaError(f"unknown quota provider {source.provider!r}")
    except QuotaError:
        raise
    except Exception as exc:  # a quota read must never take a run down
        raise QuotaError(f"{source.provider}: unexpected {type(exc).__name__}: {exc}") from exc
    return max(statuses, key=lambda s: s.remaining)


# ---- selection ----


@dataclass(frozen=True, slots=True)
class Skipped:
    model: str
    reason: str  # short and safe to publish
    detail: str = ""  # full error text; events and logs only

    def as_dict(self) -> dict[str, str]:
        """Publishable form: no error text."""
        return {"model": self.model, "reason": self.reason}

    def describe(self) -> str:
        """Log form: the error text included."""
        return f"{self.model} ({self.reason}{': ' + self.detail if self.detail else ''})"


@dataclass(frozen=True, slots=True)
class Choice:
    model: LaneModel
    reason: str  # safe to publish
    skipped: tuple[Skipped, ...] = ()  # every rung passed over, in ladder order

    def as_dict(self) -> dict[str, Any]:
        """Publishable form: no error text, no account names."""
        return {
            "model": self.model.model,
            "reason": self.reason,
            "skipped": [s.as_dict() for s in self.skipped],
        }

    def log_line(self) -> str:
        line = f"{self.model.model}: {self.reason}"
        if self.skipped:
            line += "; skipped " + ", ".join(s.describe() for s in self.skipped)
        return line

    def remaining(self, candidates: tuple[LaneModel, ...]) -> tuple[LaneModel, ...]:
        """The rungs below the chosen one, for a later fallback."""
        for i, candidate in enumerate(candidates):
            if candidate.model == self.model.model:
                return candidates[i + 1 :]
        return ()


QuotaReader = Callable[[QuotaSource], QuotaStatus]


def _too_slow_for(lm: LaneModel, effort: str | None) -> bool:
    """A rung with `use_up_to` is passed over when it would actually run above that effort:
    the tier's effort clamped to the rung's own cap, exactly as `worker._rung` will run it."""
    if effort is None or lm.use_up_to is None:
        return False
    would_run_at = min_effort(effort, lm.effort)
    return EFFORT_LEVELS.index(would_run_at) > EFFORT_LEVELS.index(lm.use_up_to)


def choose(
    candidates: tuple[LaneModel, ...],
    reserve: float,
    reader: QuotaReader | None = None,
    *,
    skipped: tuple[Skipped, ...] = (),
    effort: str | None = None,
) -> Choice:
    """First rung eligible for the requested `effort` with at least `reserve` of every quota
    window left. A rung whose `use_up_to` ceiling is below `effort` is passed over without a
    quota lookup (the model is too slow at that effort to be worth its quota). Rungs without a
    quota source are always usable, so a ladder whose last rung is pay-per-token always
    resolves; a fully gated ladder falls through to its last rung with the shortfall recorded.
    A lookup that fails for any reason skips the rung; nothing here can raise on bad data."""
    if not candidates:
        raise ValueError("no Phase-1 candidates")
    if len(candidates) == 1 and not skipped:
        return Choice(candidates[0], "only candidate")
    reader = reader or _default_reader()
    passed = list(skipped)
    for lm in candidates:
        if _too_slow_for(lm, effort):
            passed.append(
                Skipped(lm.model, f"not used above {lm.use_up_to} effort; tier asks {effort}")
            )
            continue
        if lm.quota is None:
            return Choice(lm, "not quota-gated", tuple(passed))
        try:
            status = reader(lm.quota)
        except Exception as exc:  # see docstring
            log.warning("quota lookup for %s failed: %s", lm.model, exc)
            passed.append(
                Skipped(lm.model, f"{lm.quota.provider} quota lookup failed", str(exc)[:600])
            )
            continue
        if status.remaining >= reserve and (lm.quota.provider != "local" or status.remaining > 0):
            return Choice(lm, f"{lm.quota.provider} quota: {status.describe()}", tuple(passed))
        passed.append(
            Skipped(
                lm.model,
                f"{lm.quota.provider} below {round(reserve * 100)}% reserve: {status.describe()}",
            )
        )
    last = passed.pop()
    return Choice(
        candidates[-1], f"every rung short of quota; last rung used ({last.reason})", tuple(passed)
    )


def cached_reader(conn: sqlite3.Connection, mgmt: Management | None = None) -> QuotaReader:
    """A reader that retries a failed live lookup and then falls back to the last good reading
    stored in `kv` (`quota.last:<provider>[:<group>]`), so a proxy that is merely slow under
    CI load does not push a review onto the paid rung. Quota moves slowly; an hour-old reading
    is a far better guess than "none"."""
    live = mgmt or Management()

    def reader(source: QuotaSource) -> QuotaStatus:
        key = "quota.last:" + ":".join(
            x for x in (source.provider, source.group, source.account) if x
        )
        last_exc: Exception | None = None
        for _ in range(RETRIES):
            try:
                status = read(live, source)
            except QuotaError as exc:
                last_exc = exc
                continue
            with tx(conn):
                kv_set(conn, key, json.dumps({"at": fmt_ts(now_dt()), "status": asdict(status)}))
            return status
        cached = kv_get(conn, key)
        if cached:
            try:
                blob = json.loads(cached)
                age = now_dt() - parse_ts(str(blob["at"]))
                if age <= CACHE_MAX_AGE:
                    st = blob["status"]
                    windows = tuple(Window(**w) for w in st["windows"])
                    log.warning(
                        "quota lookup for %s failed (%s); using reading from %s ago",
                        source.provider,
                        last_exc,
                        age,
                    )
                    return QuotaStatus(
                        account=f"{st['account']} (cached {age.seconds // 60} min)", windows=windows
                    )
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                pass
        raise QuotaError(f"{last_exc}; no reading under {CACHE_MAX_AGE} to fall back on")

    return reader


def _default_reader() -> QuotaReader:
    mgmt = Management()
    return lambda source: read(mgmt, source)
