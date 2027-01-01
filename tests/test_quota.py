"""Quota-gated Phase-1 model ladder: selection rules and the provider parsers."""

from __future__ import annotations

import dataclasses
import json
from typing import Any

import pytest

from reviewsys import lanepool, quota
from reviewsys.config import LaneModel, LocalEngine, QuotaSource

GEMINI = LaneModel(
    "phase1-reviewer", "gemini-3.8-flash-high", "high", QuotaSource("antigravity", "Gemini Models")
)
GLM = LaneModel("phase1-reviewer", "glm-5.3-flash", "max", QuotaSource("zai"))
MUSE = LaneModel("phase1-reviewer", "muse-spark-1.3-contributor", "xhigh")
LADDER = (GEMINI, GLM, MUSE)
DAILY, PROD = quota.ANTIGRAVITY_QUOTA_URLS
DAILY_MODELS, PROD_MODELS = quota.ANTIGRAVITY_MODELS_URLS


def _status(*remaining: float) -> quota.QuotaStatus:
    return quota.QuotaStatus(
        "acct", tuple(quota.Window(f"w{i}", r) for i, r in enumerate(remaining))
    )


def _reader(table: dict[str, Any]):
    def read(source: QuotaSource) -> quota.QuotaStatus:
        v = table[source.provider]
        if isinstance(v, Exception):
            raise v
        return v

    return read


def test_first_rung_with_quota_wins():
    c = quota.choose(LADDER, 0.15, _reader({"antigravity": _status(0.9, 0.5)}))
    assert c.model is GEMINI and c.skipped == ()
    assert "antigravity quota" in c.reason and "50% left" in c.reason
    assert c.remaining(LADDER) == (GLM, MUSE)


def test_smallest_window_gates_and_next_rung_is_tried():
    reader = _reader({"antigravity": _status(0.99, 0.05), "zai": _status(0.4, 0.2)})
    c = quota.choose(LADDER, 0.15, reader)
    assert c.model is GLM
    assert c.skipped == (
        quota.Skipped(GEMINI.model, "antigravity below 15% reserve: w0 99% left, w1 5% left"),
    )


def test_lookup_failure_skips_the_rung():
    reader = _reader({"antigravity": quota.QuotaError("boom acct@x"), "zai": _status(1.0)})
    c = quota.choose(LADDER, 0.15, reader)
    assert c.model is GLM
    # the published reason never carries the error text; the event detail does
    assert c.skipped[0] == quota.Skipped(
        GEMINI.model, "antigravity quota lookup failed", "boom acct@x"
    )
    assert c.as_dict()["skipped"] == [
        {"model": GEMINI.model, "reason": "antigravity quota lookup failed"}
    ]
    assert "boom acct@x" in c.log_line()


def test_any_reader_exception_skips_the_rung():
    reader = _reader(
        {"antigravity": TypeError("'NoneType' object is not iterable"), "zai": _status(1.0)}
    )
    assert quota.choose(LADDER, 0.15, reader).model is GLM


def test_empty_ladder_is_a_config_error():
    with pytest.raises(ValueError):
        quota.choose((), 0.15, _reader({}))


def test_resume_below_a_failed_rung_keeps_earlier_skips():
    prior = (quota.Skipped(GEMINI.model, "lane failed", "429"),)
    c = quota.choose((GLM, MUSE), 0.15, _reader({"zai": _status(0.01)}), skipped=prior)
    assert c.model is MUSE and c.reason == "not quota-gated"
    assert [s.model for s in c.skipped] == [GEMINI.model, GLM.model]


def test_ungated_last_rung_always_resolves():
    reader = _reader({"antigravity": _status(0.0), "zai": quota.QuotaError("down")})
    c = quota.choose(LADDER, 0.15, reader)
    assert c.model is MUSE and c.reason == "not quota-gated"
    assert [s.model for s in c.skipped] == [GEMINI.model, GLM.model]


def test_fully_gated_ladder_falls_through_to_last_rung():
    reader = _reader({"antigravity": _status(0.01), "zai": _status(0.02)})
    c = quota.choose((GEMINI, GLM), 0.15, reader)
    assert c.model is GLM
    assert c.reason.startswith("every rung short of quota; last rung used")
    assert c.skipped == (quota.Skipped(GEMINI.model, "antigravity below 15% reserve: w0 1% left"),)


def test_rung_with_use_up_to_is_skipped_above_its_ceiling():
    """GLM at max effort thinks for an hour or more; at max it is passed over without even a
    quota lookup, while lower efforts still use it."""
    glm = LaneModel("phase1-reviewer", GLM.model, "max", QuotaSource("zai"), use_up_to="high")
    ladder = (GEMINI, glm, MUSE)
    calls: list[str] = []

    def reader(source: QuotaSource) -> quota.QuotaStatus:
        calls.append(source.provider)
        return _status(0.01) if source.provider == "antigravity" else _status(1.0)

    c = quota.choose(ladder, 0.15, reader, effort="max")
    assert c.model is MUSE and calls == ["antigravity"]
    assert c.skipped[1] == quota.Skipped(GLM.model, "not used above high effort; tier asks max")
    assert quota.choose(ladder, 0.15, reader, effort="high").model is glm
    assert quota.choose(ladder, 0.15, reader).model is glm  # no effort given: no ceiling
    # a fallback below a failed rung honours the ceiling too
    c = quota.choose((glm, MUSE), 0.15, reader, effort="max", skipped=(quota.Skipped("g", "x"),))
    assert c.model is MUSE and [s.model for s in c.skipped] == ["g", GLM.model]
    # the ceiling is judged on the effort the rung would run at, not the raw tier effort: a
    # rung whose own cap is at its ceiling can never exceed it
    gem = LaneModel(GEMINI.agent, GEMINI.model, "high", GEMINI.quota, use_up_to="high")
    assert quota.choose((gem, MUSE), 0.15, lambda s: _status(1.0), effort="max").model is gem


def test_single_rung_never_consults_quota():
    def reader(_: QuotaSource) -> quota.QuotaStatus:
        raise AssertionError("must not be called")

    assert quota.choose((GLM,), 0.15, reader).reason == "only candidate"


class FakeManagement(quota.Management):
    """Scripted management API: `routes` maps (method, path) -> JSON; `upstream` maps a URL to
    the (status, body) the proxy's api-call would relay."""

    def __init__(self, routes: dict[tuple[str, str], Any], upstream: dict[str, tuple[int, Any]]):
        super().__init__()
        self.routes, self.upstream = routes, upstream
        self.api_calls: list[dict[str, Any]] = []

    def _call(self, method: str, path: str, data: bytes | None) -> Any:
        if path == "api-call" and method == "POST":
            req = json.loads(data or b"{}")
            self.api_calls.append(req)
            status, body = self.upstream.get(req["url"], (404, "not found"))
            return {"status_code": status, "body": json.dumps(body), "header": {}}
        return self.routes[(method, path)]


AG_FILES = {
    "files": [
        {"provider": "codex", "auth_index": "c0", "email": "x@y"},
        {
            "provider": "antigravity",
            "auth_index": "ag-disabled",
            "project_id": "p",
            "disabled": True,
        },
        {"provider": "antigravity", "auth_index": "ag1", "project_id": "proj-1", "email": "a@g"},
    ]
}
AG_SUMMARY = {
    "groups": [
        {
            "displayName": "Gemini Models",
            "buckets": [
                {
                    "bucketId": "gemini-weekly",
                    "window": "weekly",
                    "remainingFraction": 0.7,
                    "resetTime": "2026-09-17T15:14:15Z",
                },
                {"bucketId": "gemini-5h", "window": "5h", "remainingFraction": 0.2},
            ],
        },
        {
            "displayName": "Claude and GPT models",
            "buckets": [{"bucketId": "3p-5h", "window": "5h", "remainingFraction": 1}],
        },
    ]
}


def test_antigravity_reads_only_the_named_group_with_the_stored_credential():
    mgmt = FakeManagement({("GET", "auth-files"): AG_FILES}, {DAILY: (200, AG_SUMMARY)})
    st = quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))
    assert st.account == "a@g" and st.remaining == pytest.approx(0.2)
    assert [w.name for w in st.windows] == ["weekly", "5h"]
    assert st.windows[0].reset_at == "2026-09-17T15:14:15Z"
    (call,) = mgmt.api_calls
    assert call["auth_index"] == "ag1" and json.loads(call["data"]) == {"project": "proj-1"}
    assert call["header"]["Authorization"] == "Bearer $TOKEN$"
    assert call["header"]["User-Agent"] == quota.ANTIGRAVITY_USER_AGENT


def test_antigravity_prefers_the_daily_endpoint():
    # the prod host reports every bucket full while the daily host has the real usage
    full = {
        "groups": [
            {
                "displayName": "Gemini Models",
                "buckets": [{"window": "weekly", "remainingFraction": 1}],
            }
        ]
    }
    spent = {
        "groups": [
            {
                "displayName": "Gemini Models",
                "buckets": [{"window": "weekly", "remainingFraction": 0.0067}],
            }
        ]
    }
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES}, {DAILY: (200, spent), PROD: (200, full)}
    )
    assert quota.read(mgmt, QuotaSource("antigravity", "Gemini Models")).remaining == pytest.approx(
        0.0067
    )
    assert [c["url"] for c in mgmt.api_calls] == [DAILY]


def test_antigravity_falls_back_to_prod_when_daily_fails_or_lacks_the_group():
    for daily in ((403, "no valid license"), (200, {"groups": []})):
        mgmt = FakeManagement(
            {("GET", "auth-files"): AG_FILES}, {DAILY: daily, PROD: (200, AG_SUMMARY)}
        )
        st = quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))
        assert st.remaining == pytest.approx(0.2)
        assert [c["url"] for c in mgmt.api_calls] == [DAILY, DAILY_MODELS, PROD]
    mgmt = FakeManagement({("GET", "auth-files"): AG_FILES}, {})
    with pytest.raises(quota.QuotaError, match=r"HTTP 404.*HTTP 404"):
        quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))


def test_antigravity_missing_group_or_credential_is_an_error():
    mgmt = FakeManagement({("GET", "auth-files"): AG_FILES}, {DAILY: (200, AG_SUMMARY)})
    with pytest.raises(quota.QuotaError, match="no quota group"):
        quota.read(mgmt, QuotaSource("antigravity", "Nope"))
    mgmt = FakeManagement({("GET", "auth-files"): {"files": []}}, {})
    with pytest.raises(quota.QuotaError, match="no usable credential"):
        quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))


# the summary as Antigravity answers it since 2026-10-22: no Gemini group at all
AG_SUMMARY_NO_GEMINI = {
    "groups": [
        {
            "displayName": "Claude and GPT models",
            "buckets": [{"bucketId": "3p-5h", "window": "5h", "remainingFraction": 1}],
        }
    ]
}
GEMINI_API = "API_PROVIDER_GOOGLE_GEMINI"
AG_MODELS = {
    "models": {
        "gemini-3.8-flash-tiered": {
            "apiProvider": GEMINI_API,
            "quotaInfo": {"remainingFraction": 0.0009689667, "resetTime": "2026-11-29T17:20:14Z"},
        },
        "gemini-3-flash": {
            "apiProvider": GEMINI_API,
            "quotaInfo": {"remainingFraction": 0.4, "resetTime": "2026-11-29T17:20:14Z"},
        },
        "tab_flash_lite_preview": {
            "apiProvider": GEMINI_API,
            "quotaInfo": {"remainingFraction": 1},
        },
        "gpt-oss-120b-medium": {
            "apiProvider": "API_PROVIDER_OPENAI_VERTEX",
            "quotaInfo": {"remainingFraction": 0.0},
        },
        "no-quota-info": {"apiProvider": GEMINI_API},
    }
}


def test_gemini_quota_falls_back_to_the_per_model_endpoint():
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES},
        {
            DAILY: (200, AG_SUMMARY_NO_GEMINI),
            PROD: (200, AG_SUMMARY_NO_GEMINI),
            DAILY_MODELS: (200, AG_MODELS),
        },
    )
    st = quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))
    assert st.account == "a@g" and st.remaining == pytest.approx(0.0009689667)
    assert st.windows == (
        quota.Window("models", pytest.approx(0.0009689667), "2026-11-29T17:20:14Z"),
    )
    assert [c["url"] for c in mgmt.api_calls] == [DAILY, DAILY_MODELS]
    assert all(c["header"]["User-Agent"] == quota.ANTIGRAVITY_USER_AGENT for c in mgmt.api_calls)
    assert json.loads(mgmt.api_calls[-1]["data"]) == {"project": "proj-1"}


def test_gemini_per_model_quota_uses_prod_when_daily_fails_and_absent_fraction_is_zero():
    exhausted = {"models": {"gemini-3-flash": {"apiProvider": GEMINI_API, "quotaInfo": {}}}}
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES},
        {DAILY_MODELS: (403, "no valid license"), PROD_MODELS: (200, exhausted)},
    )
    assert quota.read(mgmt, QuotaSource("antigravity", "Gemini Models")).remaining == 0.0
    assert [c["url"] for c in mgmt.api_calls] == [DAILY, DAILY_MODELS, PROD, PROD_MODELS]


def test_summary_group_still_wins_and_unmapped_groups_skip_the_model_endpoint():
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES},
        {DAILY: (200, AG_SUMMARY), DAILY_MODELS: (200, AG_MODELS)},
    )
    assert quota.read(mgmt, QuotaSource("antigravity", "Gemini Models")).remaining == pytest.approx(
        0.2
    )
    assert [c["url"] for c in mgmt.api_calls] == [DAILY]
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES},
        {DAILY: (200, AG_SUMMARY_NO_GEMINI), DAILY_MODELS: (200, AG_MODELS)},
    )
    with pytest.raises(quota.QuotaError, match="no quota group 'Other'"):
        quota.read(mgmt, QuotaSource("antigravity", "Other"))
    assert [c["url"] for c in mgmt.api_calls] == [DAILY, PROD]
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES},
        {DAILY: (200, AG_SUMMARY_NO_GEMINI), DAILY_MODELS: (200, {"models": None})},
    )
    with pytest.raises(quota.QuotaError, match="no quota group 'Gemini Models'"):
        quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))


def test_gemini_per_model_quota_ignores_tab_models_and_names_each_failing_endpoint():
    tab_only = {
        "models": {
            "tab_flash_lite_preview": {"apiProvider": GEMINI_API, "quotaInfo": {}},
            "gemini-3-flash": {"apiProvider": GEMINI_API, "quotaInfo": {"remainingFraction": 0.6}},
        }
    }
    mgmt = FakeManagement(
        {("GET", "auth-files"): AG_FILES},
        {DAILY: (200, AG_SUMMARY_NO_GEMINI), DAILY_MODELS: (200, tab_only)},
    )
    assert quota.read(mgmt, QuotaSource("antigravity", "Gemini Models")).remaining == 0.6
    mgmt = FakeManagement({("GET", "auth-files"): AG_FILES}, {DAILY: (200, AG_SUMMARY_NO_GEMINI)})
    with pytest.raises(quota.QuotaError) as err:
        quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))
    msg = str(err.value)
    assert "daily-cloudcode-pa summary: no quota group 'Gemini Models'" in msg
    assert "daily-cloudcode-pa models: HTTP 404" in msg
    assert "cloudcode-pa summary: HTTP 404" in msg and "cloudcode-pa models: HTTP 404" in msg
    assert "googleapis.com" not in msg


def test_go_null_slices_are_quota_errors_not_crashes():
    for files in ({"files": None}, None, {"files": [None]}):
        mgmt = FakeManagement({("GET", "auth-files"): files}, {})
        with pytest.raises(quota.QuotaError):
            quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))
    for summary in (
        {"groups": None},
        {"groups": [{"displayName": "Gemini Models", "buckets": None}]},
        None,
    ):
        mgmt = FakeManagement({("GET", "auth-files"): AG_FILES}, {DAILY: (200, summary)})
        with pytest.raises(quota.QuotaError, match="no quota group"):
            quota.read(mgmt, QuotaSource("antigravity", "Gemini Models"))
    for conf in (
        {"openai-compatibility": None},
        {"openai-compatibility": [{"base-url": "https://api.z.ai/x", "api-key-entries": None}]},
    ):
        mgmt = FakeManagement({("GET", "openai-compatibility"): conf}, {})
        with pytest.raises(quota.QuotaError):
            quota.read(mgmt, QuotaSource("zai"))
    for limit in (
        {"data": None},
        {"data": {"limits": None}},
        {"data": {"limits": [{"type": "CREDIT_LIMIT", "unit": "x"}]}},
    ):
        mgmt = FakeManagement(
            {("GET", "openai-compatibility"): ZAI_CONF}, {quota.ZAI_QUOTA_URL: (200, limit)}
        )
        with pytest.raises(quota.QuotaError, match="no CREDIT_LIMIT"):
            quota.read(mgmt, QuotaSource("zai"))


def test_missing_remaining_fraction_means_exhausted():
    # proto3 JSON omits zero-valued fields, so an absent remainingFraction is 0
    summary = {"groups": [{"displayName": "Gemini Models", "buckets": [{"window": "5h"}]}]}
    mgmt = FakeManagement({("GET", "auth-files"): AG_FILES}, {DAILY: (200, summary)})
    assert quota.read(mgmt, QuotaSource("antigravity", "Gemini Models")).remaining == 0.0


def test_account_selector_pins_one_credential():
    files = {
        "files": [
            {"provider": "antigravity", "auth_index": "a", "project_id": "p", "email": "low@g"},
            {"provider": "antigravity", "auth_index": "b", "project_id": "p", "email": "high@g"},
        ]
    }

    class Mgmt(FakeManagement):
        def _call(self, method, path, data):
            if path == "api-call":
                idx = json.loads(data)["auth_index"]
                body = {
                    "groups": [
                        {
                            "displayName": "Gemini Models",
                            "buckets": [
                                {"window": "5h", "remainingFraction": 0.1 if idx == "a" else 0.8}
                            ],
                        }
                    ]
                }
                return {"status_code": 200, "body": json.dumps(body)}
            return files

    st = quota.read(Mgmt({}, {}), QuotaSource("antigravity", "Gemini Models", account="low@g"))
    assert st.account == "low@g" and st.remaining == pytest.approx(0.1)


def test_one_bad_credential_does_not_hide_a_good_one():
    files = {
        "files": [
            {"provider": "antigravity", "auth_index": "bad", "project_id": "p", "email": "bad@g"},
            {"provider": "antigravity", "auth_index": "ok", "project_id": "p", "email": "ok@g"},
        ]
    }

    class Mgmt(FakeManagement):
        def _call(self, method, path, data):
            if path == "api-call":
                idx = json.loads(data)["auth_index"]
                if idx == "bad":
                    return {"status_code": 403, "body": "no license"}
                body = {
                    "groups": [
                        {
                            "displayName": "Gemini Models",
                            "buckets": [{"window": "5h", "remainingFraction": 0.6}],
                        }
                    ]
                }
                return {"status_code": 200, "body": json.dumps(body)}
            return files

    st = quota.read(Mgmt({}, {}), QuotaSource("antigravity", "Gemini Models"))
    assert st.account == "ok@g" and st.remaining == pytest.approx(0.6)


ZAI_CONF = {
    "openai-compatibility": [
        {
            "name": "openrouter",
            "base-url": "https://openrouter.ai/api/v1",
            "api-key-entries": [{"auth-index": "or1"}],
        },
        {
            "name": "zai",
            "base-url": "https://api.z.ai/api/coding/paas/v4",
            "api-key-entries": [{"auth-index": "z1"}],
        },
    ]
}
ZAI_LIMIT = {
    "code": 200,
    "data": {
        "limits": [
            {
                "type": "CREDIT_LIMIT",
                "unit": 3,
                "number": 5,
                "percentage": 1,
                "nextResetTime": 1789064327849,
            },
            {
                "type": "CREDIT_LIMIT",
                "unit": 6,
                "number": 1,
                "percentage": 54,
                "nextResetTime": 1789381606994,
            },
            {"type": "TIME_LIMIT", "unit": 5, "number": 1, "percentage": 99},
        ],
        "level": "pro",
    },
}


def test_zai_reads_credit_windows_only():
    mgmt = FakeManagement(
        {("GET", "openai-compatibility"): ZAI_CONF}, {quota.ZAI_QUOTA_URL: (200, ZAI_LIMIT)}
    )
    st = quota.read(mgmt, QuotaSource("zai"))
    assert st.account == "zai/z1"
    assert [(w.name, round(w.remaining, 2)) for w in st.windows] == [("5h", 0.99), ("weekly", 0.46)]
    assert st.remaining == pytest.approx(0.46)
    assert mgmt.api_calls[0]["auth_index"] == "z1"


def test_upstream_failure_is_a_quota_error():
    mgmt = FakeManagement(
        {("GET", "openai-compatibility"): ZAI_CONF},
        {quota.ZAI_QUOTA_URL: (401, {"msg": "bad key"})},
    )
    with pytest.raises(quota.QuotaError, match="HTTP 401"):
        quota.read(mgmt, QuotaSource("zai"))


def test_best_account_wins_when_several_credentials_exist():
    files = {
        "files": [
            {"provider": "antigravity", "auth_index": "a", "project_id": "p", "email": "low@g"},
            {"provider": "antigravity", "auth_index": "b", "project_id": "p", "email": "high@g"},
        ]
    }

    class Mgmt(FakeManagement):
        def _call(self, method, path, data):
            if path == "api-call":
                idx = json.loads(data)["auth_index"]
                frac = 0.1 if idx == "a" else 0.8
                body = {
                    "groups": [
                        {
                            "displayName": "Gemini Models",
                            "buckets": [{"window": "5h", "remainingFraction": frac}],
                        }
                    ]
                }
                return {"status_code": 200, "body": json.dumps(body)}
            return files

    st = quota.read(Mgmt({}, {}), QuotaSource("antigravity", "Gemini Models"))
    assert st.account == "high@g" and st.remaining == pytest.approx(0.8)


def _conn():
    from reviewsys import db as db_mod

    return db_mod.connect(":memory:")


class _Flaky(quota.Management):
    """First `fail_n` reads raise a QuotaError, later ones return `windows`."""

    def __init__(self, fail_n: int, windows):
        super().__init__()
        self.fail_n, self.windows, self.calls = fail_n, windows, 0

    def _call(self, method, path, data):
        self.calls += 1
        if self.calls <= self.fail_n:
            raise quota.QuotaError("management GET auth-files: timed out")
        if path == "auth-files":
            return {
                "files": [
                    {
                        "provider": "antigravity",
                        "auth_index": "a",
                        "project_id": "p",
                        "email": "a@g",
                    }
                ]
            }
        body = {
            "groups": [
                {
                    "displayName": "Gemini Models",
                    "buckets": [{"window": "5h", "remainingFraction": w} for w in self.windows],
                }
            ]
        }
        return {"status_code": 200, "body": json.dumps(body)}


def test_cached_reader_retries_then_uses_last_good_reading():
    conn = _conn()
    src = QuotaSource("antigravity", "Gemini Models")
    # first run: one timeout, retry succeeds, reading is cached
    ok = quota.cached_reader(conn, _Flaky(1, [0.8]))
    st = ok(src)
    assert st.remaining == pytest.approx(0.8) and st.account == "a@g"
    # second run: the proxy is stalled for good; the cached reading stands in
    down = quota.cached_reader(conn, _Flaky(99, [0.0]))
    st2 = down(src)
    assert st2.remaining == pytest.approx(0.8)
    assert st2.account.startswith("a@g (cached")
    # a fresh success replaces the cache
    st3 = quota.cached_reader(conn, _Flaky(0, [0.3]))(src)
    assert st3.remaining == pytest.approx(0.3)


def test_cached_reader_ignores_stale_readings():
    from reviewsys.db import kv_set, tx

    conn = _conn()
    src = QuotaSource("zai")
    with tx(conn):
        kv_set(
            conn,
            "quota.last:zai",
            json.dumps(
                {
                    "at": "2026-01-01T00:00:00Z",
                    "status": {
                        "account": "old",
                        "windows": [{"name": "5h", "remaining": 1.0, "reset_at": None}],
                    },
                }
            ),
        )
    with pytest.raises(quota.QuotaError, match="no reading under"):
        quota.cached_reader(conn, _Flaky(99, []))(src)
    # and the ladder then skips the rung rather than crashing
    c = quota.choose(LADDER, 0.15, quota.cached_reader(conn, _Flaky(99, [])))
    assert c.model is MUSE and [s.model for s in c.skipped] == [GEMINI.model, GLM.model]


PAGE = (
    "# TYPE vllm:num_requests_running gauge\n"
    'vllm:num_requests_running{model_name="m"} %s\n'
    'vllm:num_requests_waiting{model_name="m"} %s\n'
)
ENGINE = LocalEngine("http://engine/metrics", max_requests=8, pool="glimmer")
LOCAL = LaneModel("phase1-reviewer", "glimmer", "max", QuotaSource("local", account="b70"))


@pytest.mark.parametrize(
    ("running", "waiting", "left"), [(0, 0, 1.0), (4, 0, 0.5), (6, 2, 0.0), (9, 9, 0.0)]
)
def test_local_engine_capacity_is_the_free_share_of_its_requests(running, waiting, left):
    st = quota.read_local("b70", ENGINE, fetch=lambda url: PAGE % (running, waiting))
    assert st.remaining == left


def test_local_engine_with_review_lanes_waiting_has_no_room():
    def never(url: str) -> str:
        raise AssertionError("not asked")

    assert quota.read_local("b70", ENGINE, 1, fetch=never).remaining == 0.0


@pytest.mark.parametrize(
    "answer",
    [
        OSError("refused"),
        "<html>not metrics</html>",
        PAGE % (1, "??"),
        PAGE % ("NaN", 0),
        "vllm:num_requests_running 1",
    ],
)
def test_local_engine_down_or_unreadable_is_a_quota_error(answer):
    def fetch(url: str) -> str:
        if isinstance(answer, Exception):
            raise answer
        return answer

    with pytest.raises(quota.QuotaError):
        quota.read_local("b70", ENGINE, fetch=fetch)
    with pytest.raises(quota.QuotaError):
        quota.read_local("b70", None, fetch=fetch)


def test_local_rung_falls_to_the_next_model_when_down_or_busy(conn, cfg, monkeypatch):
    fallback = LaneModel("phase1-reviewer", "gpt-6.2-sol", "medium")
    ladder = (LOCAL, fallback)
    cfg = dataclasses.replace(cfg, local_engines={"b70": ENGINE})
    reader = lanepool.quota_reader(conn, cfg)
    pages: dict[str, Any] = {"page": PAGE % (1, 0)}

    def fetch(url: str) -> str:
        if pages["page"] is None:
            raise OSError("refused")
        return pages["page"]

    monkeypatch.setattr(quota, "_metrics_page", fetch)
    assert quota.choose(ladder, 0.15, reader).model is LOCAL
    pages["page"] = PAGE % (8, 0)
    assert quota.choose(ladder, 0.15, reader).model is fallback
    assert quota.choose(ladder, 0.0, reader).model is fallback
    pages["page"] = None
    assert quota.choose(ladder, 0.15, reader).model is fallback
    pages["page"] = PAGE % (0, 0)
    line = lanepool.line_dir(cfg.work_dir / "lane-slots", "glimmer")
    line.mkdir(parents=True)
    ticket = line / lanepool.ticket_name(lanepool.RANK_LIVE_REVIEWER, 1)
    ticket.touch()
    assert quota.choose(ladder, 0.15, reader).model is fallback
    ticket.unlink()
    assert quota.choose(ladder, 0.15, reader).model is LOCAL
