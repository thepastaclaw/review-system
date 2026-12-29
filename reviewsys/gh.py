"""Thin, typed wrapper over the `gh` CLI.

Every call runs with GODEBUG=netdns=go so a wedged macOS system resolver
cannot stall the pipeline (2026-09-01 incident). Failures are classified as
transient (retryable) or contract (not retryable) so callers can decide.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Callable, Sequence
from typing import Any

from .models import FailKind, ReviewError

GhRunner = Callable[
    [Sequence[str], str | None, int],
    subprocess.CompletedProcess[bytes] | subprocess.CompletedProcess[str],
]

_TRANSIENT_MARKERS = (
    "error connecting to",
    "timeout",
    "timed out",
    "500",
    "502",
    "503",
    "504",
    "connection refused",
    "rate limit",
    "secondary rate limit",
    "connection reset",
    "eof",
    "tls handshake",
    "no such host",
)


def _default_runner(
    argv: Sequence[str], stdin: str | None, timeout: int, extra_env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[bytes]:
    env = {
        **os.environ,
        "GODEBUG": "netdns=go",
        "GH_PROMPT_DISABLED": "1",
        "NO_COLOR": "1",
        **(extra_env or {}),
    }
    return subprocess.run(
        list(argv),
        input=stdin.encode("utf-8") if stdin is not None else None,
        capture_output=True,
        timeout=timeout,
        env=env,
        check=False,
    )


def env_runner(extra_env: dict[str, str]) -> GhRunner:
    """The default runner with `extra_env` set (a replay's read-only GH_TOKEN)."""
    return lambda argv, stdin, timeout: _default_runner(argv, stdin, timeout, extra_env)


GRAPHQL_MUTATION = re.compile(r"(^|[^A-Za-z0-9_])mutation\b")


def read_only_runner(inner: GhRunner | None = None) -> GhRunner:
    """A runner that refuses every call that could change GitHub (a non-GET REST call, a
    GraphQL mutation, any subcommand but `api` reads and `pr diff`). Used by `reviewsys
    replay`, which must be unable to post however the code paths it exercises are wired."""
    run = inner or _default_runner

    def runner(
        argv: Sequence[str], stdin: str | None, timeout: int
    ) -> subprocess.CompletedProcess[bytes] | subprocess.CompletedProcess[str]:
        args = list(argv)[1:]
        writes = False
        if args[:2] == ["api", "graphql"]:
            # every query field (gh sends the last), never one read from a file or stdin
            queries = [a.removeprefix("query=") for a in args if a.startswith("query=")]
            writes = "--input" in args or any(
                q.startswith("@") or GRAPHQL_MUTATION.search(q) for q in queries
            )
        elif args[:1] == ["api"]:
            method = args[args.index("--method") + 1] if "--method" in args else "GET"
            writes = method.upper() != "GET" or "--input" in args
        elif args[:2] != ["pr", "diff"]:
            writes = True  # only `api` reads and `pr diff` are known to be read-only
        if writes:
            return subprocess.CompletedProcess(
                argv, 1, "", f"read-only gh: refused {' '.join(args[:4])}"
            )
        return run(argv, stdin, timeout)

    return runner


def _error_detail(stdout: str) -> str:
    """The `errors` of an API error response, which gh prints to stdout and leaves out of its
    own message (`gh: Unprocessable Entity (HTTP 422)`)."""
    try:
        data = json.loads(stdout)
    except ValueError:
        return ""
    errors = data.get("errors") if isinstance(data, dict) else None
    if not isinstance(errors, list):
        return ""
    return "; ".join(
        str(e.get("message") or json.dumps(e)) if isinstance(e, dict) else str(e) for e in errors
    )


class Gh:
    def __init__(
        self, bin_path: str = "gh", runner: GhRunner | None = None, *, default_timeout: int = 120
    ) -> None:
        self.bin = bin_path
        self.runner = runner or _default_runner
        self.default_timeout = default_timeout

    def run(
        self,
        *args: str,
        stdin: str | None = None,
        timeout: int | None = None,
        errors: str = "strict",
    ) -> str:
        argv = [self.bin, *args]
        try:
            proc = self.runner(argv, stdin, timeout or self.default_timeout)
        except subprocess.TimeoutExpired as exc:
            raise ReviewError(FailKind.INFRA, f"gh {' '.join(args[:3])} timed out") from exc
        except OSError as exc:
            raise ReviewError(FailKind.FATAL, f"cannot execute gh: {exc}") from exc
        # Decode at the call boundary: API/JSON stays strict, while repository diffs
        # may contain arbitrary blob bytes even when Git renders them as text hunks.
        stdout = (
            proc.stdout.decode("utf-8", errors=errors)
            if isinstance(proc.stdout, bytes)
            else proc.stdout
        )
        stderr = (
            proc.stderr.decode("utf-8", errors=errors)
            if isinstance(proc.stderr, bytes)
            else proc.stderr
        )
        if proc.returncode != 0:
            err = (stderr or stdout or "").strip()
            kind = (
                FailKind.INFRA
                if any(m in err.lower() for m in _TRANSIENT_MARKERS)
                else FailKind.CONTRACT
            )
            detail = _error_detail(stdout or "")
            if detail and detail not in err:
                err = f"{err}: {detail}"
            raise ReviewError(kind, f"gh {' '.join(args[:3])} rc={proc.returncode}: {err[:400]}")
        return stdout

    def json(self, *args: str, stdin: str | None = None, timeout: int | None = None) -> Any:
        out = self.run(*args, stdin=stdin, timeout=timeout)
        if not out.strip():
            return None
        try:
            return json.loads(out)
        except json.JSONDecodeError as exc:
            raise ReviewError(
                FailKind.CONTRACT, f"gh {' '.join(args[:3])} returned non-JSON: {out[:200]}"
            ) from exc

    def api(
        self,
        endpoint: str,
        *,
        method: str = "GET",
        body: dict[str, Any] | None = None,
        paginate: bool = False,
        jq: str | None = None,
        timeout: int | None = None,
    ) -> Any:
        args = ["api", endpoint, "--method", method]
        if paginate:
            args += ["--paginate", "--slurp"] if jq is None else ["--paginate"]
        if jq:
            args += ["--jq", jq]
        stdin = None
        if body is not None:
            args += ["--input", "-"]
            stdin = json.dumps(body)
        data = self.json(*args, stdin=stdin, timeout=timeout)
        if (
            paginate
            and jq is None
            and isinstance(data, list)
            and data
            and isinstance(data[0], list)
        ):
            return [row for page in data for row in page]
        return data

    def graphql(
        self, query: str, variables: dict[str, Any] | None = None, *, timeout: int | None = None
    ) -> Any:
        vars_dict = variables or {}
        if any(
            isinstance(v, dict | list) or (isinstance(v, str) and len(v) > 32_768)
            for v in vars_dict.values()
        ):
            data = self.json(
                "api",
                "graphql",
                "--input",
                "-",
                stdin=json.dumps({"query": query, "variables": vars_dict}),
                timeout=timeout,
            )
        else:
            args = ["api", "graphql", "-f", f"query={query}"]
            for k, v in vars_dict.items():
                flag = "-F" if isinstance(v, int | bool) else "-f"
                args += [flag, f"{k}={json.dumps(v) if isinstance(v, bool) else v}"]
            data = self.json(*args, timeout=timeout)
        if isinstance(data, dict) and data.get("errors"):
            raise ReviewError(
                FailKind.CONTRACT, f"graphql errors: {json.dumps(data['errors'])[:400]}"
            )
        return data.get("data") if isinstance(data, dict) else data
