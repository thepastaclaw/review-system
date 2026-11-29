"""The backport tracker's view of a backport PR, as review evidence (`backport_tracker`).

backportsys publishes its map of Bitcoin Core PRs for Dash (thepastaclaw/backport-status,
`data/map.json`): each upstream PR's status (`done`, `skipped` for one the Dash tracking sheet
marks DNM, Did Not Merge, ...), and the plan's prerequisite edges with what Dash lacks
("remaining commits ... Dash has only 97a965d98f via dashpay/dash#6240"). Without it a reviewer
asked dashpay/dash#8260 (bitcoin#26008) to "complete the required bitcoin#27920 prerequisite",
a PR Dash took only in part on purpose (knst, 2026-11-29). For each upstream PR the pull
request names, the evidence carries its status and its prerequisites' (prompts explain how to
use it). Best effort: no map, or no mention, adds nothing.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

from .late import UPSTREAM_REF

log = logging.getLogger(__name__)

DEFAULT_URL = "https://raw.githubusercontent.com/thepastaclaw/backport-status/main/data/map.json"
UPSTREAM = "bitcoin/bitcoin"
CACHE_S = 3600
FETCH_TIMEOUT_S = 20
MAX_PRS = 12  # upstream PRs a pull request's evidence covers
MAX_NOTE = 400


def cache_path(cache_dir: Path, url: str) -> Path:
    """One cache file per map URL (two repos' maps never share one)."""
    return cache_dir / f"{hashlib.sha256(url.encode()).hexdigest()[:16]}.json"


def load(url: str, cache: Path, *, now: float | None = None) -> dict[str, Any] | None:
    """The map, from `cache` when it is under an hour old, else fetched (and cached); a stale
    cache when the fetch fails. A failed fetch also freshens the stale copy's clock, so runs
    in the next hour do not each wait out a dead source. None when there is neither."""
    now = time.time() if now is None else now
    try:
        if now - cache.stat().st_mtime < CACHE_S:
            return _as_map(json.loads(cache.read_text()))
    except (OSError, ValueError):
        pass
    if not url.startswith(("https://", "file://")):
        log.warning("backport tracker %s: only https:// and file:// are read", url)
        return None
    try:
        with urllib.request.urlopen(url, timeout=FETCH_TIMEOUT_S) as res:
            raw = res.read()
        data = _as_map(json.loads(raw))
        if data is None:
            raise ValueError("not a JSON object")
        cache.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=cache.parent, suffix=".tmp")  # concurrent writers
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(raw)
            os.replace(tmp, cache)
        finally:
            Path(tmp).unlink(missing_ok=True)
        return data
    except Exception as exc:
        log.warning("backport tracker %s unavailable: %s", url, exc)
    try:
        stale = _as_map(json.loads(cache.read_text()))
        os.utime(cache, (now, now))  # back off for an hour
        return stale
    except (OSError, ValueError):
        return None


def _as_map(data: Any) -> dict[str, Any] | None:
    return data if isinstance(data, dict) else None


# the bare refs of a batch list right after a bitcoin ref: ", #29254, partial #29228"
_LIST_TAIL = re.compile(r"\s*(?:,|and)\s*(?:(?:partial|finish)\s+)?#(\d+)\b")


def mentioned(text: str) -> list[int]:
    """Upstream (bitcoin/bitcoin) PR numbers `text` names, in order: `bitcoin#N`,
    `bitcoin/bitcoin#N`, a pull-request link, and the bare `#N` that follow a bitcoin
    reference on the same line, as Dash's batch titles have it ("backport: bitcoin#29251,
    #29254, partial #29228")."""
    seen: dict[int, None] = {}
    for line in text.splitlines():
        for m in UPSTREAM_REF.finditer(line):
            repo = (m.group(1) or m.group(3) or "").lower()
            if repo in ("bitcoin", UPSTREAM) and "/issues/" not in m.group(0):
                seen[int(m.group(2) or m.group(4))] = None
                pos = m.end()
                while tail := _LIST_TAIL.match(line, pos):
                    seen[int(tail.group(1))] = None
                    pos = tail.end()
    return list(seen)


def dnm(node: dict[str, Any]) -> bool:
    """The Dash tracking sheet marks the upstream PR DNM (Did Not Merge)."""
    return "dnm" in str(node.get("sheet_status") or "").lower()


def _status(node: dict[str, Any] | None) -> dict[str, Any]:
    if node is None:
        return {"status": "not in the tracker"}
    out: dict[str, Any] = {"status": node.get("status"), "reason": node.get("reason")}
    if dnm(node):
        out["dnm"] = True
    batch = node.get("batch") or {}
    if isinstance(batch, dict) and batch.get("dash_pr"):
        out["dash_pr"] = f"dashpay/dash#{batch['dash_pr']}"
    return out


def evidence(data: dict[str, Any], text: str, source: str) -> dict[str, Any] | None:
    """What the map says about the upstream PRs `text` names and their prerequisites."""
    refs = mentioned(text)[:MAX_PRS]
    if not refs:
        return None
    nodes = {
        int(n["number"]): n
        for n in data.get("nodes") or ()
        if isinstance(n, dict) and n.get("repo") == UPSTREAM and str(n.get("number")).isdigit()
    }
    edges: dict[int, list[dict[str, Any]]] = {}
    for e in data.get("edges") or ():
        if isinstance(e, dict) and isinstance(e.get("from"), int):
            edges.setdefault(e["from"], []).append(e)
    prs = []
    for n in refs:
        entry = {"pr": f"bitcoin#{n}", **_status(nodes.get(n))}
        prereqs: dict[int, dict[str, Any]] = {}
        for e in edges.get(n, ()):
            to = e.get("to")
            if not isinstance(to, int):
                continue
            note = str(e.get("evidence") or "")
            if to in prereqs:  # every edge's note: the one saying what Dash lacks may come last
                p = prereqs[to]
                if note and note not in p["note"]:
                    p["note"] = f"{p['note']}; {note}"[: 2 * MAX_NOTE]
                    p["kind"] = f"{p['kind']},{e.get('kind')}"
                continue
            prereqs[to] = {
                "pr": f"bitcoin#{to}",
                "kind": e.get("kind"),
                "note": note[:MAX_NOTE],
                **_status(nodes.get(to)),
            }
        if prereqs:
            entry["prerequisites"] = list(prereqs.values())
        prs.append(entry)
    return {"source": source, "generated_at": data.get("generated_at"), "prs": prs}
