"""Config loading: the slot knobs that bound live concurrency."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from reviewsys import config as cfg_mod


def _write(tmp_path: Path, skills_dir: Path, scheduling: str) -> Path:
    toml = cfg_mod.DEFAULT_TOML.replace("max_concurrent = 2", scheduling, 1).replace(
        'skills = "~/Projects/skills"', f'skills = "{skills_dir}"'
    )
    p = tmp_path / "config.toml"
    p.write_text(toml)
    return p


def test_default_toml_is_two_plus_one(tmp_path, skills_dir):
    c = cfg_mod.load(_write(tmp_path, skills_dir, "max_concurrent = 2"))
    assert (c.max_concurrent, c.priority_overflow) == (2, 1)
    assert c.max_concurrent + c.priority_overflow == 3


def test_slot_values_are_clamped_not_rejected(tmp_path, skills_dir):
    p = _write(tmp_path, skills_dir, "max_concurrent = 0")
    assert cfg_mod.load(p).max_concurrent == 1  # 0 would stall the pipeline outright
    p.write_text(p.read_text().replace("priority_overflow = 1", "priority_overflow = -3", 1))
    assert cfg_mod.load(p).priority_overflow == 0


def test_scaling_and_paging_defaults(tmp_path, skills_dir):
    c = cfg_mod.load(_write(tmp_path, skills_dir, "max_concurrent = 2"))
    assert c.account_scale_max == 0
    assert c.account_reserves == {}
    assert c.page_target == "channel:C0AEQ5D7SJ3"
    assert c.page_mentions == ("UCW1VE04T",)


def test_a_box_config_without_the_new_keys_still_scales_and_pages(tmp_path, skills_dir):
    """The live config.toml predates these keys; the code defaults must apply."""
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    text = "\n".join(
        line
        for line in p.read_text().splitlines()
        if not line.startswith(("account_scale_max", "page_target", "page_mentions"))
    )
    p.write_text(text)
    c = cfg_mod.load(p)
    assert (c.account_scale_max, c.page_target) == (0, "channel:C0AEQ5D7SJ3")
    assert c.page_mentions == ("UCW1VE04T",)


def test_a_single_mention_string_is_one_mention(tmp_path, skills_dir):
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    p.write_text(
        p.read_text().replace('page_mentions = ["UCW1VE04T"]', 'page_mentions = "UCW1VE04T"')
    )
    assert cfg_mod.load(p).page_mentions == ("UCW1VE04T",)


def test_max_runs_defaults_to_a_safety_cap_and_is_clamped(tmp_path, skills_dir):
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    assert cfg_mod.load(p).max_runs == 30
    p.write_text(p.read_text().replace("max_runs = 30", "max_runs = -4", 1))
    assert cfg_mod.load(p).max_runs == 0, "negative reads as no cap, never a crash loop"
    # the box config.toml predates the key: the code default applies
    p.write_text(p.read_text().replace("max_runs = -4\n", "", 1))
    assert cfg_mod.load(p).max_runs == 30


def test_event_retention_defaults_to_forever_and_parses(tmp_path, skills_dir):
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    assert cfg_mod.load(p).event_retention_days == 0
    p.write_text(p.read_text().replace("event_days = 0", "event_days = 45", 1))
    assert cfg_mod.load(p).event_retention_days == 45
    p.write_text(p.read_text().replace("event_days = 45", "event_days = -5", 1))
    assert cfg_mod.load(p).event_retention_days == 0
    # a box config written before the key existed keeps events forever too
    lines = [ln for ln in p.read_text().splitlines() if not ln.startswith("event_days")]
    p.write_text("\n".join(lines))
    assert cfg_mod.load(p).event_retention_days == 0


def test_deferral_filing_allowlist(tmp_path, skills_dir):
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    d = cfg_mod.load(p).deferral
    assert d.may_file("dashpay/platform") and d.may_file("DashPay/rust-dashcore")
    assert not d.may_file("bitcoin/bitcoin")
    # a box config.toml predating the section files in dashpay repos, as a fresh one does
    head, _, _ = p.read_text().partition("[deferral]")
    p.write_text(head)
    assert cfg_mod.load(p).deferral.may_file("dashpay/platform")
    p.write_text(head + '[deferral]\nfile_owners = []\nfile_repos = ["bitcoin/bitcoin"]\n')
    d = cfg_mod.load(p).deferral
    assert d.may_file("bitcoin/bitcoin") and not d.may_file("dashpay/platform")
    # a bare string is one owner, not one per letter
    p.write_text(head + '[deferral]\nfile_owners = "dashpay"\n')
    assert cfg_mod.load(p).deferral.file_owners == ("dashpay",)


def test_tracking_cutoff_is_normalized_and_validated(tmp_path, skills_dir):
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    assert cfg_mod.load(p).deferral.tracking_required_since == ""  # unset: recorded at start
    base = p.read_text()
    p.write_text(
        base.replace(
            "file_repos = []",
            'file_repos = []\ntracking_required_since = "2026-10-17T02:00:00+02:00"',
        )
    )
    assert cfg_mod.load(p).deferral.tracking_required_since == "2026-10-17T00:00:00Z"
    p.write_text(
        base.replace("file_repos = []", 'file_repos = []\ntracking_required_since = "soon"')
    )
    with pytest.raises(ValueError, match="tracking_required_since"):
        cfg_mod.load(p)


def test_review_like_reviews_a_box_only_repo_exactly_like_its_skills_repo(tmp_path, skills_dir):
    raw = json.loads((skills_dir / "config.json").read_text())
    raw["repos"][0].update(upstream_repos=["acme/upstream"], sister_repos=["acme/sister"])
    raw["specialists"][0]["phase2_exclude_repos"] = ["dashpay/platform"]
    raw["review_model_policy"]["phase1"]["specialists"] = ["security-auditor"]
    (skills_dir / "config.json").write_text(json.dumps(raw))
    p = _write(tmp_path, skills_dir, "max_concurrent = 2")
    text = p.read_text().replace(
        "[context]\n", '[context]\nbackport_tracker = { "dashpay/platform" = "https://t" }\n', 1
    )
    p.write_text(text)
    plain = cfg_mod.load(p)
    assert plain.repo("acme/private-thing") is None
    p.write_text(
        text
        + '\n[review_like]\n"acme/private-thing" = "DashPay/Platform"\n'
        + '"acme/no-base" = "dashpay/nope"\n"dashpay/grovedb" = "dashpay/platform"\n'
    )
    c = cfg_mod.load(p)
    alias, base = c.repo("acme/private-thing"), c.repo("dashpay/platform")
    assert alias is not None and base is not None
    assert (alias.skill_path, alias.enabled, alias.upstream_repos, alias.sister_repos) == (
        base.skill_path,
        True,
        ("acme/upstream",),
        ("acme/sister",),
    )
    assert "acme/private-thing" in c.enabled_repos
    assert [s.id for s in c.specialists_for("acme/private-thing")] == [
        s.id for s in c.specialists_for("dashpay/platform")
    ]
    assert c.phase2_excluded_specialists("acme/private-thing") == frozenset({"security-auditor"})
    assert c.context.backport_tracker["acme/private-thing"] == "https://t"
    # a base the skills config does not list is not reviewed at all (never ad hoc), and a
    # repository with a skills entry of its own keeps it
    assert c.repo("acme/no-base") is None and "acme/no-base" not in c.enabled_repos
    assert c.repo("dashpay/grovedb") == plain.repo("dashpay/grovedb")
    p.write_text(text + '\n[review_like]\n"acme/private-thing" = "platform"\n')
    with pytest.raises(ValueError, match="owner/name"):
        cfg_mod.load(p)


def test_local_engines(cfg, tmp_path):
    path = tmp_path / "config.toml"
    base = path.read_text()
    assert cfg.local_engines == {}
    path.write_text(base + '\n[local_engines.b70]\nmetrics_url = "http://h:8000/metrics"\n')
    assert cfg_mod.load(path).local_engines == {
        "b70": cfg_mod.LocalEngine("http://h:8000/metrics", 10, "")
    }
    path.write_text(path.read_text() + 'pool = "glimmer"\n')
    assert cfg_mod.load(path).lane_pools["glimmer"] == 4
    path.write_text(base + "\n[local_engines.b70]\nmax_requests = 4\n")
    with pytest.raises(ValueError, match="metrics_url"):
        cfg_mod.load(path)
