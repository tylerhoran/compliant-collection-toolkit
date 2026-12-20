from __future__ import annotations

from pathlib import Path

from cct.core.compliance import check
from cct.core.rules import find_policy, load_all_platform_rules
from cct.core.spec import IRBStatus
from cct.study.presets import DEFAULT_PRESET, PRESETS, get_preset, preset_spec
from tests.conftest import TODAY


def test_default_preset_is_the_ukraine_news_study() -> None:
    p = get_preset(DEFAULT_PRESET)
    assert set(p.platforms) == {"telegram", "youtube", "bluesky"}
    assert "Ukraine" in p.research_question


def test_window_is_last_full_days_ending_yesterday() -> None:
    p = get_preset("ukraine_news")
    start, end = p.window(TODAY)
    assert end.isoformat() == "2026-12-19" and (end - start).days + 1 == p.window_days


def test_every_preset_builds_a_spec_that_passes_with_signed_rules(signed_rules_dir: Path) -> None:
    rules = load_all_platform_rules(signed_rules_dir)
    for key, preset in PRESETS.items():
        spec = preset_spec(preset, TODAY, "/tmp/study-data")
        assert spec.project.irb.status == IRBStatus.PENDING
        assert spec.outputs.path == "/tmp/study-data"
        report = check(spec, rules, find_policy(spec.project.institution, signed_rules_dir), TODAY)
        assert report.ok, (key, [e.code for e in report.errors])
        assert "irb_pending" in report.codes("warning")
        # Every collected identifier field is pseudonymized; raw identifiers are never kept.
        assert not spec.privacy.retain_raw_identifiers
        for src in spec.sources:
            rt = rules[src.platform].record_types
            for rtype, fields in src.fields_by_type(
                rules[src.platform].default_record_type
            ).items():
                for f in set(fields) & set(rt[rtype].identifier_fields):
                    assert f in spec.privacy.pseudonymize, (key, src.platform, f)


def test_targets_are_institutional_and_explained() -> None:
    for preset in PRESETS.values():
        assert preset.checked
        for src in preset.sources:
            assert src.why and any(src.targets.values())
            # No search queries on social platforms: only the organizations' own feeds.
            if src.platform in {"telegram", "youtube", "bluesky"}:
                assert "queries" not in src.targets


def test_unsigned_rules_block_the_preset(signed_rules_dir: Path) -> None:
    rules = load_all_platform_rules(signed_rules_dir)
    bsky = rules["bluesky"]
    rules["bluesky"] = bsky.model_copy(update={"reviews": []})
    spec = preset_spec(get_preset("ukraine_news"), TODAY)
    report = check(spec, rules, find_policy(spec.project.institution, signed_rules_dir), TODAY)
    assert not report.ok and "platform_review_unsigned" in report.codes("error")


def test_per_day_budget_sets_a_cap_per_target_for_the_whole_window() -> None:
    p = get_preset("ukraine_news")
    for src in p.sources:
        assert src.per_day, src.platform
        assert p.per_target_cap(src.platform) == src.per_day * p.window_days
    assert get_preset("ukraine_attention").per_target_cap("mediacloud") is None


def test_state_amplification_names_only_its_institutional_channels(
    signed_rules_dir: Path,
) -> None:
    p = get_preset("state_amplification")
    assert p.platforms == ["telegram"]
    channels = p.sources[0].targets["channels"]
    # Every target is named and labelled; nothing outside the target list is named.
    assert set(p.named_accounts) == {"telegram"}
    assert list(p.named_accounts["telegram"]) == channels
    assert set(p.sources[0].labels) == set(channels)
    assert "institution" in p.named_justification
    spec = preset_spec(p, TODAY)
    assert {"fwd_from_id", "fwd_from_source"} <= set(spec.privacy.pseudonymize)
    rules = load_all_platform_rules(signed_rules_dir)
    report = check(spec, rules, find_policy(spec.project.institution, signed_rules_dir), TODAY)
    assert report.ok and "named_accounts_irb_review" in report.codes("warning")
