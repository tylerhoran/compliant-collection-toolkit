from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from cct.core.rules import (
    PlatformRules,
    find_policy,
    load_all_platform_rules,
    validate_rules_file,
)
from tests.conftest import RULES_DIR, TODAY


def test_repo_rules_are_valid(rules: dict[str, PlatformRules]) -> None:
    assert set(rules) >= {"youtube", "telegram"}
    for r in rules.values():
        assert validate_rules_file(r, TODAY) == []
        assert r.file_sha256 and len(r.file_sha256) == 64


def test_every_rule_cites_a_source(rules: dict[str, PlatformRules]) -> None:
    for r in rules.values():
        assert r.sources
        for url in [*r.sources, *r.citations.values()]:
            assert url.startswith("https://")


def test_uncited_limit_is_a_problem(rules: dict[str, PlatformRules]) -> None:
    yt = rules["youtube"].model_copy(deep=True)
    yt.citations.pop("limits.daily_quota_units")
    problems = validate_rules_file(yt, TODAY)
    assert any("daily_quota_units" in p for p in problems)


def test_stale_rules_is_a_problem(rules: dict[str, PlatformRules]) -> None:
    yt = rules["youtube"]
    problems = validate_rules_file(yt, yt.last_reviewed + timedelta(days=181))
    assert any("days old" in p for p in problems)


def test_future_review_is_a_problem(rules: dict[str, PlatformRules]) -> None:
    yt = rules["youtube"]
    assert validate_rules_file(yt, yt.last_reviewed - timedelta(days=1))


def test_record_type_subsets_enforced() -> None:
    data = yaml.safe_load((RULES_DIR / "platforms" / "telegram.yaml").read_text())
    data["record_types"]["message"]["identifier_fields"].append("not_a_field")
    with pytest.raises(ValidationError, match="not in allowed_fields"):
        PlatformRules.model_validate(data)


def test_duplicate_platform_rejected(tmp_path: Path) -> None:
    (tmp_path / "platforms").mkdir()
    src = (RULES_DIR / "platforms" / "telegram.yaml").read_text()
    (tmp_path / "platforms" / "a.yaml").write_text(src)
    (tmp_path / "platforms" / "b.yaml").write_text(src)
    with pytest.raises(ValueError, match="duplicate"):
        load_all_platform_rules(tmp_path)


def test_find_policy_case_insensitive() -> None:
    assert find_policy("example university", RULES_DIR) is not None
    assert find_policy("Nowhere College", RULES_DIR) is None


def test_youtube_rules_match_verified_values(rules: dict[str, PlatformRules]) -> None:
    yt = rules["youtube"]
    assert yt.limits.daily_quota_units == 10000
    assert yt.limits.separate_buckets == {"search.list": 100}
    assert yt.retention.max_days == 30
    assert "search.list" not in yt.limits.method_costs


def test_telegram_prohibits_ml_training(rules: dict[str, PlatformRules]) -> None:
    assert "ml_training" in rules["telegram"].prohibited_uses
