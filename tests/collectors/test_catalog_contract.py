"""Every catalog collector must match its rules file and the Collector protocol."""

from __future__ import annotations

import inspect

import pytest

from cct.catalog import COLLECTORS
from cct.core.rules import PlatformRules, validate_rules_file
from cct.sinks.base import LOGICAL_TO_ARROW
from tests.conftest import TODAY


@pytest.mark.parametrize("platform", sorted(COLLECTORS))
def test_collector_contract(platform: str, rules: dict[str, PlatformRules]) -> None:
    cls = COLLECTORS[platform]
    assert cls.platform == platform == cls.name
    for attr in ("display_name", "api_name", "version", "source_api_version"):
        assert getattr(cls, attr), f"{platform}: {attr} missing"
    assert inspect.iscoroutinefunction(cls.create)
    assert inspect.isasyncgenfunction(cls.collect)
    assert inspect.iscoroutinefunction(cls.exists)

    assert platform in rules, f"no rules/platforms/{platform}.yaml"
    r = rules[platform]
    assert set(r.record_types) == set(cls.schemas)
    for rtype, rt in r.record_types.items():
        schema = cls.schemas[rtype]
        assert set(rt.allowed_fields) == set(schema), f"{platform}.{rtype} fields differ"
        assert set(schema.values()) <= set(LOGICAL_TO_ARROW)


@pytest.mark.parametrize("platform", sorted(COLLECTORS))
def test_rules_file_valid(platform: str, rules: dict[str, PlatformRules]) -> None:
    assert validate_rules_file(rules[platform], TODAY) == []


def test_every_active_platform_has_a_collector(rules: dict[str, PlatformRules]) -> None:
    for name, r in rules.items():
        if r.status == "active":
            assert name in COLLECTORS, f"{name} is active but has no catalog collector"
