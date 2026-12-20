"""Every catalog collector has an offline demo that runs cleanly end to end."""

from __future__ import annotations

from pathlib import Path

import pytest

from cct.catalog import COLLECTORS
from cct.core.compliance import Severity
from cct.core.rules import load_all_platform_rules
from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios

SCENARIOS = load_scenarios()


def test_every_collector_has_a_demo() -> None:
    assert set(COLLECTORS) - set(SCENARIOS) == set()


@pytest.mark.parametrize("platform", sorted(SCENARIOS))
async def test_demo_runs(platform: str, tmp_path: Path) -> None:
    sc = SCENARIOS[platform]
    res = await run_demo(sc, tmp_path)
    assert res.error is None, res.error
    assert res.manifest is not None and res.manifest.status != "failed"
    assert sum(res.record_counts.values()) >= 15, res.record_counts
    # Every request was answered by a replay route (599 marks an unmatched request).
    assert all(c["status"] != 599 for c in res.calls), res.calls
    # The real verdict is reported; needs_review platforms are blocked for real use.
    rules = load_all_platform_rules()[platform]
    if rules.status == "needs_review":
        assert "platform_needs_review" in res.real_report.codes(Severity.ERROR)
        assert res.status_overridden
    # Pseudonymized fields never hold raw values in the output.
    pseudo = set(sc.spec["privacy"]["pseudonymize"])
    for rows in res.records.values():
        for row in rows:
            for f in pseudo & set(row):
                v = row[f]
                vals = v if isinstance(v, list) else [v]
                assert all(x is None or str(x).startswith("p_") for x in vals), (f, v)
    assert res.docs and all(t.startswith("<!--") or "DRAFT" in t for t in res.docs.values())
