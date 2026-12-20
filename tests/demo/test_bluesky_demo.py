"""Bluesky demo specifics: both target kinds, gaps, dedupe, pseudonymized AT-URIs, vault."""

from __future__ import annotations

from pathlib import Path

from cct.core.compliance import Severity
from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_bluesky_demo_details(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["bluesky"], tmp_path)
    assert res.record_counts == {"post": 20}  # 21 collected (one repost), one found twice
    assert res.manifest is not None
    assert sorted(g.reason for g in res.manifest.gaps) == [
        "actor_not_found",
        "search_results_truncated",
    ]
    assert "deletion_lookup_vault" in res.real_report.codes(Severity.WARNING)
    for row in res.records["post"]:
        assert row["_key"].startswith("bluesky:post:p_")
        assert "did:plc" not in str(row)
