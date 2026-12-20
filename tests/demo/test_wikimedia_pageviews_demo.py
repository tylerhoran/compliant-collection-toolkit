"""Wikimedia pageviews demo: yearly segments, the 429 retry and the 404 article gap."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_wikimedia_pageviews_demo_details(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["wikimedia_pageviews"], tmp_path)
    assert res.error is None and res.manifest is not None
    # 2025-06-01..2026-06-30 is 395 days, for three articles that exist.
    assert res.record_counts == {"pageviews": 3 * 395}
    ok = [c["url"] for c in res.calls if c["status"] == 200]
    # Two yearly segments per existing article.
    assert len(ok) == 6 and sum("/2025060100/2026060100" in u for u in ok) == 3
    assert [c["status"] for c in res.calls].count(429) == 1
    gaps = res.manifest.gaps
    assert [g.reason for g in gaps] == ["no_data", "no_data"]
    assert {g.target for g in gaps} == {"en.wikipedia:Demo_City_heat_emergency_of_2025"}
