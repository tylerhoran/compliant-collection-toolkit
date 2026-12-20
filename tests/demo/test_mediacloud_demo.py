"""Media Cloud demo: paging, the throttled page retry, quota ledger and the undated-story gap."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_mediacloud_demo_details(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["mediacloud"], tmp_path)
    assert res.error is None and res.manifest is not None
    assert res.record_counts == {"story": 22}
    statuses = [c["status"] for c in res.calls]
    assert statuses.count(429) == 1 and len(statuses) == 6
    assert all("story-list" in c["url"] for c in res.calls)
    assert [g.reason for g in res.manifest.gaps] == ["missing_publish_date"]
    # Metadata only: no story text column, and the pre-window story was dropped.
    rows = res.records["story"]
    assert "text" not in rows[0]
    assert all("2026-06-01" <= str(r["publish_date"]) <= "2026-08-31" for r in rows)
