"""X demo: recent search's 7-day limit is a gap; both paging tokens are followed."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_x_demo_gaps_and_pagination(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["x"], tmp_path)
    assert res.manifest is not None
    gaps = {g.reason: g for g in res.manifest.gaps}
    assert set(gaps) == {"outside_recent_search_range", "account_not_found"}
    assert gaps["outside_recent_search_range"].start == "2026-12-01T00:00:00Z"
    assert any("next_token=" in c["url"] for c in res.calls)
    assert any("pagination_token=" in c["url"] for c in res.calls)
    assert not any("demo-bearer-token" in c["url"] for c in res.calls)
