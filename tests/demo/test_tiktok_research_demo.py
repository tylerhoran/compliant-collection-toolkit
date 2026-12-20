"""TikTok Research demo: token request first, two 30-day query chunks, one comment gap."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_tiktok_research_demo_token_and_chunks(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["tiktok_research"], tmp_path)
    assert res.calls[0]["url"].endswith("/v2/oauth/token/")
    queries = [c for c in res.calls if "/research/video/query/" in c["url"]]
    assert len(queries) == 3  # chunk 1 (two pages) + chunk 2
    assert res.record_counts == {"video": 12, "comment": 16}
    assert res.manifest is not None
    assert [g.reason for g in res.manifest.gaps] == ["api_error"]
