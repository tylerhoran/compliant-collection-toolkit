"""Tumblr demo: the api_key query parameter never appears in the request log."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_tumblr_demo_redacts_api_key_and_records_gap(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["tumblr"], tmp_path)
    assert res.calls and all("api_key=" in c["url"] for c in res.calls)
    assert not any("demo-key" in c["url"] for c in res.calls)
    assert res.manifest is not None
    assert [g.reason for g in res.manifest.gaps] == ["target_not_found"]
    assert res.manifest.sources[0].duplicates_skipped == 1
