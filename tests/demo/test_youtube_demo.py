"""YouTube demo specifics: paging stops before the window, quota spend, comments-disabled gap."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_youtube_demo_details(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["youtube"], tmp_path)
    assert res.record_counts == {"video": 9, "comment": 14}
    assert res.manifest is not None
    assert [g.reason for g in res.manifest.gaps] == ["comments_disabled"]
    playlist_calls = [c for c in res.calls if "/playlistItems" in c["url"]]
    assert len(playlist_calls) == 3  # third page predates the window, so paging stops
    assert not any("search" in c["url"] for c in res.calls)
