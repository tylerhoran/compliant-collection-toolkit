"""Reddit demo specifics: blocked for real use, truncated comment branch, deleted post."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_reddit_demo_details(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["reddit"], tmp_path)
    assert res.status_overridden == (
        res.real_report.ok is False
        and any(f.code == "platform_needs_review" for f in res.real_report.errors)
    )
    assert res.record_counts == {"post": 8, "comment": 13}
    assert res.manifest is not None
    gaps = {g.reason: g for g in res.manifest.gaps}
    assert set(gaps) == {"comments_truncated", "deleted_or_removed"}
    assert gaps["comments_truncated"].target == "t3_dmo002"
    listing = [c for c in res.calls if "/new" in c["url"]]
    assert len(listing) == 3
    assert not any("morechildren" in c["url"] for c in res.calls)
