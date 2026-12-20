"""VK demo: every call is charged to the monthly ledger; a closed wall is a gap."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_vk_demo_gap_and_counts(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["vk"], tmp_path)
    assert res.manifest is not None
    assert [g.reason for g in res.manifest.gaps] == ["access_denied"]
    assert res.record_counts == {"post": 13, "comment": 15}
    assert not any("demo-access-token" in c["url"] for c in res.calls)
