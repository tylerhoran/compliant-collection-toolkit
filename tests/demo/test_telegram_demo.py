"""Telegram demo specifics: FloodWait rotation without duplicates, message-id gap."""

from __future__ import annotations

from pathlib import Path

from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios


async def test_telegram_demo_details(tmp_path: Path) -> None:
    res = await run_demo(load_scenarios()["telegram"], tmp_path)
    assert res.record_counts == {"message": 18}
    assert res.manifest is not None
    assert [g.reason for g in res.manifest.gaps] == ["message_ids_missing"]
    history = [c for c in res.calls if c["url"].startswith("messages.getHistory")]
    assert [c["status"] for c in history] == [420, 200, 200]
    assert "min_id=405" in history[1]["url"] and "session demo-b" in history[1]["url"]
    assert res.calls == [c for c in res.calls if c["method"] == "MTPROTO"]
