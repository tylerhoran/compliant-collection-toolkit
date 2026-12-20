"""Zeeschuimer import demos: media URLs never reach the output, and the export's bad lines
become gaps."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from cct.collectors.zeeschuimer.collector import IMPORT_COLLECTORS
from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios

PLATFORMS = [c.platform for c in IMPORT_COLLECTORS]
MARKERS = ("MEDIA_", "AVATAR_", "example.invalid")
# Platforms whose export includes an item the mapper deliberately does not import.
EXTRA_GAP = {
    "instagram_import": "unmappable_item",
    "x_import": "unmappable_item",
    "douyin_import": "unmappable_item",
    "xiaohongshu_import": "unmappable_item",
    "linkedin_import": "missing_timestamp",
    "pinterest_import": "missing_timestamp",
}


@pytest.mark.parametrize("platform", PLATFORMS)
async def test_import_demo_strips_media_and_records_gaps(platform: str, tmp_path: Path) -> None:
    export = Path(load_scenarios()[platform].spec["sources"][0]["targets"]["files"][0])
    assert any(m in export.read_text(encoding="utf-8") for m in ("MEDIA_", "AVATAR_"))
    res = await run_demo(load_scenarios()[platform], tmp_path)
    assert res.error is None and res.manifest is not None
    assert sum(res.record_counts.values()) == 17
    assert res.calls == []  # file import: no requests at all
    rows = [r for out in res.manifest.outputs for r in pq.read_table(out).to_pylist()]
    blob = json.dumps(rows, default=str, ensure_ascii=False)
    assert not [m for m in MARKERS if m in blob]
    reasons = sorted(g.reason for g in res.manifest.gaps)
    expected = ["invalid_line", "wrong_platform"]
    if platform in EXTRA_GAP:
        expected.append(EXTRA_GAP[platform])
    assert reasons == sorted(expected)
