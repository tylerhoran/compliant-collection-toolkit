"""Tests for the Zeeschuimer import collectors, using SYNTHETIC NDJSON fixtures shaped like the
Zeeschuimer items 4CAT imports (tests/fixtures/zeeschuimer)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cct.collectors.base import CollectorEnv
from cct.collectors.zeeschuimer import mappers
from cct.collectors.zeeschuimer.collector import (
    IMPORT_COLLECTORS,
    InstagramImportCollector,
    LinkedInImportCollector,
    TikTokImportCollector,
    XImportCollector,
    ZeeschuimerImportCollector,
)
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, RunContext
from cct.core.rules import load_platform_rules, validate_rules_file
from cct.core.spec import ProjectSpec
from cct.core.state import StateStore
from tests.conftest import FIXTURES, RULES_DIR, TODAY
from tests.helpers import make_ctx

ZS = FIXTURES / "zeeschuimer"
FORBIDDEN_MARKERS = ("MEDIA_", "AVATAR_", "media.example.invalid", "avatars.example.invalid")


def ctx_for(
    cls: type[ZeeschuimerImportCollector],
    files: list[str],
    state: StateStore | None = None,
    start: str = "2026-03-01",
    end: str = "2026-03-31",
) -> RunContext:
    rules = load_platform_rules(RULES_DIR / "platforms" / f"{cls.platform}.yaml")
    spec = ProjectSpec.model_validate(
        {
            "project": {"title": "t", "institution": "Example University"},
            "sources": [
                {
                    "platform": cls.platform,
                    "targets": {"files": files},
                    "fields": list(rules.record_types[rules.default_record_type].allowed_fields),
                    "window": {"start": start, "end": end},
                }
            ],
        }
    )
    return make_ctx(spec, {cls.platform: rules}, state=state)


async def run(
    cls: type[ZeeschuimerImportCollector], ctx: RunContext
) -> tuple[list[dict[str, Any]], list[CursorUpdate]]:
    collector = await cls.create(CollectorEnv(cls.platform, ctx.rules, ctx.rules.limits, ctx.state))
    out = [o async for o in collector.collect(ctx)]
    await collector.aclose()
    recs = [o for o in out if not isinstance(o, CursorUpdate)]
    curs = [o for o in out if isinstance(o, CursorUpdate)]
    return recs, curs


def assert_no_media(recs: list[dict[str, Any]]) -> None:
    blob = json.dumps(recs)
    for marker in FORBIDDEN_MARKERS:
        assert marker not in blob, marker


def assert_schema(cls: type[ZeeschuimerImportCollector], recs: list[dict[str, Any]]) -> None:
    schema = cls.schemas[cls.record_type]
    for r in recs:
        data = {k for k in r if not k.startswith("_")}
        assert data == set(schema)
        assert r[TYPE_KEY] == cls.record_type


# ------------------------------------------------------------------------ Instagram


async def test_instagram_mapping_and_window() -> None:
    ctx = ctx_for(InstagramImportCollector, [str(ZS / "instagram.ndjson")])
    recs, _ = await run(InstagramImportCollector, ctx)
    by_id = {r["post_id"]: r for r in recs}
    # IGOLD is outside the window; IGAD is an ad (gap).
    assert set(by_id) == {"IGPOST1", "IGGRID"}
    p = by_id["IGPOST1"]
    assert p[KEY_KEY] == "instagram_import:post:IGPOST1"
    assert p["created_at"] == "2026-03-07T12:00:00Z"
    assert p["caption"] == "Synthetic spring post #spring #fixture"
    assert p["hashtags"] == ["spring", "fixture"]
    assert p["author_id"] == "9000001"
    assert p["author_username"] == "synthetic_ig_user"
    assert p["media_type"] == "mixed" and p["num_media"] == 2
    assert p["like_count"] == 42 and p["comment_count"] == 7 and p["likes_hidden"] is False
    assert p["usertags"] == ["tagged_synthetic"]
    assert p["coauthor_usernames"] == ["synthetic_coauthor"]
    assert p["location_name"] == "Synthetic Park"
    assert p["url"] == "https://www.instagram.com/p/IGPOST1"
    assert p["captured_at"] == "2026-04-02T12:00:00Z" == p[COLLECTED_AT_KEY]
    # Grid items have no taken_at; the date comes from the media pk (4CAT extract_timestamp).
    g = by_id["IGGRID"]
    assert g["created_at"] == "2026-03-20T12:00:00Z"
    assert g["is_partial"] is True and g["author_id"] == "9000001"
    assert_schema(InstagramImportCollector, recs)
    assert_no_media(recs)
    reasons = [(gap.reason, gap.target.rsplit(":", 1)[1]) for gap in ctx.gaps]
    assert ("unmappable_item", "4") in reasons


# ------------------------------------------------------------------------ TikTok


async def test_tiktok_mapping() -> None:
    ctx = ctx_for(TikTokImportCollector, [str(ZS / "tiktok.ndjson")])
    recs, _ = await run(TikTokImportCollector, ctx)
    assert [r["video_id"] for r in recs] == ["7300000000000000001", "7300000000000000002"]
    v = recs[0]
    assert v["created_at"] == "2026-03-10T12:00:00Z"
    assert v["author_username"] == "synthetic_tiktoker"
    assert v["author_id"] == "6800000000000000001"
    assert v["play_count"] == 2000 and v["like_count"] == 100
    assert v["hashtags"] == ["fyp", "synthetic"]
    assert v["challenges"] == ["fyp"]
    assert v["ai_label"] == "Creator labeled as AI-generated"
    assert v["is_duet"] is False and v["stickers"] == "hello world"
    assert v["music_title"] == "original sound"
    embedded = recs[1]
    assert embedded["author_username"] == "synthetic_tiktoker"
    assert embedded["author_id"] == "6800000000000000001"
    assert_schema(TikTokImportCollector, recs)
    assert_no_media(recs)
    assert ctx.gaps == []


# ------------------------------------------------------------------------ X


async def test_x_mapping_all_formats() -> None:
    ctx = ctx_for(XImportCollector, [str(ZS / "x.ndjson")])
    recs, _ = await run(XImportCollector, ctx)
    by_id = {r["tweet_id"]: r for r in recs}
    assert set(by_id) == {"1890000000000000001", "1890000000000000002"}  # third is pre-window
    t = by_id["1890000000000000001"]
    assert t["created_at"] == "2026-03-12T10:00:00Z"
    assert t["author_username"] == "synthetic_x" and t["author_id"] == "4400000001"
    assert t["author_verified"] == "Blue"
    assert t["impression_count"] == 1234
    assert t["hashtags"] == ["cct"]
    assert t["mentions"] == ["other_synthetic"]
    assert t["urls"] == ["https://example.org/article"]
    assert t["place_name"] == "Synthetic City, NL"
    assert t["is_reply"] is False and t["is_retweet"] is False
    r = by_id["1890000000000000002"]  # 2026 schema
    assert r["created_at"] == "2026-03-13T12:00:00Z"
    assert r["is_reply"] is True and r["replied_username"] == "synthetic_x"
    assert r["author_followers"] == 5 and r["like_count"] == 1
    assert_schema(XImportCollector, recs)
    assert_no_media(recs)
    blob = json.dumps(recs)
    assert "synthetic bio text" not in blob and "Synthetic Town" not in blob
    assert "52.1" not in blob  # no coordinates


# ------------------------------------------------------------------------ LinkedIn


async def test_linkedin_estimated_timestamp_and_gaps() -> None:
    ctx = ctx_for(LinkedInImportCollector, [str(ZS / "linkedin.ndjson")])
    recs, _ = await run(LinkedInImportCollector, ctx)
    # '2d' before a 2026-03-20 capture is in window; '3mo' is before it; 'Promoted' has no date.
    assert [r["post_id"] for r in recs] == ["7100000000000000001"]
    p = recs[0]
    assert p["created_at"] == "2026-03-18T12:00:00Z"
    assert p["created_at_label"] == "2d"
    assert p["author_username"] == "in/jane-synthetic-1"
    assert p["author_name"] == "Jane Synthetic"
    assert p["mentioned_usernames"] == ["sam-example"]
    assert p["mentioned_names"] == ["Sam Example"]
    assert p["hashtags"] == ["research"]
    assert p["reaction_like"] == 5 and p["reaction_praise"] == 2 and p["reaction_count"] == 7
    assert (
        p["post_url"] == "https://www.linkedin.com/feed/update/urn:li:activity:7100000000000000001"
    )
    assert_schema(LinkedInImportCollector, recs)
    assert_no_media(recs)
    blob = json.dumps(recs)
    assert "SHE_HER" not in blob and "job title" not in blob
    assert [g.reason for g in ctx.gaps] == ["missing_timestamp"]


def test_linkedin_time_ago() -> None:
    assert mappers.linkedin_time_ago("18h • ") == 18 * 3600
    assert mappers.linkedin_time_ago("3mo") == 3 * 30.4375 * 86400
    assert mappers.linkedin_time_ago("Promoted") is None
    assert mappers.linkedin_time_ago("5 weird") is None


# ------------------------------------------------------------------------ gaps & resume


async def test_bad_lines_and_wrong_platform_gaps() -> None:
    ctx = ctx_for(InstagramImportCollector, [str(ZS / "mixed.ndjson"), "does/not/exist.ndjson"])
    recs, _ = await run(InstagramImportCollector, ctx)
    assert [r["post_id"] for r in recs] == ["IGPOST1"]
    by_reason: dict[str, list[str]] = {}
    for g in ctx.gaps:
        by_reason.setdefault(g.reason, []).append(g.target)
    assert sorted(t.rsplit(":", 1)[1] for t in by_reason["invalid_line"]) == ["2", "3", "4", "5"]
    assert len(by_reason["wrong_platform"]) == 1
    wrong = next(g for g in ctx.gaps if g.reason == "wrong_platform")
    assert "tiktok.com" in wrong.detail and "twitter.com" in wrong.detail
    assert by_reason["file_not_found"] == ["does/not/exist.ndjson"]
    # Gap details never echo item content.
    assert all("Synthetic" not in g.detail for g in ctx.gaps)


async def test_resume_from_line_checkpoint() -> None:
    path = str(ZS / "instagram.ndjson")
    state = StateStore(":memory:")
    ctx = ctx_for(InstagramImportCollector, [path], state=state)
    recs, curs = await run(InstagramImportCollector, ctx)
    assert len(recs) == 2
    final = curs[-1]
    assert final.scope == "instagram_import:line"
    assert final.key == str(Path(path).resolve()) and final.value == 4
    # Simulate the pipeline committing only the cursor after line 1.
    state.set_checkpoints([(final.scope, final.key, 1)])
    ctx2 = ctx_for(InstagramImportCollector, [path], state=state)
    recs2, curs2 = await run(InstagramImportCollector, ctx2)
    assert [r["post_id"] for r in recs2] == ["IGGRID"]
    assert curs2[-1].value == 4
    # Fully processed: nothing re-read, no duplicate gaps, no new cursor.
    state.set_checkpoints([(final.scope, final.key, 4)])
    ctx3 = ctx_for(InstagramImportCollector, [path], state=state)
    recs3, curs3 = await run(InstagramImportCollector, ctx3)
    assert recs3 == [] and curs3 == [] and ctx3.gaps == []


async def test_exists_returns_all_keys() -> None:
    c = InstagramImportCollector()
    keys = ["instagram_import:post:A", "instagram_import:post:B"]
    assert await c.exists(keys) == set(keys)


# ------------------------------------------------------------------------ other mappers


def test_other_mappers_drop_media() -> None:
    truth = mappers.map_truth(
        {
            "id": "1",
            "created_at": "2026-03-05T10:00:00.000Z",
            "content": "<p>hi</p>",
            "account": {
                "id": "9",
                "username": "synth",
                "display_name": "S",
                "avatar": "AVATAR_x",
                "verified": False,
                "followers_count": 3,
                "following_count": 4,
            },
            "media_attachments": [{"type": "image", "url": "MEDIA_1"}],
            "tags": [{"name": "tag"}],
        },
        {},
    )
    assert truth["created_at"] == "2026-03-05T10:00:00Z" and truth["hashtags"] == ["tag"]
    weibo = mappers.map_weibo(
        {
            "idstr": "5",
            "mblogid": "Abc",
            "created_at": "Thu Mar 05 10:00:00 +0800 2026",
            "text_raw": "微博 #话题#",
            "user": {"idstr": "77", "screen_name": "synth", "avatar_hd": "AVATAR_w"},
            "pic_ids": ["p"],
            "pic_infos": {"p": {"largest": {"url": "MEDIA_w"}}},
            "region_name": "发布于 北京",
        },
        {},
    )
    assert weibo["created_at"] == "2026-03-05T02:00:00Z"
    assert weibo["hashtags"] == ["话题"] and weibo["ip_region"] == "北京"
    with pytest.raises(mappers.UnmappableItem):
        mappers.map_douyin({"ZS_collected_from_embed": True, "cellRoom": {"rawdata": {"x": 1}}}, {})
    assert_no_media([truth, weibo])


# ------------------------------------------------------------------------ contract & rules


@pytest.mark.parametrize("cls", IMPORT_COLLECTORS, ids=lambda c: c.platform)
def test_rules_match_schema_and_need_review(cls: type[ZeeschuimerImportCollector]) -> None:
    rules = load_platform_rules(RULES_DIR / "platforms" / f"{cls.platform}.yaml")
    assert rules.platform == cls.platform == cls.name
    assert rules.status == "needs_review" or rules.signoff is not None
    assert rules.target_kinds == ["files"]
    assert set(rules.record_types) == set(cls.schemas) == {cls.record_type}
    rt = rules.record_types[cls.record_type]
    assert set(rt.allowed_fields) == set(cls.schemas[cls.record_type])
    assert rt.key_fields == [cls.key_field]
    assert cls.platform in mappers.MAPPERS
    assert validate_rules_file(rules, TODAY) == []
    forbidden = ("avatar", "image_url", "video_url", "media_url", "thumbnail", "email", "latlong")
    assert not [f for f in rt.allowed_fields if any(x in f for x in forbidden)]


def test_every_import_rules_file_is_blocked_or_signed_off() -> None:
    files = sorted((RULES_DIR / "platforms").glob("*_import.yaml"))
    assert len(files) >= len(IMPORT_COLLECTORS)
    for path in files:
        r = load_platform_rules(path)
        assert r.status == "needs_review" or r.signoff is not None, path.name


def test_douban_rules_fail_closed() -> None:
    rules = load_platform_rules(RULES_DIR / "platforms" / "douban.yaml")
    assert rules.status == "needs_review"
    assert validate_rules_file(rules, TODAY) == []
