"""Recorded-response tests for the YouTube collector (no live API calls)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.youtube.collector import API_BASE, YouTubeCollector
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.state import StateStore
from cct.stages.ratelimit import QuotaLedger
from tests.conftest import fixture_json, mutate
from tests.helpers import make_ctx

API_KEY = "AIza-test-key-should-never-leak"


def yt(name: str) -> Any:
    return fixture_json("youtube", name)


def make_collector(state: StateStore, rules, daily: int | None = None) -> YouTubeCollector:
    limits = rules["youtube"].limits
    if daily is not None:
        limits = limits.model_copy(update={"daily_quota_units": daily})
    ledger = QuotaLedger(
        "youtube",
        "acct",
        limits,
        state,
        safety_margin=0.0,
        now=lambda: datetime(2026, 12, 19, 12, tzinfo=UTC),
    )
    return YouTubeCollector(API_KEY, ledger, page_sizes=limits.page_sizes, retry_sleep=0)


async def collect(collector: YouTubeCollector, ctx) -> list[Any]:
    return [item async for item in collector.collect(ctx)]


async def test_collects_videos_and_comments_in_window(mock_api, yt_spec, rules) -> None:
    ctx = make_ctx(yt_spec, rules)
    c = make_collector(ctx.state, rules)
    out = await collect(c, ctx)
    records = [o for o in out if not isinstance(o, CursorUpdate)]
    videos = [r for r in records if r[TYPE_KEY] == "video"]
    comments = [r for r in records if r[TYPE_KEY] == "comment"]

    assert [v["video_id"] for v in videos] == ["vid_inwin_02", "vid_inwin_03"]
    assert videos[0]["view_count"] == 15230 and videos[0]["tags"] == ["news", "bulletin"]
    assert videos[1]["like_count"] is None
    # Description links: tracking parameter and trailing period dropped, then de-duplicated.
    assert videos[0]["urls"] == ["https://www.example-news.org/story"]
    assert videos[1]["urls"] is None
    # cmt_B is after the window and excluded; cmt_C is on page 2.
    assert [c["comment_id"] for c in comments] == ["cmt_A", "cmt_C"]
    assert comments[0]["author_channel_id"] == "UCviewer1xxxxxxxxxxxxxxx"
    assert comments[0][KEY_KEY] == "youtube:comment:cmt_A"
    assert {g.reason for g in ctx.gaps} == {"comments_disabled"}

    # Quota: channels 1 + playlist 2 pages + videos 1 + threads (2 pages + 1 failed call) = 7
    used = ctx.state.quota_used("youtube", "acct", datetime(2026, 12, 19).date(), "units")
    assert used == 7


async def test_api_key_only_in_header(mock_api, yt_spec, rules) -> None:
    ctx = make_ctx(yt_spec, rules)
    await collect(make_collector(ctx.state, rules), ctx)
    for call in mock_api.calls:
        assert API_KEY not in str(call.request.url)
        assert call.request.headers["X-Goog-Api-Key"] == API_KEY


async def test_never_calls_search(mock_api, yt_spec, rules) -> None:
    ctx = make_ctx(yt_spec, rules)
    await collect(make_collector(ctx.state, rules), ctx)
    assert all("/search" not in str(call.request.url) for call in mock_api.calls)


async def test_resume_skips_finished_videos(mock_api, yt_spec, rules) -> None:
    ctx = make_ctx(yt_spec, rules)
    ctx.state.set_checkpoints([("youtube:video_done", "vid_inwin_02", True)])
    out = await collect(make_collector(ctx.state, rules), ctx)
    vids = [o["video_id"] for o in out if isinstance(o, dict) and o[TYPE_KEY] == "video"]
    assert vids == ["vid_inwin_03"]


async def test_comment_page_cursor_resume(mock_api, yt_spec, rules) -> None:
    ctx = make_ctx(yt_spec, rules)
    ctx.state.set_checkpoints([("youtube:comments_page", "vid_inwin_02", "CPAGE2")])
    out = await collect(make_collector(ctx.state, rules), ctx)
    comments = [o["comment_id"] for o in out if isinstance(o, dict) and o[TYPE_KEY] == "comment"]
    assert comments == ["cmt_C"]


async def test_quota_exhaustion_records_gap_and_stops(mock_api, yt_spec, rules) -> None:
    ctx = make_ctx(yt_spec, rules)
    out = await collect(make_collector(ctx.state, rules, daily=4), ctx)
    gaps = [g for g in ctx.gaps if g.reason == "quota_exhausted"]
    assert len(gaps) == 1 and "channel:@examplenews" in gaps[0].target
    # Video records may have been emitted, but no video is marked done without its comments.
    done = [o for o in out if isinstance(o, CursorUpdate) and o.scope == "youtube:video_done"]
    assert done == []


async def test_server_quota_error_is_handled(yt_spec, rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/channels").respond(403, json=yt("error_quota_exceeded.json"))
        ctx = make_ctx(yt_spec, rules)
        await collect(make_collector(ctx.state, rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["quota_exhausted"]


async def test_channel_not_found(yt_spec, rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/channels").respond(json={"items": []})
        ctx = make_ctx(yt_spec, rules)
        out = await collect(make_collector(ctx.state, rules), ctx)
    assert out == []
    assert [g.reason for g in ctx.gaps] == ["channel_not_found"]


async def test_retries_server_errors(yt_spec, rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/channels")
        route.side_effect = [httpx.Response(503, json={}), httpx.Response(200, json={"items": []})]
        ctx = make_ctx(yt_spec, rules)
        await collect(make_collector(ctx.state, rules), ctx)
        assert route.call_count == 2


async def test_direct_video_target_outside_window(yt_spec, rules) -> None:
    spec = mutate(
        yt_spec,
        **{
            "sources.0.targets": {"videos": ["vid_inwin_02"]},
            "sources.0.window": {"start": "2026-06-01", "end": "2026-06-30"},
        },
    )
    with respx.mock(base_url=API_BASE) as router:
        router.get("/videos").respond(json=yt("videos_list.json"))
        ctx = make_ctx(spec, rules)
        out = await collect(make_collector(ctx.state, rules), ctx)
    assert not [o for o in out if isinstance(o, dict)]
    assert [g.reason for g in ctx.gaps] == ["outside_window"]


async def test_videos_only_skips_comment_calls(mock_api, yt_spec, rules) -> None:
    spec = mutate(yt_spec, **{"sources.0.fields": {"video": ["video_id"]}})
    ctx = make_ctx(spec, rules)
    await collect(make_collector(ctx.state, rules), ctx)
    assert all("/commentThreads" not in str(c.request.url) for c in mock_api.calls)


async def test_exists(yt_spec, rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/videos").respond(json={"items": [{"id": "v1"}]})
        router.get("/comments").respond(json={"items": []})
        c = make_collector(StateStore(":memory:"), rules)
        alive = await c.exists(["youtube:video:v1", "youtube:video:v2", "youtube:comment:c1"])
    assert alive == {"youtube:video:v1"}


def test_requires_api_key(rules) -> None:
    with pytest.raises(CollectorUnavailable):
        YouTubeCollector("", None)
    with pytest.raises(CollectorUnavailable):
        YouTubeCollector.from_env(lambda a: None)


def test_schema_covers_rules(rules) -> None:
    for rtype, rt in rules["youtube"].record_types.items():
        assert set(rt.allowed_fields) == set(YouTubeCollector.schemas[rtype])


def test_error_messages_are_plain_text() -> None:
    import httpx

    from cct.collectors.youtube.collector import _error_reason

    resp = httpx.Response(
        403,
        json={
            "error": {
                "message": 'The <code><a href="/x">videoId</a></code> has &quot;comments&quot; off',
                "errors": [{"reason": "commentsDisabled"}],
            }
        },
    )
    assert _error_reason(resp) == ("commentsDisabled", 'The videoId has "comments" off')
