"""Recorded-response tests for the TikTok Research API collector (no live API calls)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.tiktok_research.collector import (
    API_BASE,
    CLIENT_KEY_ENV,
    CLIENT_SECRET_ENV,
    TikTokResearchCollector,
    build_query,
    date_chunks,
)
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import PlatformRules, load_platform_rules
from cct.core.spec import ProjectSpec
from cct.core.state import StateStore
from cct.stages.ratelimit import QuotaLedger
from tests.conftest import RULES_DIR, fixture_json
from tests.helpers import make_ctx

KEY = "awtestclientkey"
SECRET = "test-secret-should-never-leak"
P = "tiktok_research"
SEARCH_ID = "7201388084379271726"


def fx(name: str) -> Any:
    return fixture_json(P, name)


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(CLIENT_KEY_ENV, raising=False)
    monkeypatch.delenv(CLIENT_SECRET_ENV, raising=False)


@pytest.fixture
def tt_rules() -> dict[str, PlatformRules]:
    return {P: load_platform_rules(Path(RULES_DIR / "platforms" / f"{P}.yaml"))}


def make_spec(
    queries: list[str],
    fields: Any = None,
    start: str = "2023-10-01",
    end: str = "2023-11-15",
) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "TikTok test", "institution": "Example University"},
            "sources": [
                {
                    "platform": P,
                    "targets": {"queries": queries},
                    "fields": fields
                    or {"video": ["video_id", "create_time"], "comment": ["comment_id", "text"]},
                    "window": {"start": start, "end": end},
                }
            ],
        }
    )


class Sleeps:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, s: float) -> None:
        self.calls.append(s)


def make_collector(
    state: StateStore, rules: dict[str, PlatformRules], daily: int | None = None
) -> TikTokResearchCollector:
    limits = rules[P].limits
    if daily is not None:
        limits = limits.model_copy(update={"daily_quota_units": daily})
    ledger = QuotaLedger(
        P, "acct", limits, state, safety_margin=0.0, now=lambda: datetime(2026, 12, 19, tzinfo=UTC)
    )
    return TikTokResearchCollector(
        KEY,
        SECRET,
        ledger,
        page_sizes=limits.page_sizes,
        retry_sleep=0,
        sleep=Sleeps(),
        clock=lambda: 1_000_000.0,
        today=lambda: date(2026, 12, 19),
    )


def body(request: httpx.Request) -> dict[str, Any]:
    return json.loads(request.content)


def mock_api(router: respx.MockRouter) -> dict[str, respx.Route]:
    token = router.post("/oauth/token/").respond(json=fx("token.json"))

    def videos(request: httpx.Request) -> httpx.Response:
        b = body(request)
        if b["start_date"] != "20231001":
            return httpx.Response(200, json=fx("video_query_empty.json"))
        if b.get("search_id") == SEARCH_ID and b.get("cursor") == 100:
            return httpx.Response(200, json=fx("video_query_page2.json"))
        return httpx.Response(200, json=fx("video_query_page1.json"))

    def comments(request: httpx.Request) -> httpx.Response:
        b = body(request)
        if b["video_id"] != 7290000000000000001:
            return httpx.Response(200, json=fx("comments_empty.json"))
        if b.get("cursor") == 2:
            return httpx.Response(200, json=fx("comments_page2.json"))
        return httpx.Response(200, json=fx("comments_page1.json"))

    return {
        "token": token,
        "videos": router.post("/research/video/query/").mock(side_effect=videos),
        "comments": router.post("/research/video/comment/list/").mock(side_effect=comments),
    }


async def collect(c: TikTokResearchCollector, ctx) -> list[Any]:
    return [item async for item in c.collect(ctx)]


def records(out: list[Any], rtype: str) -> list[dict[str, Any]]:
    return [o for o in out if isinstance(o, dict) and o[TYPE_KEY] == rtype]


def test_build_query_and_chunks() -> None:
    cond = lambda q: build_query(q)["and"][0]  # noqa: E731
    assert cond("#Hiking") == {
        "operation": "EQ",
        "field_name": "hashtag_name",
        "field_values": ["Hiking"],
    }
    assert cond("@creator")["field_name"] == "username"
    assert cond("climate change")["field_values"] == ["climate change"]
    assert cond("region:us") == {
        "operation": "EQ",
        "field_name": "region_code",
        "field_values": ["US"],
    }
    assert cond("hashtag:#fyp")["field_values"] == ["fyp"]
    assert cond("note: colons stay keywords")["field_name"] == "keyword"
    chunks = date_chunks(date(2023, 10, 1), date(2023, 11, 15))
    assert chunks == [
        (date(2023, 10, 1), date(2023, 10, 30)),
        (date(2023, 10, 31), date(2023, 11, 15)),
    ]
    assert all((b - a).days < 30 for a, b in date_chunks(date(2023, 1, 1), date(2023, 12, 31)))


async def test_collects_videos_and_comments(tt_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        routes = mock_api(router)
        ctx = make_ctx(make_spec(["#hiking"]), tt_rules)
        out = await collect(make_collector(ctx.state, tt_rules), ctx)
        first = body(routes["videos"].calls[0].request)
        fields = routes["videos"].calls[0].request.url.params["fields"]
        token_req = routes["token"].calls[0].request
        assert routes["token"].call_count == 1  # token reused across calls
        for call in router.calls:
            assert SECRET not in str(call.request.url)
            if call.request.url.path != "/v2/oauth/token/":
                assert call.request.headers["Authorization"].startswith("Bearer clt.")

    assert b"grant_type=client_credentials" in token_req.content
    assert token_req.headers["Content-Type"] == "application/x-www-form-urlencoded"
    assert first["query"] == {
        "and": [{"operation": "EQ", "field_name": "hashtag_name", "field_values": ["hiking"]}]
    }
    assert (first["start_date"], first["end_date"], first["max_count"]) == (
        "20231001",
        "20231030",
        100,
    )
    assert "voice_to_text" in fields and "username" in fields

    videos = records(out, "video")
    # Video 2 (2023-09-29) is outside the window.
    assert [v["video_id"] for v in videos] == ["7290000000000000001", "7290000000000000003"]
    v = videos[0]
    assert v[KEY_KEY] == "tiktok_research:video:7290000000000000001"
    assert v["create_time"] == "2023-10-05T10:00:00Z"
    assert v["username"] == "creator_one" and v["hashtag_names"] == ["hiking", "autumn"]
    assert v["music_id"] == "6800000000000000001" and v["view_count"] == 15200
    assert videos[1]["voice_to_text"] is None

    comments = records(out, "comment")
    # The 2024 comment is outside the window; page 2 is followed via cursor.
    assert [c["comment_id"] for c in comments] == ["7290100000000000001", "7290100000000000003"]
    assert comments[0]["video_id"] == "7290000000000000001"
    assert comments[0]["create_time"] == "2023-10-05T12:46:40Z"
    assert ctx.gaps == []

    # Quota: chunk1 2 pages + chunk2 1 page + comments (2 pages for v1, 1 for v3) = 6
    assert ctx.state.quota_used(P, "acct", date(2026, 12, 19), "units") == 6
    cps = {(o.scope, o.key): o.value for o in out if isinstance(o, CursorUpdate)}
    assert cps[(f"{P}:chunk_done", "#hiking|20231001|20231030")] is True
    assert cps[(f"{P}:chunk_done", "#hiking|20231031|20231115")] is True


async def test_resume_from_cursor_and_search_id(tt_rules) -> None:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        routes = mock_api(router)
        ctx = make_ctx(make_spec(["#hiking"], fields={"video": ["video_id"]}), tt_rules)
        ctx.state.set_checkpoints(
            [
                (
                    f"{P}:video_page",
                    "#hiking|20231001|20231030",
                    {"cursor": 100, "search_id": SEARCH_ID},
                ),
                (f"{P}:chunk_done", "#hiking|20231031|20231115", True),
            ]
        )
        out = await collect(make_collector(ctx.state, tt_rules), ctx)
        assert routes["videos"].call_count == 1
        b = body(routes["videos"].calls[0].request)
        assert not routes["comments"].called
    assert (b["cursor"], b["search_id"]) == (100, SEARCH_ID)
    assert [v["video_id"] for v in records(out, "video")] == ["7290000000000000003"]


async def test_comment_cursor_resume(tt_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        mock_api(router)
        ctx = make_ctx(make_spec(["#hiking"]), tt_rules)
        ctx.state.set_checkpoints([(f"{P}:comments_cursor", "7290000000000000001", 2)])
        out = await collect(make_collector(ctx.state, tt_rules), ctx)
    assert [c["comment_id"] for c in records(out, "comment")] == ["7290100000000000003"]


async def test_quota_exhaustion_records_gap_and_stops(tt_rules) -> None:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        mock_api(router)
        ctx = make_ctx(make_spec(["#hiking", "@other"]), tt_rules)
        out = await collect(make_collector(ctx.state, tt_rules, daily=2), ctx)
    gaps = [g for g in ctx.gaps if g.reason == "quota_exhausted"]
    assert len(gaps) == 1 and "query:#hiking" in gaps[0].target and "query:@other" in gaps[0].target
    # Video page 1 was processed but its first video's comments were not finished.
    assert not [o for o in out if isinstance(o, CursorUpdate) and o.scope.endswith("chunk_done")]


async def test_rate_limit_retries_then_gives_up(tt_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.post("/oauth/token/").respond(json=fx("token.json"))
        route = router.post("/research/video/query/")
        route.side_effect = [
            httpx.Response(429, json=fx("error_rate_limit.json")),
            httpx.Response(200, json=fx("video_query_empty.json")),
            httpx.Response(200, json=fx("video_query_empty.json")),
        ]
        ctx = make_ctx(make_spec(["#hiking"], fields={"video": ["video_id"]}), tt_rules)
        await collect(make_collector(ctx.state, tt_rules), ctx)
        assert route.call_count == 3
    assert ctx.gaps == []

    with respx.mock(base_url=API_BASE) as router:
        router.post("/oauth/token/").respond(json=fx("token.json"))
        router.post("/research/video/query/").respond(429, json=fx("error_rate_limit.json"))
        ctx = make_ctx(make_spec(["#hiking"], fields={"video": ["video_id"]}), tt_rules)
        await collect(make_collector(ctx.state, tt_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]


async def test_api_error_gap_continues_with_next_chunk(tt_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.post("/oauth/token/").respond(json=fx("token.json"))
        route = router.post("/research/video/query/")
        route.side_effect = [
            httpx.Response(400, json=fx("error_invalid_params.json")),
            httpx.Response(200, json=fx("video_query_empty.json")),
        ]
        ctx = make_ctx(make_spec(["#hiking"], fields={"video": ["video_id"]}), tt_rules)
        out = await collect(make_collector(ctx.state, tt_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["api_error"]
    assert ctx.gaps[0].start == "2023-10-01T00:00:00Z"
    done = [o.key for o in out if isinstance(o, CursorUpdate) and o.scope.endswith("chunk_done")]
    assert done == ["#hiking|20231031|20231115"]


async def test_token_refresh_on_401(tt_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        token = router.post("/oauth/token/").respond(json=fx("token.json"))
        route = router.post("/research/video/query/")
        route.side_effect = [
            httpx.Response(
                401, json={"error": {"code": "access_token_invalid", "message": "", "log_id": "x"}}
            ),
            httpx.Response(200, json=fx("video_query_empty.json")),
            httpx.Response(200, json=fx("video_query_empty.json")),
        ]
        ctx = make_ctx(make_spec(["#hiking"], fields={"video": ["video_id"]}), tt_rules)
        await collect(make_collector(ctx.state, tt_rules), ctx)
        assert token.call_count == 2
    assert ctx.gaps == []


async def test_auth_failure_gap(tt_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.post("/oauth/token/").respond(401, json=fx("token_error.json"))
        ctx = make_ctx(make_spec(["#hiking"]), tt_rules)
        out = await collect(make_collector(ctx.state, tt_rules), ctx)
    assert out == []
    assert [g.reason for g in ctx.gaps] == ["auth_failed"]
    assert SECRET not in ctx.gaps[0].detail


async def test_exists_returns_all_keys(tt_rules) -> None:
    keys = ["tiktok_research:video:1", "tiktok_research:comment:2"]
    with respx.mock(base_url=API_BASE) as router:
        c = make_collector(StateStore(":memory:"), tt_rules)
        assert await c.exists(keys) == set(keys)
        assert not router.calls


def test_requires_credentials(monkeypatch: pytest.MonkeyPatch, tt_rules) -> None:
    with pytest.raises(CollectorUnavailable):
        TikTokResearchCollector("", SECRET, None)  # type: ignore[arg-type]
    with pytest.raises(CollectorUnavailable):
        TikTokResearchCollector.from_env(lambda a: None)
    monkeypatch.setenv(CLIENT_KEY_ENV, KEY)
    with pytest.raises(CollectorUnavailable):
        TikTokResearchCollector.from_env(lambda a: None)
    monkeypatch.setenv(CLIENT_SECRET_ENV, SECRET)
    assert isinstance(TikTokResearchCollector.from_env(lambda a: None), TikTokResearchCollector)


def test_schema_covers_rules(tt_rules) -> None:
    for rtype, rt in tt_rules[P].record_types.items():
        assert set(rt.allowed_fields) == set(TikTokResearchCollector.schemas[rtype])
