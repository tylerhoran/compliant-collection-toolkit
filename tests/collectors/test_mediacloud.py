"""Recorded-response tests for the Media Cloud collector (no live API calls)."""

from __future__ import annotations

from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.mediacloud.collector import API_BASE, API_KEY_ENV, MediaCloudCollector
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import load_platform_rules
from cct.core.spec import ProjectSpec
from tests.conftest import ROOT, fixture_json
from tests.helpers import make_ctx

API_KEY = "mc-test-key-should-never-leak"
TOKEN2 = "eyJzb3J0IjogWzE3MDk1NTE3NTMxMjNdfQ=="
SID1 = "9f734354744a651e9b99e4fcd93ee9eaee12ed134ba74dcda13b30234f528535"


def fx(name: str) -> Any:
    return fixture_json("mediacloud", name)


@pytest.fixture
def mc_rules() -> dict[str, Any]:
    return {"mediacloud": load_platform_rules(ROOT / "rules/platforms/mediacloud.yaml")}


def make_spec(targets: dict[str, list[str]] | None = None) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "t", "institution": "Example University"},
            "sources": [
                {
                    "platform": "mediacloud",
                    "targets": targets
                    or {"queries": ["climate AND heat"], "collections": ["34412234"]},
                    "fields": ["story_id", "title", "url", "publish_date"],
                    "window": {"start": "2026-03-01", "end": "2026-03-31"},
                }
            ],
        }
    )


def make_collector(**kw: Any) -> MediaCloudCollector:
    sleeps: list[float] = []
    c = MediaCloudCollector(API_KEY, sleep=sleeps.append, **kw)
    c.sleeps = sleeps  # type: ignore[attr-defined]
    return c


def story_list_handler(request: httpx.Request) -> httpx.Response:
    token = request.url.params.get("pagination_token")
    if token is None:
        return httpx.Response(200, json=fx("story_list_page1.json"))
    if token == TOKEN2:
        return httpx.Response(200, json=fx("story_list_page2.json"))
    raise AssertionError(f"unexpected token {token}")


async def collect(c: MediaCloudCollector, ctx: Any) -> list[Any]:
    return [x async for x in c.collect(ctx)]


def records(out: list[Any]) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate)]


async def test_field_mapping_paging_and_window(mc_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/search/story-list").mock(side_effect=story_list_handler)
        ctx = make_ctx(make_spec(), mc_rules)
        out = await collect(make_collector(), ctx)
        assert route.call_count == 2
        p = route.calls[0].request.url.params
        assert p["q"] == "climate AND heat" and p["cs"] == "34412234"
        assert p["start"] == "2026-03-01" and p["end"] == "2026-03-31"
        assert p["platform"] == "onlinenews-mediacloud"
        assert "expanded" not in p
        for call in router.calls:
            assert API_KEY not in str(call.request.url)
            assert call.request.headers["Authorization"] == f"Token {API_KEY}"
    recs = records(out)
    # 2026-02-27 story is outside the window; the undated story is dropped with a gap.
    assert [r["title"] for r in recs] == ["City council debates heat plan", "Drought hits farmers"]
    first = recs[0]
    assert first[TYPE_KEY] == "story" and first[KEY_KEY] == f"mediacloud:story:{SID1}"
    assert first["publish_date"] == "2026-03-04"
    assert first["indexed_date"] == "2026-03-04T11:22:33.123456Z"
    assert first["media_name"] == "example-news.com" and first["language"] == "en"
    assert set(first) - {TYPE_KEY, KEY_KEY, "_collected_at"} == set(
        MediaCloudCollector.schemas["story"]
    )
    assert [g.reason for g in ctx.gaps] == ["missing_publish_date"]
    cursors = [(c.scope, c.value) for c in out if isinstance(c, CursorUpdate)]
    assert cursors == [("mediacloud:query_page", TOKEN2), ("mediacloud:query_done", True)]


async def test_resume_from_pagination_token(mc_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/search/story-list").mock(side_effect=story_list_handler)
        ctx = make_ctx(make_spec(), mc_rules)
        c = make_collector()
        key = c._query_key(
            "climate AND heat", ["34412234"], [], ctx.source.window.start, ctx.source.window.end
        )
        ctx.state.set_checkpoints([("mediacloud:query_page", key, TOKEN2)])
        out = await collect(c, ctx)
        assert route.call_count == 1
    assert [r["title"] for r in records(out)] == ["Drought hits farmers"]


async def test_finished_query_is_skipped(mc_rules) -> None:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        route = router.get("/search/story-list").mock(side_effect=story_list_handler)
        ctx = make_ctx(make_spec(), mc_rules)
        c = make_collector()
        key = c._query_key(
            "climate AND heat", ["34412234"], [], ctx.source.window.start, ctx.source.window.end
        )
        ctx.state.set_checkpoints([("mediacloud:query_done", key, True)])
        assert await collect(c, ctx) == []
        assert route.call_count == 0


async def test_rate_limit_retries_then_gives_up(mc_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/search/story-list")
        route.side_effect = [
            httpx.Response(429, json=fx("error_rate_limited.json"), headers={"Retry-After": "12"}),
            httpx.Response(429, json=fx("error_rate_limited.json")),
            httpx.Response(429, json=fx("error_rate_limited.json")),
        ]
        ctx = make_ctx(make_spec(), mc_rules)
        c = make_collector(max_retries=2)
        out = await collect(c, ctx)
    assert records(out) == []
    assert c.sleeps == [12.0, 30.0]  # type: ignore[attr-defined]
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]


async def test_rate_limit_then_success(mc_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/search/story-list")
        route.side_effect = [
            httpx.Response(429, json=fx("error_rate_limited.json")),
            httpx.Response(200, json=fx("story_list_page2.json")),
        ]
        ctx = make_ctx(make_spec(), mc_rules)
        out = await collect(make_collector(), ctx)
    assert [r["title"] for r in records(out)] == ["Drought hits farmers"]


async def test_quota_exhaustion_stops_with_gap(mc_rules) -> None:
    spec = make_spec({"queries": ["a", "b"], "sources": ["1095"]})
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/search/story-list").respond(400, json=fx("error_over_quota.json"))
        ctx = make_ctx(spec, mc_rules)
        out = await collect(make_collector(), ctx)
        assert route.call_count == 1
        assert route.calls[0].request.url.params["ss"] == "1095"
    assert out == []
    assert [g.reason for g in ctx.gaps] == ["quota_exhausted"]
    assert ctx.gaps[0].target == "a | b"


async def test_api_error_and_bad_targets_record_gaps(mc_rules) -> None:
    spec = make_spec({"queries": ["x"], "collections": ["abc", "5"]})
    with respx.mock(base_url=API_BASE) as router:
        router.get("/search/story-list").respond(400, json={"status": "error", "note": "bad query"})
        ctx = make_ctx(spec, mc_rules)
        await collect(make_collector(), ctx)
    assert [g.reason for g in ctx.gaps] == ["invalid_target", "api_error"]


async def test_no_query_gap(mc_rules) -> None:
    ctx = make_ctx(make_spec({"collections": ["34412234"]}), mc_rules)
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        assert await collect(make_collector(), ctx) == []
        assert router.calls.call_count == 0
    assert [g.reason for g in ctx.gaps] == ["no_query"]


async def test_exists() -> None:
    def story(request: httpx.Request) -> httpx.Response:
        sid = request.url.params["storyId"]
        if sid == SID1:
            return httpx.Response(200, json=fx("story_detail.json"))
        if sid == "gone":
            return httpx.Response(404, json={"status": "error", "note": "not found"})
        return httpx.Response(500, json={"status": "error", "note": "boom"})

    with respx.mock(base_url=API_BASE) as router:
        router.get("/search/story").mock(side_effect=story)
        alive = await make_collector(max_retries=0).exists(
            [f"mediacloud:story:{SID1}", "mediacloud:story:gone", "mediacloud:story:unknown"]
        )
    # Unknown (server error) is kept: never delete on uncertainty.
    assert alive == {f"mediacloud:story:{SID1}", "mediacloud:story:unknown"}


def test_requires_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(API_KEY_ENV, raising=False)
    with pytest.raises(CollectorUnavailable):
        MediaCloudCollector.from_env()
    with pytest.raises(CollectorUnavailable):
        MediaCloudCollector("")


def test_schema_covers_rules(mc_rules) -> None:
    for rtype, rt in mc_rules["mediacloud"].record_types.items():
        assert set(rt.allowed_fields) == set(MediaCloudCollector.schemas[rtype])


async def test_query_without_collection_or_source_fails_fast(mc_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["heat"]}), mc_rules)
    with respx.mock(assert_all_called=False) as router:
        out = [i async for i in make_collector().collect(ctx)]
    assert out == [] and not router.calls
    assert [g.reason for g in ctx.gaps] == ["no_collection_or_source"]
