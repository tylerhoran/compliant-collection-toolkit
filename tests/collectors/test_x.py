"""Recorded-response tests for the X API v2 collector (no live API calls)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.x.collector import API_BASE, TOKEN_ENV, XCollector
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import PlatformRules, load_platform_rules
from cct.core.spec import ProjectSpec
from cct.core.state import StateStore
from tests.conftest import RULES_DIR, fixture_json
from tests.helpers import make_ctx

TOKEN = "AAAA-test-bearer-should-never-leak"
NOW = datetime(2026, 12, 19, 12, tzinfo=UTC)
QUERY = "climate lang:en -is:retweet"


def fx(name: str) -> Any:
    return fixture_json("x", name)


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(TOKEN_ENV, raising=False)


@pytest.fixture
def x_rules() -> dict[str, PlatformRules]:
    return {"x": load_platform_rules(Path(RULES_DIR / "platforms" / "x.yaml"))}


def make_spec(
    targets: dict[str, list[str]],
    start: str = "2026-12-15",
    end: str = "2026-12-18",
    program: str | None = None,
) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "X test", "institution": "Example University"},
            "sources": [
                {
                    "platform": "x",
                    "targets": targets,
                    "fields": ["post_id", "text", "created_at", "author_id"],
                    "window": {"start": start, "end": end},
                    "access_program": program,
                }
            ],
        }
    )


class Sleeps:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, s: float) -> None:
        self.calls.append(s)


def make_collector(rules: dict[str, PlatformRules], sleep: Sleeps | None = None) -> XCollector:
    return XCollector(
        TOKEN,
        page_sizes=rules["x"].limits.page_sizes,
        retry_sleep=0,
        sleep=sleep or Sleeps(),
        now=lambda: NOW,
    )


async def collect(c: XCollector, ctx) -> list[Any]:
    return [item async for item in c.collect(ctx)]


def records(out: list[Any]) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate)]


def search_router(router: respx.MockRouter) -> respx.Route:
    def search(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("next_token") == "b26v89c19zqg8o3fpzbkk":
            return httpx.Response(200, json=fx("search_recent_page2.json"))
        if request.url.params.get("since_id"):
            return httpx.Response(200, json=fx("search_recent_empty.json"))
        return httpx.Response(200, json=fx("search_recent_page1.json"))

    return router.get("/tweets/search/recent").mock(side_effect=search)


async def test_search_field_mapping_window_and_pagination(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = search_router(router)
        ctx = make_ctx(make_spec({"queries": [QUERY]}), x_rules)
        out = await collect(make_collector(x_rules), ctx)
    recs = records(out)
    # The 2026-12-14 post on page 2 is outside the window.
    assert [r["post_id"] for r in recs] == [
        "1869000000000000003",
        "1868000000000000002",
        "1866000000000000005",
    ]
    first, reply, rt = recs
    assert first[TYPE_KEY] == "post" and first[KEY_KEY] == "x:post:1869000000000000003"
    assert first["author_id"] == "111" and first["username"] == "alice_ex"
    assert first["hashtags"] == ["climate", "weather"]
    assert first["repost_count"] == 4 and first["impression_count"] == 900
    assert first["created_at"] == "2026-12-18T10:00:00.000Z"
    assert reply["in_reply_to_user_id"] == "333"
    assert reply["referenced_post_ids"] == ["1867000000000000001"]
    assert reply["referenced_post_types"] == ["replied_to"]
    assert reply["conversation_id"] == "1867000000000000001"
    assert rt["referenced_post_types"] == ["retweeted"]
    assert ctx.gaps == []

    first_req = route.calls[0].request.url.params
    assert first_req["query"] == QUERY
    assert first_req["start_time"] == "2026-12-15T00:00:00Z"
    assert first_req["max_results"] == "100"
    assert "referenced_tweets" in first_req["tweet.fields"]
    assert first_req["expansions"] == "author_id"
    # Final checkpoint keeps the newest id for since_id on the next run.
    cps = [o for o in out if isinstance(o, CursorUpdate)]
    assert cps[0].value["next_token"] == "b26v89c19zqg8o3fpzbkk"
    assert cps[-1].value == {"newest_id": "1869000000000000003"}


async def test_token_only_in_header_and_never_full_archive(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        search_router(router)
        ctx = make_ctx(make_spec({"queries": [QUERY]}), x_rules)
        await collect(make_collector(x_rules), ctx)
        for call in router.calls:
            assert TOKEN not in str(call.request.url)
            assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
            assert "/search/all" not in str(call.request.url)


async def test_resume_from_next_token_checkpoint(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = search_router(router)
        ctx = make_ctx(make_spec({"queries": [QUERY]}), x_rules)
        c = make_collector(x_rules)
        out1 = await collect(c, ctx)
        # Simulate a crash after page 1: commit only the first cursor update.
        first_cp = next(o for o in out1 if isinstance(o, CursorUpdate))
        ctx2 = make_ctx(make_spec({"queries": [QUERY]}), x_rules)
        ctx2.state.set_checkpoints([(first_cp.scope, first_cp.key, first_cp.value)])
        route.reset()
        out2 = await collect(c, ctx2)
        assert len(route.calls) == 1
        params = route.calls[0].request.url.params
        assert params["next_token"] == "b26v89c19zqg8o3fpzbkk"
        assert params["start_time"] == "2026-12-15T00:00:00Z"
    assert [r["post_id"] for r in records(out2)] == ["1866000000000000005"]


async def test_finished_target_uses_since_id(x_rules) -> None:
    state = StateStore(":memory:")
    with respx.mock(base_url=API_BASE) as router:
        route = search_router(router)
        spec = make_spec({"queries": [QUERY]})
        ctx = make_ctx(spec, x_rules, state=state)
        out = await collect(make_collector(x_rules), ctx)
        state.set_checkpoints((o.scope, o.key, o.value) for o in out if isinstance(o, CursorUpdate))
        route.reset()
        out2 = await collect(make_collector(x_rules), make_ctx(spec, x_rules, state=state))
        params = route.calls[0].request.url.params
    assert params["since_id"] == "1869000000000000003"
    assert "start_time" not in params
    assert records(out2) == []


async def test_window_older_than_recent_search_records_gap(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = search_router(router)
        ctx = make_ctx(make_spec({"queries": [QUERY]}, start="2026-11-01"), x_rules)
        await collect(make_collector(x_rules), ctx)
        start = route.calls[0].request.url.params["start_time"]
    assert [g.reason for g in ctx.gaps] == ["outside_recent_search_range"]
    assert ctx.gaps[0].start == "2026-11-01T00:00:00Z"
    assert start.startswith("2026-12-12T12:05")


async def test_full_archive_requires_active_program(x_rules) -> None:
    spec = make_spec({"queries": [QUERY]}, start="2026-11-01", program="full_archive")
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        search_router(router)
        all_route = router.get("/tweets/search/all").respond(json=fx("search_recent_empty.json"))
        ctx = make_ctx(spec, x_rules)
        await collect(make_collector(x_rules), ctx)
        assert not all_route.called
    assert "full_archive_not_permitted" in {g.reason for g in ctx.gaps}

    # Once a reviewer marks the program active, full-archive search is used.
    active = x_rules["x"].model_copy(deep=True)
    active.programs["full_archive"].status = "active"
    with respx.mock(base_url=API_BASE) as router:
        all_route = router.get("/tweets/search/all").respond(json=fx("search_recent_page2.json"))
        ctx = make_ctx(spec, {"x": active})
        out = await collect(make_collector({"x": active}), ctx)
        params = all_route.calls[0].request.url.params
    assert params["start_time"] == "2026-11-01T00:00:00Z" and params["max_results"] == "500"
    assert ctx.gaps == []
    assert len(records(out)) == 2


async def test_account_timeline(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/users/by/username/XDevelopers").respond(json=fx("user_by_username.json"))
        tl = router.get("/users/2244994945/tweets").respond(json=fx("user_tweets.json"))
        ctx = make_ctx(make_spec({"accounts": ["@XDevelopers"]}), x_rules)
        out = await collect(make_collector(x_rules), ctx)
        params = tl.calls[0].request.url.params
    recs = records(out)
    assert [r["post_id"] for r in recs] == ["1868500000000000007"]
    assert recs[0]["username"] == "XDevelopers" and recs[0]["hashtags"] == ["API"]
    assert recs[0]["referenced_post_types"] == ["quoted"]
    assert params["start_time"] == "2026-12-15T00:00:00Z"
    assert any(
        isinstance(o, CursorUpdate) and o.scope == "x:user_id" and o.value == "2244994945"
        for o in out
    )


async def test_account_not_found_gap(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/users/by/username/nobody_here_123").respond(json=fx("user_not_found.json"))
        ctx = make_ctx(make_spec({"accounts": ["nobody_here_123"]}), x_rules)
        out = await collect(make_collector(x_rules), ctx)
    assert records(out) == []
    assert [g.reason for g in ctx.gaps] == ["account_not_found"]


async def test_invalid_query_is_api_error_gap(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/tweets/search/recent").respond(400, json=fx("error_invalid_query.json"))
        ctx = make_ctx(make_spec({"queries": ["((("]}), x_rules)
        await collect(make_collector(x_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["api_error"]


async def test_429_honors_retry_after(x_rules) -> None:
    sleeps = Sleeps()
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/tweets/search/recent")
        route.side_effect = [
            httpx.Response(429, json=fx("error_429.json"), headers={"retry-after": "42"}),
            httpx.Response(200, json=fx("search_recent_page2.json")),
        ]
        ctx = make_ctx(make_spec({"queries": [QUERY]}), x_rules)
        out = await collect(make_collector(x_rules, sleeps), ctx)
        assert route.call_count == 2
    assert sleeps.calls == [42.0]
    assert len(records(out)) == 1


async def test_429_gives_up_with_gap(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/tweets/search/recent").respond(
            429, json=fx("error_429.json"), headers={"retry-after": "5000"}
        )
        ctx = make_ctx(make_spec({"queries": [QUERY], "accounts": ["XDevelopers"]}), x_rules)
        await collect(make_collector(x_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]
    assert "account:XDevelopers" in ctx.gaps[0].target


async def test_usage_cap_stops_with_quota_gap(x_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/tweets/search/recent").respond(429, json=fx("error_usage_capped.json"))
        ctx = make_ctx(make_spec({"queries": [QUERY, "second"]}), x_rules)
        await collect(make_collector(x_rules), ctx)
        assert route.call_count == 1
    assert [g.reason for g in ctx.gaps] == ["quota_exhausted"]
    assert "second" in ctx.gaps[0].target


async def test_exists(x_rules) -> None:
    keys = [f"x:post:{i}" for i in range(150)] + [
        "x:post:1869000000000000003",
        "x:post:1868000000000000002",
        "x:post:1866000000000000005",
    ]
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/tweets").respond(json=fx("tweets_lookup.json"))
        alive = await make_collector(x_rules).exists(keys)
        assert route.call_count == 2
        assert len(route.calls[0].request.url.params["ids"].split(",")) == 100
    assert alive == {"x:post:1869000000000000003"}


def test_requires_token(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(CollectorUnavailable):
        XCollector("")
    with pytest.raises(CollectorUnavailable):
        XCollector.from_env()
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
    assert isinstance(XCollector.from_env(), XCollector)


def test_schema_covers_rules(x_rules) -> None:
    for rtype, rt in x_rules["x"].record_types.items():
        assert set(rt.allowed_fields) == set(XCollector.schemas[rtype])
