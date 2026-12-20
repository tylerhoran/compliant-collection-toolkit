"""Recorded-response tests for the Tumblr API v2 collector (no live API calls)."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.tumblr.collector import API_BASE, DEFAULT_USER_AGENT, TumblrCollector
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import PlatformRules, load_platform_rules, validate_rules_file
from cct.core.spec import ProjectSpec
from cct.core.state import StateStore
from cct.stages.ratelimit import QuotaLedger
from tests.conftest import RULES_DIR, TODAY, fixture_json
from tests.helpers import make_ctx

API_KEY = "tumblr-consumer-key-should-never-leak"
END_TS = int(datetime(2026, 3, 31, 23, 59, 59, tzinfo=UTC).timestamp()) + 1


def tb(name: str) -> Any:
    return fixture_json("tumblr", name)


@pytest.fixture(autouse=True)
def _no_tumblr_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("CCT_TUMBLR_API_KEY", "CCT_TUMBLR_USER_AGENT"):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def rules() -> dict[str, PlatformRules]:
    return {"tumblr": load_platform_rules(RULES_DIR / "platforms" / "tumblr.yaml")}


def make_spec(targets: dict[str, list[str]] | None = None) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "Tumblr test", "institution": "Example University"},
            "sources": [
                {
                    "platform": "tumblr",
                    "targets": targets or {"tags": ["climate"]},
                    "fields": ["post_id", "blog_name", "published_at", "body", "tags"],
                    "window": {"start": "2026-01-01", "end": "2026-03-31"},
                }
            ],
        }
    )


class Sleeps:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


def make_collector(
    state: StateStore, rules: dict[str, PlatformRules], daily: int | None = None, **kw: Any
) -> TumblrCollector:
    limits = rules["tumblr"].limits
    if daily is not None:
        limits = limits.model_copy(update={"daily_quota_units": daily})
    ledger = QuotaLedger(
        "tumblr",
        "acct",
        limits,
        state,
        safety_margin=0.0,
        now=lambda: datetime(2026, 12, 19, 12, tzinfo=UTC),
    )
    kw.setdefault("retry_sleep", 0)
    kw.setdefault("sleep", Sleeps())
    return TumblrCollector(API_KEY, ledger, **kw)


async def collect(c: TumblrCollector, ctx: Any) -> list[Any]:
    return [item async for item in c.collect(ctx)]


def posts(out: list[Any]) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate) and o[TYPE_KEY] == "post"]


def tagged_handler(request: httpx.Request) -> httpx.Response:
    before = int(request.url.params["before"])
    if before == END_TS:
        return httpx.Response(200, json=tb("tagged_page1.json"))
    page1_min = min(p["timestamp"] for p in tb("tagged_page1.json")["response"])
    if before == page1_min:
        return httpx.Response(200, json=tb("tagged_page2.json"))
    raise AssertionError(f"unexpected before={before}")


async def test_collects_tagged_posts_in_window(rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/tagged").mock(side_effect=tagged_handler)
        ctx = make_ctx(make_spec(), rules)
        out = await collect(make_collector(ctx.state, rules), ctx)
        assert router.calls.call_count == 2  # stops once a page reaches the window start

    got = posts(out)
    # 7001 is after the window end, 7005 predates the window start.
    assert [p["post_id"] for p in got] == ["7002", "7003", "7004"]
    p = got[0]
    assert p[KEY_KEY] == "tumblr:post:otherblog:7002"
    assert p["blog_name"] == "otherblog" and p["blog_uuid"] == "t:otherblogUUID"
    assert p["published_at"] == "2026-03-30T00:00:00Z"
    assert p["tags"] == ["climate", "news"] and p["note_count"] == 12
    assert p["matched_tag"] == "climate" and p["title"] == "Title 7002"
    assert got[1]["body"] == "A photo caption" and got[1]["tags"] is None
    assert got[2]["body"] == "A quote" and got[2]["type"] == "quote"
    assert "reblog_key" not in p and "short_url" not in p
    assert ctx.gaps == []

    used = ctx.state.quota_used("tumblr", "acct", datetime(2026, 12, 19).date(), "units")
    assert used == 2


async def test_api_key_only_in_query_and_never_logged(rules, caplog) -> None:
    caplog.set_level(logging.DEBUG)
    with respx.mock(base_url=API_BASE) as router:
        router.get("/tagged").mock(side_effect=tagged_handler)
        ctx = make_ctx(make_spec(), rules)
        await collect(make_collector(ctx.state, rules), ctx)
        for call in router.calls:
            assert call.request.url.params["api_key"] == API_KEY
            assert call.request.headers["User-Agent"] == DEFAULT_USER_AGENT
            assert call.request.url.params["filter"] == "text"
    assert API_KEY not in caplog.text


async def test_blog_target_and_not_found_gap_is_redacted(rules, caplog) -> None:
    caplog.set_level(logging.DEBUG)
    spec = make_spec(targets={"blogs": ["exampleblog", "missingblog"]})
    with respx.mock(base_url=API_BASE) as router:
        router.get("/blog/exampleblog.tumblr.com/posts").respond(json=tb("blog_posts_page1.json"))
        router.get("/blog/missingblog.tumblr.com/posts").respond(
            404, json=tb("error_not_found.json")
        )
        ctx = make_ctx(spec, rules)
        out = await collect(make_collector(ctx.state, rules), ctx)
    got = posts(out)
    assert [p["post_id"] for p in got] == ["8001"]
    assert got[0]["parent_post_url"] == "https://source.tumblr.com/post/1"
    assert got[0]["matched_tag"] is None
    assert [g.reason for g in ctx.gaps] == ["target_not_found"]
    assert "Blog not found" in ctx.gaps[0].detail
    assert API_KEY not in ctx.gaps[0].detail
    assert API_KEY not in caplog.text


async def test_transport_error_detail_is_redacted(rules) -> None:
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"failed to reach {request.url}", request=request)

    with respx.mock(base_url=API_BASE) as router:
        router.get("/tagged").mock(side_effect=boom)
        ctx = make_ctx(make_spec(), rules)
        await collect(make_collector(ctx.state, rules, max_retries=1), ctx)
    assert [g.reason for g in ctx.gaps] == ["api_error"]
    assert API_KEY not in ctx.gaps[0].detail
    assert "api_key=***" in ctx.gaps[0].detail


async def test_resume_from_before_checkpoint(rules) -> None:
    page1_min = min(p["timestamp"] for p in tb("tagged_page1.json")["response"])
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/tagged").mock(side_effect=tagged_handler)
        ctx = make_ctx(make_spec(), rules)
        ctx.state.set_checkpoints([("tumblr:before", "tag:climate", page1_min)])
        out = await collect(make_collector(ctx.state, rules), ctx)
        assert route.call_count == 1
    assert [p["post_id"] for p in posts(out)] == ["7004"]
    cursors = [o for o in out if isinstance(o, CursorUpdate)]
    assert cursors[-1].value == 0  # cleared once the target finished


async def test_cursor_advances_per_page(rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/tagged").mock(side_effect=tagged_handler)
        ctx = make_ctx(make_spec(), rules)
        out = await collect(make_collector(ctx.state, rules), ctx)
    page1_min = min(p["timestamp"] for p in tb("tagged_page1.json")["response"])
    values = [o.value for o in out if isinstance(o, CursorUpdate)]
    assert values == [page1_min, 0]


async def test_quota_exhaustion_records_gap(rules) -> None:
    spec = make_spec(targets={"tags": ["climate"], "blogs": ["exampleblog"]})
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        router.get("/tagged").mock(side_effect=tagged_handler)
        blog = router.get("/blog/exampleblog.tumblr.com/posts")
        ctx = make_ctx(spec, rules)
        await collect(make_collector(ctx.state, rules, daily=1), ctx)
        assert blog.call_count == 0
    gaps = [g for g in ctx.gaps if g.reason == "quota_exhausted"]
    assert len(gaps) == 1
    assert "tag:climate" in gaps[0].target and "blog:exampleblog" in gaps[0].target


async def test_429_retried_then_gap(rules) -> None:
    sleeps = Sleeps()
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/tagged")
        route.side_effect = [
            httpx.Response(429, headers={"Retry-After": "30"}, json=tb("error_rate_limited.json")),
            httpx.Response(429, json=tb("error_rate_limited.json")),
        ]
        ctx = make_ctx(make_spec(), rules)
        await collect(make_collector(ctx.state, rules, max_retries=1, sleep=sleeps), ctx)
        assert route.call_count == 2
    assert sleeps.calls == [30.0]
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]
    assert "Limit Exceeded" in ctx.gaps[0].detail


async def test_429_then_success(rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/tagged")
        route.side_effect = [
            httpx.Response(429, json=tb("error_rate_limited.json")),
            httpx.Response(200, json=tb("tagged_page2.json")),
        ]
        ctx = make_ctx(make_spec(), rules)
        out = await collect(make_collector(ctx.state, rules), ctx)
    assert [p["post_id"] for p in posts(out)] == ["7004"]
    assert ctx.gaps == []


async def test_exists(rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get("/blog/otherblog.tumblr.com/posts").respond(json=tb("single_post.json"))
        router.get("/blog/exampleblog.tumblr.com/posts").respond(
            404, json=tb("error_not_found.json")
        )
        c = make_collector(StateStore(":memory:"), rules)
        alive = await c.exists(["tumblr:post:otherblog:7002", "tumblr:post:exampleblog:8001"])
        assert router.calls[0].request.url.params["id"] in {"7002", "8001"}
    assert alive == {"tumblr:post:otherblog:7002"}


def test_requires_api_key(rules) -> None:
    with pytest.raises(CollectorUnavailable):
        TumblrCollector("", None)  # type: ignore[arg-type]
    with pytest.raises(CollectorUnavailable):
        TumblrCollector.from_env(lambda a: None)


def test_user_agent_from_env(monkeypatch: pytest.MonkeyPatch, rules) -> None:
    monkeypatch.setenv("CCT_TUMBLR_API_KEY", API_KEY)
    monkeypatch.setenv("CCT_TUMBLR_USER_AGENT", "my-lab-collector/1.0")
    c = TumblrCollector.from_env(lambda a: None)
    assert c._headers["User-Agent"] == "my-lab-collector/1.0"


def test_schema_covers_rules(rules) -> None:
    for rtype, rt in rules["tumblr"].record_types.items():
        assert set(rt.allowed_fields) == set(TumblrCollector.schemas[rtype])


def test_rules_file_valid(rules) -> None:
    r = rules["tumblr"]
    assert validate_rules_file(r, TODAY) == []
    assert r.status == "needs_review" or r.signoff is not None
    assert r.retention.must_refresh_or_delete_days == 3
    assert set(r.target_kinds) == {"tags", "blogs"}
