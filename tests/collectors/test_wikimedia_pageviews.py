"""Recorded-response tests for the Wikimedia pageviews collector (no live API calls)."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.wikimedia_pageviews.collector import (
    API_BASE,
    USER_AGENT_ENV,
    WikimediaPageviewsCollector,
    parse_article_target,
)
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import load_platform_rules
from cct.core.spec import ProjectSpec
from tests.conftest import ROOT, fixture_json
from tests.helpers import make_ctx

UA = "cct-test/0.1 (https://example.org/test)"
PATH = "/per-article/en.wikipedia/all-access/user/Climate_change/daily"


def fx(name: str) -> Any:
    return fixture_json("wikimedia_pageviews", name)


@pytest.fixture
def wm_rules() -> dict[str, Any]:
    return {
        "wikimedia_pageviews": load_platform_rules(
            ROOT / Path("rules/platforms/wikimedia_pageviews.yaml")
        )
    }


def make_spec(
    articles: list[str], start: str = "2024-01-01", end: str = "2024-01-05"
) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "t", "institution": "Example University"},
            "sources": [
                {
                    "platform": "wikimedia_pageviews",
                    "targets": {"articles": articles},
                    "fields": ["project", "article", "date", "views"],
                    "window": {"start": start, "end": end},
                }
            ],
        }
    )


def make_collector(**kw: Any) -> WikimediaPageviewsCollector:
    sleeps: list[float] = []
    kw.setdefault("segment_days", 3)
    c = WikimediaPageviewsCollector(UA, sleep=sleeps.append, today=lambda: date(2026, 12, 19), **kw)
    c.sleeps = sleeps  # type: ignore[attr-defined]
    return c


async def collect(c: WikimediaPageviewsCollector, ctx: Any) -> list[Any]:
    return [x async for x in c.collect(ctx)]


def records(out: list[Any]) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate)]


async def test_field_mapping_and_segments(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        r1 = router.get(f"{PATH}/2024010100/2024010300").respond(json=fx("per_article_seg1.json"))
        r2 = router.get(f"{PATH}/2024010400/2024010500").respond(json=fx("per_article_seg2.json"))
        ctx = make_ctx(make_spec(["en.wikipedia:Climate_change"]), wm_rules)
        out = await collect(make_collector(), ctx)
        assert r1.called and r2.called
        for call in router.calls:
            assert call.request.headers["User-Agent"] == UA
    recs = records(out)
    assert [r["date"] for r in recs] == [f"2024-01-0{i}" for i in range(1, 6)]
    first = recs[0]
    assert first[TYPE_KEY] == "pageviews"
    assert (
        first[KEY_KEY]
        == "wikimedia_pageviews:pageviews:en.wikipedia:Climate_change:all-access:user:2024-01-01"
    )
    assert first["views"] == 2356 and first["project"] == "en.wikipedia"
    assert first["access"] == "all-access" and first["agent"] == "user"
    assert set(first) - {TYPE_KEY, KEY_KEY, "_collected_at"} == set(
        WikimediaPageviewsCollector.schemas["pageviews"]
    )
    cursors = [o for o in out if isinstance(o, CursorUpdate)]
    assert [c.value for c in cursors] == ["2024-01-03", "2024-01-05"]
    assert ctx.gaps == []


async def test_window_filtering_drops_out_of_range_items(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        # Server returns an extra day outside the requested window; it must be dropped.
        router.get(f"{PATH}/2024010200/2024010300").respond(json=fx("per_article_seg1.json"))
        ctx = make_ctx(
            make_spec(["en.wikipedia:Climate_change"], "2024-01-02", "2024-01-03"), wm_rules
        )
        out = await collect(make_collector(), ctx)
    assert [r["date"] for r in records(out)] == ["2024-01-02", "2024-01-03"]


async def test_resume_from_checkpoint(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        r2 = router.get(f"{PATH}/2024010400/2024010500").respond(json=fx("per_article_seg2.json"))
        ctx = make_ctx(make_spec(["en.wikipedia:Climate_change"]), wm_rules)
        ctx.state.set_checkpoints(
            [
                (
                    "wikimedia_pageviews:article_through",
                    "en.wikipedia:Climate_change:all-access:user",
                    "2024-01-03",
                )
            ]
        )
        out = await collect(make_collector(), ctx)
        assert r2.call_count == 1 and len(router.calls) == 1
    assert [r["date"] for r in records(out)] == ["2024-01-04", "2024-01-05"]


async def test_rate_limit_retry_after_then_success(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get(f"{PATH}/2024010100/2024010300")
        route.side_effect = [
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(200, json=fx("per_article_seg1.json")),
        ]
        ctx = make_ctx(make_spec(["en.wikipedia:Climate_change"], end="2024-01-03"), wm_rules)
        c = make_collector()
        out = await collect(c, ctx)
    assert route.call_count == 2
    assert c.sleeps == [7.0]  # type: ignore[attr-defined]
    assert len(records(out)) == 3


async def test_rate_limit_give_up_records_gap(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get(f"{PATH}/2024010100/2024010300").respond(429)
        ctx = make_ctx(make_spec(["en.wikipedia:Climate_change"]), wm_rules)
        c = make_collector(max_retries=2)
        out = await collect(c, ctx)
    assert records(out) == []
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]
    assert c.sleeps == [5.0, 5.0]  # type: ignore[attr-defined]  # no Retry-After: default


async def test_not_found_and_invalid_target_gaps(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        router.get(
            "/per-article/en.wikipedia/all-access/user/No_Such_Article_xyzzy/daily/2024010100/2024010300"
        ).respond(404, json=fx("error_not_found.json"))
        spec = make_spec(["en.wikipedia:No_Such_Article_xyzzy", "bad-target"], end="2024-01-03")
        ctx = make_ctx(spec, wm_rules)
        out = await collect(make_collector(), ctx)
    assert records(out) == []
    assert [g.reason for g in ctx.gaps] == ["no_data", "invalid_target"]


async def test_window_clamped_to_data_start_and_yesterday(wm_rules) -> None:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        route = router.get(url__regex=r".*/daily/\d+/\d+$").respond(json={"items": []})
        spec = make_spec(["en.wikipedia:Climate_change"], "2015-06-30", "2026-12-20")
        ctx = make_ctx(spec, wm_rules)
        await collect(make_collector(segment_days=10000), ctx)
        url = str(route.calls[0].request.url)
    assert url.endswith("/2015070100/2026121800")
    assert [g.reason for g in ctx.gaps] == ["before_data_start", "not_yet_available"]


async def test_title_is_url_encoded(wm_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get(url__regex=r".*/daily/.*").respond(json={"items": []})
        ctx = make_ctx(
            make_spec(["de.wikipedia.org:Klimawandel/Folgen (Test)"], end="2024-01-01"), wm_rules
        )
        await collect(make_collector(), ctx)
        raw = route.calls[0].request.url.raw_path.decode()
    assert "/de.wikipedia/" in raw and "Klimawandel%2FFolgen_%28Test%29" in raw


def test_parse_article_target() -> None:
    assert parse_article_target("en.wikipedia:Talk:Foo bar") == ("en.wikipedia", "Talk:Foo_bar")
    with pytest.raises(ValueError):
        parse_article_target("Climate_change")


async def test_exists_returns_all_keys() -> None:
    keys = ["wikimedia_pageviews:pageviews:en.wikipedia:X:all-access:user:2024-01-01"]
    assert await make_collector().exists(keys) == set(keys)


def test_requires_user_agent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(USER_AGENT_ENV, raising=False)
    with pytest.raises(CollectorUnavailable):
        WikimediaPageviewsCollector.from_env()
    with pytest.raises(CollectorUnavailable):
        WikimediaPageviewsCollector("  ")


def test_schema_covers_rules(wm_rules) -> None:
    for rtype, rt in wm_rules["wikimedia_pageviews"].record_types.items():
        assert set(rt.allowed_fields) == set(WikimediaPageviewsCollector.schemas[rtype])
