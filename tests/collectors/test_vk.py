"""Recorded-response tests for the VK collector (no live API calls)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.vk.collector import API_BASE, TOKEN_ENV, VKCollector, wall_params
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import load_platform_rules
from cct.core.spec import ProjectSpec
from tests.conftest import ROOT, fixture_json
from tests.helpers import make_ctx

TOKEN = "vk1.a.test-token-should-never-leak"


def fx(name: str) -> Any:
    return fixture_json("vk", name)


@pytest.fixture
def vk_rules() -> dict[str, Any]:
    return {"vk": load_platform_rules(ROOT / "rules/platforms/vk.yaml")}


def make_spec(
    targets: dict[str, list[str]] | None = None,
    fields: Any = None,
    start: str = "2026-03-01",
    end: str = "2026-03-31",
) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "t", "institution": "Example University"},
            "sources": [
                {
                    "platform": "vk",
                    "targets": targets or {"groups": ["1"]},
                    "fields": fields
                    or {
                        "post": ["post_id", "owner_id", "date", "text"],
                        "comment": ["comment_id", "post_id", "date", "text"],
                    },
                    "window": {"start": start, "end": end},
                }
            ],
        }
    )


def make_collector(rules: dict[str, Any], **kw: Any) -> VKCollector:
    sleeps: list[float] = []
    c = VKCollector(TOKEN, page_sizes=rules["vk"].limits.page_sizes, sleep=sleeps.append, **kw)
    c.sleeps = sleeps  # type: ignore[attr-defined]
    return c


def wall_get(request: httpx.Request) -> httpx.Response:
    offset = int(request.url.params.get("offset", "0"))
    if offset == 0:
        return httpx.Response(200, json=fx("wall_get_page1.json"))
    if offset == 3:
        return httpx.Response(200, json=fx("wall_get_page2.json"))
    return httpx.Response(200, json={"response": {"count": 50, "items": []}})


@pytest.fixture
def mock_vk() -> Iterator[respx.MockRouter]:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        router.get("/wall.get").mock(side_effect=wall_get)

        def comments(request: httpx.Request) -> httpx.Response:
            if "comment_id" in request.url.params:
                assert request.url.params["comment_id"] == "501"
                return httpx.Response(200, json=fx("wall_get_comments_thread_501.json"))
            return httpx.Response(200, json=fx("wall_get_comments_104.json"))

        router.get("/wall.getComments").mock(side_effect=comments)
        yield router


async def collect(c: VKCollector, ctx: Any) -> list[Any]:
    return [x async for x in c.collect(ctx)]


def records(out: list[Any], rtype: str) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate) and o[TYPE_KEY] == rtype]


async def test_posts_and_comments_field_mapping(mock_vk, vk_rules) -> None:
    ctx = make_ctx(make_spec(), vk_rules)
    out = await collect(make_collector(vk_rules), ctx)
    posts = records(out, "post")
    comments = records(out, "comment")
    # Pinned 2025 post, April post and February post are outside the window.
    assert [p["post_id"] for p in posts] == [104, 103]
    p104, p103 = posts
    assert p104[KEY_KEY] == "vk:post:-1_104"
    assert p104["owner_id"] == "-1" and p104["signer_id"] == "777"
    assert p104["date"] == "2026-03-20T12:00:00Z"
    assert p104["likes_count"] == 10 and p104["views_count"] == 500
    assert p104["comments_count"] == 3 and p104["is_pinned"] is False
    assert p103["repost_of"] == "-99_55" and p104["repost_of"] is None
    assert set(p104) - {TYPE_KEY, KEY_KEY, "_collected_at"} == set(VKCollector.schemas["post"])
    # Comment 503 is after the window end. Thread of 501: reply 601 kept, 602 deleted,
    # 603 after the window.
    assert [c["comment_id"] for c in comments] == [501, 601, 502]
    assert comments[1]["reply_to_comment"] == 501 and comments[1]["reply_to_user"] == "12345"
    c502 = comments[2]
    assert c502[KEY_KEY] == "vk:comment:-1_502"
    assert c502["from_id"] == "23456" and c502["reply_to_user"] == "12345"
    assert c502["reply_to_comment"] == 501 and comments[0]["thread_count"] == 2
    assert set(c502) - {TYPE_KEY, KEY_KEY, "_collected_at"} == set(VKCollector.schemas["comment"])
    assert ctx.gaps == []


async def test_token_only_in_header_and_version_param(mock_vk, vk_rules) -> None:
    ctx = make_ctx(make_spec(), vk_rules)
    await collect(make_collector(vk_rules), ctx)
    assert mock_vk.calls
    for call in mock_vk.calls:
        assert TOKEN not in str(call.request.url)
        assert "access_token" not in call.request.url.params
        assert call.request.headers["Authorization"] == f"Bearer {TOKEN}"
        assert call.request.url.params["v"] == "5.199"
    first = mock_vk.calls[0].request.url.params
    assert first["owner_id"] == "-1" and first["count"] == "100"


async def test_paging_stops_when_page_predates_window(mock_vk, vk_rules) -> None:
    ctx = make_ctx(make_spec(start="2026-03-15"), vk_rules)
    out = await collect(make_collector(vk_rules), ctx)
    offsets = [
        c.request.url.params["offset"] for c in mock_vk.calls if "wall.get?" in str(c.request.url)
    ]
    assert offsets == ["0", "3"]  # page 2 is entirely older than the window: no page 3
    assert [p["post_id"] for p in records(out, "post")] == [104]


async def test_resume_from_wall_offset_and_done_posts(mock_vk, vk_rules) -> None:
    ctx = make_ctx(make_spec(), vk_rules)
    ctx.state.set_checkpoints([("vk:wall_offset", "groups:1", 3)])
    out = await collect(make_collector(vk_rules), ctx)
    assert [p["post_id"] for p in records(out, "post")] == [103]

    ctx2 = make_ctx(make_spec(), vk_rules)
    ctx2.state.set_checkpoints([("vk:post_done", "-1_104", True)])
    out2 = await collect(make_collector(vk_rules), ctx2)
    assert [p["post_id"] for p in records(out2, "post")] == [103]
    assert records(out2, "comment") == []


async def test_offset_checkpoints_emitted(mock_vk, vk_rules) -> None:
    ctx = make_ctx(make_spec(), vk_rules)
    out = await collect(make_collector(vk_rules), ctx)
    cur = [(c.scope, c.key, c.value) for c in out if isinstance(c, CursorUpdate)]
    assert ("vk:wall_offset", "groups:1", 3) in cur
    assert ("vk:post_done", "-1_104", True) in cur


async def test_newsfeed_search_paging_and_resume(vk_rules) -> None:
    def search(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("start_from") == "9/-5_9":
            return httpx.Response(200, json=fx("newsfeed_search_page2.json"))
        return httpx.Response(200, json=fx("newsfeed_search_page1.json"))

    spec = make_spec({"queries": ["climate"]}, fields=["post_id", "owner_id", "date", "text"])
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/newsfeed.search").mock(side_effect=search)
        ctx = make_ctx(spec, vk_rules)
        out = await collect(make_collector(vk_rules), ctx)
        p = route.calls[0].request.url.params
        assert p["q"] == "climate" and p["start_time"] == "1772323200"
        assert p["end_time"] == "1775001599"
    assert [r[KEY_KEY] for r in records(out, "post")] == ["vk:post:-5_9", "vk:post:4242_8"]
    cur = [(c.scope, c.value) for c in out if isinstance(c, CursorUpdate)]
    assert ("vk:search_from", "9/-5_9") in cur and ("vk:search_done", True) in cur

    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/newsfeed.search").mock(side_effect=search)
        ctx = make_ctx(spec, vk_rules)
        ctx.state.set_checkpoints([("vk:search_from", "climate", "9/-5_9")])
        out = await collect(make_collector(vk_rules), ctx)
        assert route.call_count == 1
    assert [r["post_id"] for r in records(out, "post")] == [8]


async def test_too_many_requests_is_retried(vk_rules) -> None:
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/wall.get")
        route.side_effect = [
            httpx.Response(200, json=fx("error_too_many_requests.json")),
            httpx.Response(429, headers={"Retry-After": "4"}),
            httpx.Response(200, json={"response": {"count": 0, "items": []}}),
        ]
        ctx = make_ctx(make_spec(fields=["post_id"]), vk_rules)
        c = make_collector(vk_rules)
        await collect(c, ctx)
        assert route.call_count == 3
    assert c.sleeps == [1.0, 4.0]  # type: ignore[attr-defined]
    assert ctx.gaps == []


async def test_method_limit_stops_with_quota_gap(vk_rules) -> None:
    spec = make_spec({"groups": ["1", "2"]}, fields=["post_id"])
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/wall.get").respond(json=fx("error_rate_limit_reached.json"))
        ctx = make_ctx(spec, vk_rules)
        out = await collect(make_collector(vk_rules), ctx)
        assert route.call_count == 1
    assert out == []
    assert [g.reason for g in ctx.gaps] == ["quota_exhausted"]
    assert ctx.gaps[0].target == "groups:1, groups:2"


async def test_access_denied_records_gap_and_continues(vk_rules) -> None:
    def wall(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("domain") == "closedgroup":
            return httpx.Response(200, json=fx("error_access_denied.json"))
        return httpx.Response(200, json={"response": {"count": 0, "items": []}})

    spec = make_spec({"groups": ["closedgroup"], "walls": ["id42"]}, fields=["post_id"])
    with respx.mock(base_url=API_BASE) as router:
        route = router.get("/wall.get").mock(side_effect=wall)
        ctx = make_ctx(spec, vk_rules)
        await collect(make_collector(vk_rules), ctx)
        assert route.call_count == 2
        assert route.calls[1].request.url.params["owner_id"] == "42"
    assert [(g.target, g.reason) for g in ctx.gaps] == [("groups:closedgroup", "access_denied")]


async def test_comments_access_denied_gap(vk_rules) -> None:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        router.get("/wall.get").mock(side_effect=wall_get)
        router.get("/wall.getComments").respond(
            json={"error": {"error_code": 212, "error_msg": "Access to post comments denied"}}
        )
        ctx = make_ctx(make_spec(), vk_rules)
        out = await collect(make_collector(vk_rules), ctx)
    assert [p["post_id"] for p in records(out, "post")] == [104, 103]
    assert [(g.target, g.reason) for g in ctx.gaps] == [("post:-1_104", "comments_access_denied")]


async def test_exists(vk_rules) -> None:
    def get_comment(request: httpx.Request) -> httpx.Response:
        cid = request.url.params["comment_id"]
        if cid == "501":
            return httpx.Response(
                200,
                json={"response": {"items": [{"id": 501, "from_id": 1, "date": 0, "text": "x"}]}},
            )
        if cid == "502":
            return httpx.Response(200, json={"error": {"error_code": 18, "error_msg": "deleted"}})
        return httpx.Response(200, json={"error": {"error_code": 15, "error_msg": "no right"}})

    with respx.mock(base_url=API_BASE) as router:
        byid = router.get("/wall.getById").respond(json=fx("wall_get_by_id.json"))
        router.get("/wall.getComment").mock(side_effect=get_comment)
        alive = await make_collector(vk_rules).exists(
            [
                "vk:post:-1_105",
                "vk:post:-1_104",
                "vk:comment:-1_501",
                "vk:comment:-1_502",
                "vk:comment:-1_503",
            ]
        )
        assert byid.calls[0].request.url.params["posts"] == "-1_105,-1_104"
    # 503 cannot be checked with this token (error 15): kept, never deleted on uncertainty.
    assert alive == {"vk:post:-1_105", "vk:comment:-1_501", "vk:comment:-1_503"}


def test_wall_params() -> None:
    assert wall_params("groups", "1") == {"owner_id": -1}
    assert wall_params("groups", "club123") == {"owner_id": -123}
    assert wall_params("groups", "https://vk.com/apiclub") == {"domain": "apiclub"}
    assert wall_params("walls", "-5") == {"owner_id": -5}
    assert wall_params("walls", "id7") == {"owner_id": 7}
    assert wall_params("walls", "durov") == {"domain": "durov"}


def test_requires_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(TOKEN_ENV, raising=False)
    with pytest.raises(CollectorUnavailable):
        VKCollector.from_env()
    with pytest.raises(CollectorUnavailable):
        VKCollector("")


def test_schema_covers_rules(vk_rules) -> None:
    for rtype, rt in vk_rules["vk"].record_types.items():
        assert set(rt.allowed_fields) == set(VKCollector.schemas[rtype])


def test_attachment_types_are_kinds_only() -> None:
    from cct.collectors.vk.collector import _attachment_types

    item = {
        "attachments": [
            {"type": "photo", "photo": {"id": 1, "sizes": [{"url": "u"}]}},
            {"type": "sticker"},
            {"type": "photo"},
        ]
    }
    assert _attachment_types(item) == ["photo", "sticker"]
    assert _attachment_types({}) is None
