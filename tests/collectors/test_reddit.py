"""Recorded-response tests for the Reddit Data API collector (no live API calls)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.reddit.collector import API_BASE, TOKEN_URL, RedditCollector
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import PlatformRules, load_platform_rules, validate_rules_file
from cct.core.spec import ProjectSpec
from tests.conftest import RULES_DIR, TODAY, fixture_json
from tests.helpers import make_ctx

CLIENT_ID = "client-id-test"
SECRET = "client-secret-should-never-leak"
UA = "python:org.example.cct-test:v0.1.0 (by /u/example_researcher)"


def rd(name: str) -> Any:
    return fixture_json("reddit", name)


@pytest.fixture(autouse=True)
def _no_reddit_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("CCT_REDDIT_CLIENT_ID", "CCT_REDDIT_CLIENT_SECRET", "CCT_REDDIT_USER_AGENT"):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def rules() -> dict[str, PlatformRules]:
    return {"reddit": load_platform_rules(RULES_DIR / "platforms" / "reddit.yaml")}


def make_spec(targets: dict[str, list[str]] | None = None, fields: Any = None) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "project": {"title": "Reddit test", "institution": "Example University"},
            "sources": [
                {
                    "platform": "reddit",
                    "targets": targets or {"subreddits": ["examplesub"]},
                    "fields": fields
                    or {
                        "post": ["post_id", "title", "author", "created_at"],
                        "comment": ["comment_id", "body", "author"],
                    },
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


def make_collector(**kw: Any) -> RedditCollector:
    kw.setdefault("retry_sleep", 0)
    kw.setdefault("sleep", Sleeps())
    return RedditCollector(CLIENT_ID, SECRET, UA, **kw)


async def collect(c: RedditCollector, ctx: Any) -> list[Any]:
    return [item async for item in c.collect(ctx)]


def records(out: list[Any], rtype: str) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate) and o[TYPE_KEY] == rtype]


@pytest.fixture
def api() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))

        def listing(request: httpx.Request) -> httpx.Response:
            after = request.url.params.get("after")
            pages = {
                None: "subreddit_new_page1.json",
                "t3_p3": "subreddit_new_page2.json",
                "t3_p5": "subreddit_new_page3.json",
            }
            if after not in pages:
                raise AssertionError("collector should stop once a page predates the window")
            return httpx.Response(200, json=rd(pages[after]))

        router.get(f"{API_BASE}/r/examplesub/new").mock(side_effect=listing)
        router.get(f"{API_BASE}/comments/p2").respond(json=rd("comments_p2.json"))
        router.get(f"{API_BASE}/comments/p4").respond(json=rd("comments_p4.json"))
        router.get(f"{API_BASE}/search").respond(json=rd("search_page1.json"))
        yield router


async def test_collects_posts_and_comments_in_window(api, rules) -> None:
    ctx = make_ctx(make_spec(), rules)
    out = await collect(make_collector(), ctx)
    posts = records(out, "post")
    comments = records(out, "comment")

    # p1 is after the window, p3 was removed, p5-p7 predate the window.
    assert [p["post_id"] for p in posts] == ["p2", "p4"]
    p2 = posts[0]
    assert p2[KEY_KEY] == "reddit:post:p2"
    assert p2["created_at"] == "2026-03-20T12:00:00Z"
    assert p2["edited_at"] == "2026-03-21T08:00:00Z"
    assert p2["author_fullname"] == "t2_ap2" and p2["upvote_ratio"] == 0.93
    assert p2["link_flair_text"] == "News"
    assert "author_flair_text" not in p2 and "thumbnail" not in p2
    assert posts[1]["selftext"] is None and posts[1]["domain"] == "example.org"

    # c3 is deleted, c4 is after the window; c2 is a nested reply.
    assert [c["comment_id"] for c in comments] == ["c1", "c2"]
    assert comments[1]["parent_id"] == "t1_c1" and comments[1]["post_id"] == "p2"
    assert comments[1]["depth"] == 1 and comments[1]["is_submitter"] is True

    reasons = {g.reason: g for g in ctx.gaps}
    assert set(reasons) == {"deleted_or_removed", "comments_truncated"}
    assert "11 comments" in reasons["comments_truncated"].detail
    assert not any("/api/morechildren" in str(c.request.url) for c in api.calls)


async def test_auth_headers_and_no_secret_in_urls(api, rules) -> None:
    ctx = make_ctx(make_spec(), rules)
    await collect(make_collector(), ctx)
    token_calls = [c for c in api.calls if str(c.request.url) == TOKEN_URL]
    assert len(token_calls) == 1  # token reused across calls
    assert token_calls[0].request.headers["Authorization"].startswith("Basic ")
    assert b"grant_type=client_credentials" in token_calls[0].request.content
    for call in api.calls:
        assert SECRET not in str(call.request.url)
        assert call.request.headers["User-Agent"] == UA
        if call.request.url.host == "oauth.reddit.com":
            assert call.request.headers["Authorization"] == "Bearer tok-123"
    assert all(c.request.url.host in {"oauth.reddit.com", "www.reddit.com"} for c in api.calls)


async def test_resume_from_listing_cursor_and_done_posts(api, rules) -> None:
    ctx = make_ctx(make_spec(), rules)
    ctx.state.set_checkpoints(
        [
            ("reddit:listing_after", "subreddit:examplesub", "t3_p3"),
            ("reddit:post_done", "p4", True),
        ]
    )
    out = await collect(make_collector(), ctx)
    assert records(out, "post") == []
    listing_calls = [c for c in api.calls if c.request.url.path == "/r/examplesub/new"]
    assert listing_calls[0].request.url.params["after"] == "t3_p3"
    # Cursor advances page by page and is cleared once the listing finishes.
    cursors = [o for o in out if isinstance(o, CursorUpdate) and o.scope == "reddit:listing_after"]
    assert cursors[-1].value == ""


async def test_cursor_updates_emitted(api, rules) -> None:
    ctx = make_ctx(make_spec(), rules)
    out = await collect(make_collector(), ctx)
    done = [o.key for o in out if isinstance(o, CursorUpdate) and o.scope == "reddit:post_done"]
    assert done == ["p2", "p4"]
    afters = [
        o.value for o in out if isinstance(o, CursorUpdate) and o.scope == "reddit:listing_after"
    ]
    assert afters == ["t3_p3", "t3_p5", ""]


async def test_posts_only_skips_comment_calls(api, rules) -> None:
    spec = make_spec(fields={"post": ["post_id"]})
    ctx = make_ctx(spec, rules)
    await collect(make_collector(), ctx)
    assert not any(c.request.url.path.startswith("/comments") for c in api.calls)


async def test_search_queries(api, rules) -> None:
    spec = make_spec(targets={"queries": ["climate policy"]}, fields={"post": ["post_id"]})
    ctx = make_ctx(spec, rules)
    out = await collect(make_collector(), ctx)
    assert [p["post_id"] for p in records(out, "post")] == ["q1"]
    call = next(c for c in api.calls if c.request.url.path == "/search")
    assert call.request.url.params["q"] == "climate policy"
    assert call.request.url.params["sort"] == "new"
    # The single page ended before the window start: recorded as a depth-limit gap.
    assert [g.reason for g in ctx.gaps] == ["listing_exhausted"]


async def test_retries_429_with_retry_after(rules) -> None:
    sleeps = Sleeps()
    with respx.mock() as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))
        route = router.get(f"{API_BASE}/r/examplesub/new")
        route.side_effect = [
            httpx.Response(
                429, headers={"Retry-After": "7"}, json={"message": "Too Many Requests"}
            ),
            httpx.Response(200, json=rd("subreddit_new_page3.json")),
        ]
        ctx = make_ctx(make_spec(fields={"post": ["post_id"]}), rules)
        await collect(make_collector(sleep=sleeps), ctx)
        assert route.call_count == 2
    assert sleeps.calls == [7.0]
    assert ctx.gaps == []


async def test_rate_limit_headers_pause(rules) -> None:
    sleeps = Sleeps()
    with respx.mock() as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))
        router.get(f"{API_BASE}/r/examplesub/new").respond(
            json=rd("subreddit_new_page3.json"),
            headers={
                "X-Ratelimit-Remaining": "0",
                "X-Ratelimit-Reset": "12",
                "X-Ratelimit-Used": "100",
            },
        )
        ctx = make_ctx(make_spec(fields={"post": ["post_id"]}), rules)
        await collect(make_collector(sleep=sleeps), ctx)
    assert sleeps.calls == [12.0]


async def test_persistent_429_records_gap_and_stops(rules) -> None:
    spec = make_spec(targets={"subreddits": ["examplesub", "second"]}, fields={"post": ["post_id"]})
    with respx.mock(assert_all_called=False) as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))
        router.get(f"{API_BASE}/r/examplesub/new").respond(429, headers={"Retry-After": "1"})
        second = router.get(f"{API_BASE}/r/second/new")
        ctx = make_ctx(spec, rules)
        await collect(make_collector(max_retries=2), ctx)
        assert second.call_count == 0
    assert len(ctx.gaps) == 1
    gap = ctx.gaps[0]
    assert gap.reason == "rate_limited"
    assert "subreddit:examplesub" in gap.target and "subreddit:second" in gap.target


async def test_wait_beyond_bound_gives_up(rules) -> None:
    with respx.mock() as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))
        router.get(f"{API_BASE}/r/examplesub/new").respond(429, headers={"Retry-After": "3600"})
        ctx = make_ctx(make_spec(fields={"post": ["post_id"]}), rules)
        await collect(make_collector(max_rate_wait=60), ctx)
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]


async def test_private_subreddit_is_a_gap(rules) -> None:
    with respx.mock() as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))
        router.get(f"{API_BASE}/r/examplesub/new").respond(403, json=rd("error_forbidden.json"))
        ctx = make_ctx(make_spec(), rules)
        out = await collect(make_collector(), ctx)
    assert records(out, "post") == []
    assert [g.reason for g in ctx.gaps] == ["target_unavailable"]
    assert "403" in ctx.gaps[0].detail


async def test_expired_token_is_refreshed_once(rules) -> None:
    with respx.mock() as router:
        token = router.post(TOKEN_URL).respond(json=rd("token.json"))
        route = router.get(f"{API_BASE}/r/examplesub/new")
        route.side_effect = [
            httpx.Response(401, json={"message": "Unauthorized"}),
            httpx.Response(200, json=rd("subreddit_new_page3.json")),
        ]
        ctx = make_ctx(make_spec(fields={"post": ["post_id"]}), rules)
        await collect(make_collector(), ctx)
        assert token.call_count == 2 and route.call_count == 2


async def test_token_failure_does_not_leak_secret(rules) -> None:
    with respx.mock() as router:
        router.post(TOKEN_URL).respond(401, json={"error": f"bad secret {SECRET}"})
        ctx = make_ctx(make_spec(), rules)
        await collect(make_collector(), ctx)
    assert [g.reason for g in ctx.gaps] == ["api_error"]
    assert SECRET not in ctx.gaps[0].detail


async def test_exists_treats_deleted_and_removed_as_gone() -> None:
    with respx.mock() as router:
        router.post(TOKEN_URL).respond(json=rd("token.json"))
        info = router.get(f"{API_BASE}/api/info").respond(json=rd("info.json"))
        c = make_collector()
        keys = [
            "reddit:post:p2",
            "reddit:post:p4",  # author account deleted
            "reddit:post:p9",  # not returned at all
            "reddit:comment:c1",
            "reddit:comment:c3",  # body [removed]
        ]
        alive = await c.exists(keys)
        ids = info.calls[0].request.url.params["id"].split(",")
    assert alive == {"reddit:post:p2", "reddit:comment:c1"}
    assert set(ids) == {"t3_p2", "t3_p4", "t3_p9", "t1_c1", "t1_c3"}


def test_requires_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(CollectorUnavailable):
        RedditCollector.from_env()
    monkeypatch.setenv("CCT_REDDIT_CLIENT_ID", CLIENT_ID)
    monkeypatch.setenv("CCT_REDDIT_CLIENT_SECRET", SECRET)
    with pytest.raises(CollectorUnavailable, match="CCT_REDDIT_USER_AGENT"):
        RedditCollector.from_env()
    monkeypatch.setenv("CCT_REDDIT_USER_AGENT", UA)
    assert RedditCollector.from_env().user_agent == UA


def test_schema_covers_rules(rules) -> None:
    for rtype, rt in rules["reddit"].record_types.items():
        assert set(rt.allowed_fields) == set(RedditCollector.schemas[rtype])


def test_rules_file_valid(rules) -> None:
    r = rules["reddit"]
    assert validate_rules_file(r, TODAY) == []
    assert r.status == "needs_review" or r.signoff is not None
    assert "ml_training" in r.prohibited_uses
    assert set(r.target_kinds) == {"subreddits", "queries"}
