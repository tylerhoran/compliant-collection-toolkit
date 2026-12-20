"""Recorded-response tests for the Bluesky collector (no live API calls)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.base import CollectorUnavailable
from cct.collectors.bluesky.collector import (
    APP_PASSWORD_ENV,
    APPVIEW_PROXY,
    HANDLE_ENV,
    PUBLIC_APPVIEW,
    SERVICE_ENV,
    BlueskyCollector,
)
from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate
from cct.core.rules import PlatformRules, load_platform_rules
from cct.core.spec import ProjectSpec
from cct.core.state import StateStore
from cct.stages.ratelimit import QuotaLedger
from tests.conftest import RULES_DIR, TODAY, fixture_json
from tests.helpers import make_ctx

ENTRYWAY = "https://bsky.social"
PDS = "https://morel.us-east.host.bsky.network"
PASSWORD = "app-pass-should-never-leak"
A = "did:plc:alice000000000000000000"


def bs(name: str) -> Any:
    return fixture_json("bluesky", name)


@pytest.fixture(autouse=True)
def _no_bluesky_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (HANDLE_ENV, APP_PASSWORD_ENV, SERVICE_ENV):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def bs_rules() -> dict[str, PlatformRules]:
    return {"bluesky": load_platform_rules(RULES_DIR / "platforms" / "bluesky.yaml")}


def make_spec(targets: dict[str, list[str]], fields: list[str] | None = None) -> ProjectSpec:
    return ProjectSpec.model_validate(
        {
            "spec_version": 1,
            "project": {
                "title": "Bluesky test",
                "research_question": "Test?",
                "pi": "Dr. Test",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "IRB-T"},
            },
            "sources": [
                {
                    "platform": "bluesky",
                    "targets": targets,
                    "fields": fields or ["uri", "text", "created_at", "author_did"],
                    "window": {"start": "2026-01-01", "end": "2026-03-31"},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {"pseudonymize": ["author_did"], "retain_raw_identifiers": False},
            "retention": {"delete_after_days": 365, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        }
    )


def make_collector(
    state: StateStore, rules: dict[str, PlatformRules], sessions_per_day: int | None = None, **kw
) -> BlueskyCollector:
    limits = rules["bluesky"].limits
    if sessions_per_day is not None:
        limits = limits.model_copy(
            update={"separate_buckets": {"com.atproto.server.createSession": sessions_per_day}}
        )
    ledger = QuotaLedger(
        "bluesky",
        "acct",
        limits,
        state,
        safety_margin=0.0,
        now=lambda: datetime(2026, 12, 19, 12, tzinfo=UTC),
    )
    sleeps: list[float] = []

    async def fake_sleep(s: float) -> None:
        sleeps.append(s)

    c = BlueskyCollector(
        "collector.bsky.social",
        PASSWORD,
        ledger,
        page_sizes=limits.page_sizes,
        retry_sleep=0,
        sleep=fake_sleep,
        clock=lambda: 1_000.0,
        **kw,
    )
    c.sleeps = sleeps  # type: ignore[attr-defined]
    return c


async def collect(collector: BlueskyCollector, ctx) -> list[Any]:
    return [item async for item in collector.collect(ctx)]


def records(out: list[Any]) -> list[dict[str, Any]]:
    return [o for o in out if not isinstance(o, CursorUpdate)]


@pytest.fixture
def mock_bsky() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )

        def search(request: httpx.Request) -> httpx.Response:
            cursor = request.url.params.get("cursor")
            if cursor is None:
                return httpx.Response(200, json=bs("search_page1.json"))
            assert cursor == "SCURSOR2"
            return httpx.Response(200, json=bs("search_page2.json"))

        def feed(request: httpx.Request) -> httpx.Response:
            if request.url.params["actor"] == "nobody.test":
                return httpx.Response(400, json=bs("error_profile_not_found.json"))
            cursor = request.url.params.get("cursor")
            pages = {None: 1, "FCURSOR2": 2, "FCURSOR3": 3}
            if cursor not in pages:
                raise AssertionError("collector should stop once a page predates the window")
            return httpx.Response(200, json=bs(f"author_feed_page{pages[cursor]}.json"))

        router.get(f"{PDS}/xrpc/app.bsky.feed.searchPosts").mock(side_effect=search)
        router.get(f"{PDS}/xrpc/app.bsky.feed.getAuthorFeed").mock(side_effect=feed)
        yield router


# --------------------------------------------------------------------------- tests


async def test_search_field_mapping_and_window(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["election"]}), bs_rules)
    out = await collect(make_collector(ctx.state, bs_rules), ctx)
    recs = records(out)
    # The third hit is backdated (createdAt before the window) and is filtered out.
    assert [r["uri"].rsplit("/", 1)[1] for r in recs] == ["3ks0000000001", "3ks0000000002"]
    first, second = recs
    assert first[TYPE_KEY] == "post"
    assert first[KEY_KEY] == f"bluesky:post:at://{A}/app.bsky.feed.post/3ks0000000001"
    assert first["author_did"] == A and first["author_handle"] == "alice.bsky.social"
    assert first["created_at"] == "2026-03-30T18:00:00Z"
    assert first["indexed_at"] == "2026-03-30T18:00:01.234000Z"
    assert (first["like_count"], first["repost_count"], first["reply_count"]) == (12, 3, 2)
    assert first["quote_count"] == 1
    assert first["hashtags"] == ["election", "civics"]
    assert first["embed_type"] == "app.bsky.embed.record"
    assert first["quote_uri"].endswith("/app.bsky.feed.post/3kq0000000001")
    assert first["langs"] == ["en"] and first["reply_parent_uri"] is None
    assert second["reply_parent_uri"].endswith("/3kparent")
    assert second["reply_root_uri"].endswith("/3kroot")
    assert second["langs"] == ["en", "es"] and second["hashtags"] is None
    # No PII beyond the allowed schema (e.g. avatar, displayName) leaks into records.
    allowed = set(BlueskyCollector.schemas["post"]) | {TYPE_KEY, KEY_KEY, "_collected_at"}
    assert set(first) <= allowed
    assert ctx.gaps == []


async def test_search_sends_window_and_auth_headers(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["election"]}), bs_rules)
    await collect(make_collector(ctx.state, bs_rules), ctx)
    calls = [c for c in mock_bsky.calls if "searchPosts" in str(c.request.url)]
    params = calls[0].request.url.params
    assert params["since"] == "2026-01-01T00:00:00Z"
    assert params["until"] == "2026-04-01T00:00:00Z"
    assert params["sort"] == "latest" and params["limit"] == "100"
    for call in mock_bsky.calls:
        assert PASSWORD not in str(call.request.url)
        assert "ACCESS-JWT" not in str(call.request.url)
    assert calls[0].request.headers["Authorization"] == "Bearer ACCESS-JWT-1"
    assert calls[0].request.headers["atproto-proxy"] == APPVIEW_PROXY
    login = mock_bsky.calls[0].request
    assert login.method == "POST" and PASSWORD in login.content.decode()


async def test_author_feed_window_reposts_and_early_stop(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"actors": ["@alice.bsky.social"]}), bs_rules)
    out = await collect(make_collector(ctx.state, bs_rules), ctx)
    recs = records(out)
    # page1: pin skipped, after-window excluded, repost kept and flagged; page2: Jan 1 in,
    # Dec 20 out; page3 all older.
    assert [r["text"] for r in recs] == [
        "in window with media https://news.example.com/a",
        "reposted by alice",
        "early january",
    ]
    media, repost, reply = recs
    assert media["embed_type"] == "app.bsky.embed.recordWithMedia"
    assert media["quote_uri"].endswith("/3kq0000000009") and media["langs"] is None
    assert media["quote_author_did"] == "did:plc:carol000000000000000000"
    assert media["quote_author_handle"] == "carol.example.org"
    # Link facets: tracking parameter and fragment dropped, host lower-cased, de-duplicated.
    assert media["urls"] == ["https://news.example.com/a"]
    assert media["is_repost"] is False and media["reposted_by_did"] is None
    # Repost: original author kept, reposting account and time recorded, separate record key.
    assert repost["is_repost"] is True and repost["author_handle"] == "bob.example.com"
    assert repost["reposted_by_did"] == A and repost["reposted_by_handle"] == "alice.bsky.social"
    assert repost["reposted_at"] == "2026-03-14T01:00:00Z"
    assert repost[KEY_KEY] == f"bluesky:post:{repost['uri']}#repost:{A}"
    assert reply["urls"] == ["https://example.org/report"]
    bob = "did:plc:bob00000000000000000000"
    assert reply["reply_parent_author_did"] == bob and reply["reply_root_author_did"] == bob
    feed_calls = [c for c in mock_bsky.calls if "getAuthorFeed" in str(c.request.url)]
    assert len(feed_calls) == 3
    assert feed_calls[0].request.url.params["actor"] == "alice.bsky.social"
    assert feed_calls[0].request.url.params["filter"] == "posts_with_replies"
    updates = [(o.scope, o.key, o.value) for o in out if isinstance(o, CursorUpdate)]
    assert ("bluesky:author_cursor", "alice.bsky.social", "FCURSOR2") in updates
    assert updates[-1] == ("bluesky:actor_done", "alice.bsky.social", True)


async def test_resume_from_cursor_checkpoints(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["election"], "actors": ["alice.bsky.social"]}), bs_rules)
    ctx.state.set_checkpoints(
        [
            ("bluesky:search_cursor", "election", "SCURSOR2"),
            ("bluesky:author_cursor", "alice.bsky.social", "FCURSOR3"),
        ]
    )
    out = await collect(make_collector(ctx.state, bs_rules), ctx)
    # Search resumes on page 2 (only a backdated hit); feed resumes on page 3 (all older).
    assert records(out) == []
    urls = [str(c.request.url) for c in mock_bsky.calls]
    assert not any("searchPosts" in u and "cursor" not in u for u in urls)
    assert ctx.gaps == []


async def test_finished_targets_are_skipped(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["election"]}), bs_rules)
    ctx.state.set_checkpoints([("bluesky:query_done", "election", True)])
    out = await collect(make_collector(ctx.state, bs_rules), ctx)
    assert out == [] and len(mock_bsky.calls) == 0


async def test_search_truncation_records_gap(bs_rules) -> None:
    page = bs("search_page2.json") | {"hitsTotal": 5000}
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )
        router.get(f"{PDS}/xrpc/app.bsky.feed.searchPosts").respond(json=page)
        ctx = make_ctx(make_spec({"queries": ["q"]}), bs_rules)
        await collect(make_collector(ctx.state, bs_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["search_results_truncated"]


async def test_actor_not_found_gap_continues(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"actors": ["nobody.test", "alice.bsky.social"]}), bs_rules)
    out = await collect(make_collector(ctx.state, bs_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["actor_not_found"]
    assert len(records(out)) == 3  # alice still collected (two posts and a repost)


async def test_rate_limit_waits_then_succeeds(bs_rules) -> None:
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )
        route = router.get(f"{PDS}/xrpc/app.bsky.feed.searchPosts")
        route.side_effect = [
            httpx.Response(
                429, json=bs("error_rate_limit.json"), headers={"ratelimit-reset": "1030"}
            ),
            httpx.Response(200, json=bs("search_page2.json")),
        ]
        ctx = make_ctx(make_spec({"queries": ["q"]}), bs_rules)
        c = make_collector(ctx.state, bs_rules)
        await collect(c, ctx)
        assert route.call_count == 2
    assert c.sleeps == [30.0]  # type: ignore[attr-defined]


async def test_rate_limit_give_up_records_gap(bs_rules) -> None:
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )
        router.get(f"{PDS}/xrpc/app.bsky.feed.searchPosts").respond(
            429, json=bs("error_rate_limit.json"), headers={"retry-after": "3600"}
        )
        ctx = make_ctx(make_spec({"queries": ["q1", "q2"]}), bs_rules)
        out = await collect(make_collector(ctx.state, bs_rules), ctx)
    assert records(out) == []
    assert [g.reason for g in ctx.gaps] == ["rate_limited"]
    assert ctx.gaps[0].target == "query:q1, query:q2"


async def test_session_quota_exhausted(bs_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["q"]}), bs_rules)
    day = date(2026, 12, 19)
    ctx.state.quota_add("bluesky", "acct", day, "com.atproto.server.createSession", 2)
    with respx.mock(assert_all_called=False) as router:
        login = router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession")
        await collect(make_collector(ctx.state, bs_rules, sessions_per_day=2), ctx)
        assert login.call_count == 0
    assert [g.reason for g in ctx.gaps] == ["quota_exhausted"]


async def test_login_charges_ledger(mock_bsky, bs_rules) -> None:
    ctx = make_ctx(make_spec({"queries": ["election"]}), bs_rules)
    await collect(make_collector(ctx.state, bs_rules), ctx)
    used = ctx.state.quota_used(
        "bluesky", "acct", date(2026, 12, 19), "com.atproto.server.createSession"
    )
    assert used == 1


async def test_bad_credentials_record_auth_gap(bs_rules) -> None:
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            401, json=bs("error_auth_required.json")
        )
        ctx = make_ctx(make_spec({"queries": ["q"]}), bs_rules)
        await collect(make_collector(ctx.state, bs_rules), ctx)
    assert [g.reason for g in ctx.gaps] == ["auth_failed"]
    assert PASSWORD not in ctx.gaps[0].detail


async def test_expired_token_is_refreshed(bs_rules) -> None:
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )
        refresh = router.post(f"{PDS}/xrpc/com.atproto.server.refreshSession").respond(
            json=bs("refresh_session.json")
        )
        route = router.get(f"{PDS}/xrpc/app.bsky.feed.searchPosts")
        route.side_effect = [
            httpx.Response(400, json=bs("error_expired_token.json")),
            httpx.Response(200, json={"posts": bs("search_page2.json")["posts"]}),
        ]
        ctx = make_ctx(make_spec({"queries": ["q"]}), bs_rules)
        await collect(make_collector(ctx.state, bs_rules), ctx)
        assert refresh.calls[0].request.headers["Authorization"] == "Bearer REFRESH-JWT-1"
        assert route.calls[1].request.headers["Authorization"] == "Bearer ACCESS-JWT-2"
    assert ctx.gaps == []


async def test_retries_server_errors(bs_rules) -> None:
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )
        route = router.get(f"{PDS}/xrpc/app.bsky.feed.searchPosts")
        route.side_effect = [httpx.Response(502), httpx.Response(200, json={"posts": []})]
        ctx = make_ctx(make_spec({"queries": ["q"]}), bs_rules)
        await collect(make_collector(ctx.state, bs_rules), ctx)
        assert route.call_count == 2


async def test_exists_batches_by_25(bs_rules) -> None:
    alive_uri = f"at://{A}/app.bsky.feed.post/3ks0000000001"
    keys = [f"bluesky:post:{alive_uri}"] + [
        f"bluesky:post:at://{A}/app.bsky.feed.post/gone{i}" for i in range(29)
    ]
    with respx.mock() as router:
        router.post(f"{ENTRYWAY}/xrpc/com.atproto.server.createSession").respond(
            json=bs("create_session.json")
        )
        route = router.get(f"{PDS}/xrpc/app.bsky.feed.getPosts")
        route.side_effect = [
            httpx.Response(200, json=bs("get_posts.json")),
            httpx.Response(200, json={"posts": []}),
        ]
        c = make_collector(StateStore(":memory:"), bs_rules)
        alive = await c.exists(keys)
        assert route.call_count == 2
        assert len(route.calls[0].request.url.params.get_list("uris")) == 25
        assert len(route.calls[1].request.url.params.get_list("uris")) == 5
    assert alive == {f"bluesky:post:{alive_uri}"}


def test_requires_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(CollectorUnavailable):
        BlueskyCollector("", "", None)
    assert BlueskyCollector.from_env(lambda a: None).public  # no credentials: public mode
    monkeypatch.setenv(HANDLE_ENV, "collector.bsky.social")
    with pytest.raises(CollectorUnavailable):
        BlueskyCollector.from_env(lambda a: None)
    monkeypatch.setenv(APP_PASSWORD_ENV, PASSWORD)
    monkeypatch.setenv(SERVICE_ENV, "http://insecure.example")
    with pytest.raises(CollectorUnavailable):
        BlueskyCollector.from_env(lambda a: None)
    monkeypatch.delenv(SERVICE_ENV)
    c = BlueskyCollector.from_env(lambda a: None)
    assert c.service == ENTRYWAY


def test_schema_covers_rules(bs_rules) -> None:
    r = bs_rules["bluesky"]
    assert r.platform == BlueskyCollector.platform == BlueskyCollector.name
    for rtype, rt in r.record_types.items():
        assert set(rt.allowed_fields) == set(BlueskyCollector.schemas[rtype])


def test_rules_file_valid(bs_rules) -> None:
    from cct.core.rules import validate_rules_file

    assert validate_rules_file(bs_rules["bluesky"], TODAY) == []
    assert Path(RULES_DIR / "platforms" / "bluesky.yaml").exists()


async def test_public_mode_reads_author_feeds_without_login(bs_rules, tmp_path: Path) -> None:
    state = StateStore(tmp_path / "s.sqlite")
    spec = make_spec({"actors": [A], "queries": ["heat pump"]})
    ctx = make_ctx(spec, bs_rules)
    ctx.state = state
    c = BlueskyCollector.from_env(lambda a: None, retry_sleep=0)
    with respx.mock(assert_all_called=True) as router:
        feed = router.get(f"{PUBLIC_APPVIEW}/xrpc/app.bsky.feed.getAuthorFeed").respond(
            json=bs("author_feed_page3.json")
        )
        out = await collect(c, ctx)
    sent = feed.calls[0].request
    assert "authorization" not in sent.headers and "atproto-proxy" not in sent.headers
    assert [g.reason for g in ctx.gaps] == ["requires_login"]
    assert all(r[TYPE_KEY] == "post" for r in records(out))
    await c.aclose()


async def test_named_accounts_resolve_to_dids_once(mock_bsky, bs_rules) -> None:
    """Listed handles are resolved to DIDs at start (getProfiles); pairs seen later are learned."""
    profiles = {
        "profiles": [
            {"did": "did:plc:bob00000000000000000000", "handle": "bob.example.com"},
        ]
    }
    route = mock_bsky.get(f"{PDS}/xrpc/app.bsky.actor.getProfiles").respond(json=profiles)
    spec = make_spec({"actors": ["alice.bsky.social"]})
    spec = spec.model_copy(
        update={
            "privacy": spec.privacy.model_copy(
                update={
                    "named_accounts": spec.privacy.named_accounts.model_copy(
                        update={
                            "justification": "Outlet.",
                            "accounts": {"bluesky": ["bob.example.com"]},
                        }
                    )
                }
            )
        }
    )
    ctx = make_ctx(spec, bs_rules)
    collector = make_collector(ctx.state, bs_rules)
    await collect(collector, ctx)
    await collect(collector, ctx)  # a second target: no second resolution
    assert route.call_count == 1
    assert route.calls[0].request.url.params.get_list("actors") == ["bob.example.com"]
    assert ctx.named_aliases == {"did:plc:bob00000000000000000000", "bob.example.com"}
    # Nobody else is learned (alice and carol appear in the feed but are not listed).
    assert not any("alice" in a or "carol" in a for a in ctx.named_aliases)
