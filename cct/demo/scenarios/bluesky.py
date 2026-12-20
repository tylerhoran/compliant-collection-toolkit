"""Bluesky demo: climate-policy discussion of a home-energy rebate in Q1 2026.

Shows: app-password session creation charged to the createSession ledger bucket, keyword search
(`queries`) with cursor paging and a `search_results_truncated` gap when fewer posts come back
than hitsTotal, author feeds (`actors`) that flag reposts (`is_repost`, reposting account) and
stop paging once a page predates the window, an `actor_not_found` gap for an account that no
longer exists, deduplication of a post found by both routes, and pseudonymization of AT-URIs
(which embed the author's DID) with the deletion-lookup vault so platform deletions can still be
honored.
"""

from __future__ import annotations

from typing import Any

import httpx

from cct.collectors.bluesky.collector import BlueskyCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep
from cct.stages.ratelimit import QuotaLedger

P = "bluesky"
# actor -> {cursor: page file}
FEEDS: dict[str, dict[str | None, str]] = {
    "climatedesk.example": {
        None: "author_feed_climatedesk_page1.json",
        "DEMO_F2": "author_feed_climatedesk_page2.json",
        "DEMO_F3": "author_feed_climatedesk_page3.json",
    },
    "gridwatch.example": {None: "author_feed_gridwatch_page1.json"},
}
SEARCH: dict[str | None, str] = {None: "search_page1.json", "DEMO_S2": "search_page2.json"}


def routes(r: Replay) -> None:
    def search(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=data(P, SEARCH[req.url.params.get("cursor")]))

    def feed(req: httpx.Request) -> httpx.Response:
        pages = FEEDS.get(req.url.params["actor"])
        if pages is None:  # the account was deleted or deactivated
            return httpx.Response(400, json=data(P, "error_profile_not_found.json"))
        return httpx.Response(200, json=data(P, pages[req.url.params.get("cursor")]))

    r.route("POST", r"/xrpc/com\.atproto\.server\.createSession$", data(P, "create_session.json"))
    r.route("GET", r"/xrpc/app\.bsky\.feed\.searchPosts$", search)
    r.route("GET", r"/xrpc/app\.bsky\.feed\.getAuthorFeed$", feed)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    ledger = QuotaLedger(P, "demo", rules.limits, state)
    return BlueskyCollector(
        "demo-research-lab.example",
        "demo-app-password",
        ledger,
        client=replay.client(),
        page_sizes=rules.limits.page_sizes,
        retry_sleep=0,
        sleep=no_sleep,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Climate-policy talk about a home-energy rebate",
        summary="Q1 2026 Bluesky posts matching 'heat pump rebate', plus two fictional "
        "climate-news accounts' own posts and replies.",
        highlights=[
            "Reads go through the account's PDS with an app password; the one createSession "
            "call is charged to its 300/day ledger bucket from rules/platforms/bluesky.yaml",
            "Search reports a search_results_truncated gap (10 of hitsTotal=14), and a deleted "
            "account in the actor list is recorded as actor_not_found",
            "Author feeds keep reposts as flagged records (is_repost, reposted_by_*) and stop "
            "paging at the first page older than the window",
            "AT-URIs embed the author's DID, so uri, reply and quote URIs are pseudonymized too; "
            "the deletion-lookup vault keeps original keys outside the dataset so deletions "
            "(required by Bluesky's Developer Guidelines) can still be honored",
            "A post found by both search and its author's feed is written once (dedupe)",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "Bluesky home-energy rebate discourse demo",
                "research_question": (
                    "How do residents, installers and local news accounts discuss access to a "
                    "state heat-pump rebate program?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0003"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {
                        "queries": ["heat pump rebate"],
                        "actors": [
                            "climatedesk.example",
                            "gridwatch.example",
                            "formercouncil.example",
                        ],
                    },
                    "fields": [
                        "uri",
                        "cid",
                        "author_did",
                        "author_handle",
                        "text",
                        "created_at",
                        "indexed_at",
                        "reply_count",
                        "repost_count",
                        "like_count",
                        "quote_count",
                        "langs",
                        "reply_parent_uri",
                        "reply_root_uri",
                        "quote_uri",
                        "embed_type",
                        "hashtags",
                    ],
                    "window": {"start": "2026-01-01", "end": "2026-03-31"},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {
                "pseudonymize": [
                    "uri",
                    "author_did",
                    "author_handle",
                    "reply_parent_uri",
                    "reply_root_uri",
                    "quote_uri",
                ],
                "retain_raw_identifiers": False,
                "deletion_lookup_vault": True,
            },
            "retention": {"delete_after_days": 365, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
