"""VK demo: a city public-transport community, a closed wall, and a keyword search, Oct-Nov 2026.

Shows: wall.get offset paging that skips an old pinned post and stops once a page predates the
window, newsfeed.search `next_from` paging, wall.getComments paging, the monthly call ledger,
a members-only wall recorded as a gap, and a post found by both the wall and the search that
is written once. Page sizes are lowered (5 / 4) so paging is visible with a small dataset.
"""

from __future__ import annotations

from typing import Any

import httpx

from cct.collectors.vk.collector import VKCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep
from cct.stages.ratelimit import QuotaLedger

P = "vk"
CLOSED_WALL = "-900000002"
PAGE_SIZES = {"wall.get": 5, "wall.getComments": 5, "newsfeed.search": 4}
COMMENT_FILES = {
    ("58", "0"): "wall_get_comments_58_page1.json",
    ("58", "5"): "wall_get_comments_58_page2.json",
    ("57", "0"): "wall_get_comments_57.json",
    ("55", "0"): "wall_get_comments_55.json",
    ("2240", "0"): "wall_get_comments_2240.json",
}


def routes(r: Replay) -> None:
    def wall(req: httpx.Request) -> httpx.Response:
        if req.url.params.get("owner_id") == CLOSED_WALL:
            return httpx.Response(200, json=data(P, "error_access_denied.json"))
        page = int(req.url.params["offset"]) // PAGE_SIZES["wall.get"] + 1
        return httpx.Response(200, json=data(P, f"wall_get_page{page}.json"))

    def comments(req: httpx.Request) -> httpx.Response:
        key = (req.url.params["post_id"], req.url.params["offset"])
        return httpx.Response(200, json=data(P, COMMENT_FILES[key]))

    def search(req: httpx.Request) -> httpx.Response:
        page = "newsfeed_search_page2.json" if req.url.params.get("start_from") else None
        return httpx.Response(200, json=data(P, page or "newsfeed_search_page1.json"))

    r.route("GET", r"/method/wall\.get$", wall)
    r.route("GET", r"/method/wall\.getComments$", comments)
    r.route("GET", r"/method/newsfeed\.search$", search)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    return VKCollector(
        "demo-access-token",
        client=replay.client(),
        requests_per_second=None,
        page_sizes={**rules.limits.page_sizes, **PAGE_SIZES},
        retry_sleep=0,
        sleep=no_sleep,
        ledger=QuotaLedger(P, "demo", rules.limits, state),
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="City transit community: posts, comments and a keyword search",
        summary="Posts and comments from a public-transport community plus a search, Oct-Nov 2026.",
        highlights=[
            "Official VK API (v5.199); the access token goes in the Authorization header, never "
            "in the URL",
            "Every call is charged to the 10,000 calls/month ledger (unverified business "
            "account cap from the rules file)",
            "wall.get pages by offset and ignores the old pinned post when deciding to stop; "
            "newsfeed.search follows next_from; comments page by offset",
            "Owner, author, signer, repost and reply-to ids are pseudonymized; deleted comments "
            "are skipped",
            "A members-only wall (VK error 15) is recorded as an access_denied gap; a post found "
            "on the wall and again by the search is written once (dedupe drops the repeat)",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "VK public transport debate demo",
                "research_question": (
                    "How do residents discuss a tram extension and fare reform in local "
                    "online communities?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0204"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {
                        "groups": ["demo_city_transit"],
                        "walls": [CLOSED_WALL],
                        "queries": ["tram line extension"],
                    },
                    "fields": {
                        "post": [
                            "post_id",
                            "owner_id",
                            "from_id",
                            "signer_id",
                            "date",
                            "text",
                            "post_type",
                            "comments_count",
                            "likes_count",
                            "reposts_count",
                            "views_count",
                            "is_pinned",
                            "repost_of",
                        ],
                        "comment": [
                            "comment_id",
                            "post_id",
                            "owner_id",
                            "from_id",
                            "date",
                            "text",
                            "reply_to_user",
                            "reply_to_comment",
                            "likes_count",
                            "thread_count",
                        ],
                    },
                    "window": {"start": "2026-10-01", "end": "2026-11-30"},
                    "expected_volume": {"items_per_target": 60, "children_per_item": 20},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["RU"]},
            "privacy": {
                "pseudonymize": ["owner_id", "from_id", "signer_id", "repost_of", "reply_to_user"],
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
