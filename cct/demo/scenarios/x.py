"""X demo: flu-shot messaging, Dec 1-15 2026: a recent-search query plus a health department's
timeline.

Shows: next_token / pagination_token paging, the 7-day recent-search limit recorded as a gap
for the older part of the window (the collector's clock is pinned for a stable demo), an
unknown account recorded as a gap, and a post found by both targets written once.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx

from cct.collectors.x.collector import XCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep

P = "x"
# The replay runs as if collected on 2026-12-16, one day after the window ends, so recent
# search (last 7 days) reaches back only to 2026-12-09.
DEMO_NOW = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


def routes(r: Replay) -> None:
    def search(req: httpx.Request) -> httpx.Response:
        page = "search_recent_page2.json" if req.url.params.get("next_token") else None
        return httpx.Response(200, json=data(P, page or "search_recent_page1.json"))

    def user(req: httpx.Request) -> httpx.Response:
        name = req.url.path.rsplit("/", 1)[-1]
        found = name.lower() == "democountyhealth"
        return httpx.Response(
            200, json=data(P, "user_by_username.json" if found else "user_not_found.json")
        )

    def timeline(req: httpx.Request) -> httpx.Response:
        page = "user_tweets_page2.json" if req.url.params.get("pagination_token") else None
        return httpx.Response(200, json=data(P, page or "user_tweets_page1.json"))

    r.route("GET", r"/2/tweets/search/recent$", search)
    r.route("GET", r"/2/users/by/username/[^/]+$", user)
    r.route("GET", r"/2/users/\d+/tweets$", timeline)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    return XCollector(
        "demo-bearer-token",
        client=replay.client(),
        requests_per_second=None,
        page_sizes=rules.limits.page_sizes,
        retry_sleep=0,
        sleep=no_sleep,
        now=lambda: DEMO_NOW,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Flu-shot messaging: search and a health department timeline",
        summary="Posts matching a flu-shot query and @DemoCountyHealth's timeline, Dec 1-15 2026.",
        highlights=[
            "Official X API v2 with an app bearer token in the Authorization header, never in "
            "URLs; paging follows next_token (search) and pagination_token (timeline)",
            "Recent search covers only the last 7 days: Dec 1-9 is recorded as an "
            "outside_recent_search_range gap instead of silently missing (full archive is a "
            "separate, needs_review program)",
            "Author ids, usernames and reply-to ids are pseudonymized before anything is written",
            "X requires removing deleted or protected posts, so the spec honors platform "
            "deletions; ml_training is a prohibited use and is not declared",
            "An account that no longer exists is an account_not_found gap; a post matched by "
            "both the query and the timeline is written once",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "X flu vaccination messaging demo",
                "research_question": (
                    "How does public-health flu-vaccine messaging circulate and get discussed "
                    "during the early flu season?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0202"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {
                        "queries": ["(flu shot OR #FluShot) lang:en -is:retweet"],
                        "accounts": ["@DemoCountyHealth", "@former_clinic_demo"],
                    },
                    "fields": [
                        "post_id",
                        "author_id",
                        "username",
                        "text",
                        "created_at",
                        "conversation_id",
                        "lang",
                        "in_reply_to_user_id",
                        "referenced_post_ids",
                        "referenced_post_types",
                        "hashtags",
                        "repost_count",
                        "reply_count",
                        "like_count",
                        "quote_count",
                        "impression_count",
                    ],
                    "window": {"start": "2026-12-01", "end": "2026-12-15"},
                    "expected_volume": {"items_per_target": 200},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {
                "pseudonymize": ["author_id", "username", "in_reply_to_user_id"],
                "retain_raw_identifiers": False,
            },
            "retention": {"delete_after_days": 365, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
