"""TikTok Research API demo: #climatepolicy videos and their comments, mid-Sep to mid-Nov 2026.

Shows: the client-credentials token request, the 60-day window split into two 30-day video
queries, cursor + search_id paging, comment paging, quota accounting, and a video whose
comments could not be fetched recorded as a gap.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from cct.collectors.tiktok_research.collector import TikTokResearchCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep
from cct.stages.ratelimit import QuotaLedger

P = "tiktok_research"
VIDEO_BASE = 7600000000000000000
# Videos (by demo number) with bundled comment pages; video 12 was removed before comments
# were requested; every other video has no comments in the window.
COMMENT_PAGES = {11: 2, 13: 1, 14: 1, 17: 1, 19: 1, 8: 1}
UNAVAILABLE = {12}


def routes(r: Replay) -> None:
    def videos(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        chunk = 1 if body["start_date"] == "20260915" else 2
        page = 2 if body.get("search_id") else 1
        return httpx.Response(200, json=data(P, f"video_query_chunk{chunk}_page{page}.json"))

    def comments(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        n = int(body["video_id"]) - VIDEO_BASE
        if n in UNAVAILABLE:
            return httpx.Response(400, json=data(P, "error_video_unavailable.json"))
        if n not in COMMENT_PAGES:
            return httpx.Response(200, json=data(P, "comments_empty.json"))
        page = 2 if body.get("cursor") else 1
        return httpx.Response(200, json=data(P, f"comments_{n}_page{page}.json"))

    r.route("POST", r"/v2/oauth/token/$", data(P, "token.json"))
    r.route("POST", r"/v2/research/video/query/$", videos)
    r.route("POST", r"/v2/research/video/comment/list/$", comments)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    ledger = QuotaLedger(P, "demo", rules.limits, state)
    return TikTokResearchCollector(
        "demo-client-key",
        "demo-client-secret",
        ledger,
        client=replay.client(),
        requests_per_second=None,
        page_sizes=rules.limits.page_sizes,
        retry_sleep=0,
        sleep=no_sleep,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="#climatepolicy videos and comments (Research API)",
        summary="Videos tagged #climatepolicy and their comments, 2026-09-15 to 2026-11-13.",
        highlights=[
            "Official TikTok Research API for approved researchers: a client-credentials token "
            "is requested first, and credentials never appear in URLs",
            "Video queries may span at most 30 days, so the 60-day window runs as two chunks, "
            "each paged with cursor + search_id",
            "Every video and comment call is charged to the 1,000 requests/day ledger",
            "Research Terms require refreshing data at least every 30 days, so the spec deletes "
            "after 30 days; creator usernames are pseudonymized",
            "A video removed before its comments were requested is recorded as a gap",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "TikTok climate policy explainers demo",
                "research_question": (
                    "How do creators explain climate legislation, and how do audiences respond "
                    "in comments?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0203"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {"queries": ["#climatepolicy"]},
                    "fields": {
                        "video": [
                            "video_id",
                            "username",
                            "create_time",
                            "region_code",
                            "video_description",
                            "hashtag_names",
                            "voice_to_text",
                            "view_count",
                            "like_count",
                            "comment_count",
                            "share_count",
                            "video_duration",
                        ],
                        "comment": [
                            "comment_id",
                            "video_id",
                            "parent_comment_id",
                            "create_time",
                            "text",
                            "like_count",
                            "reply_count",
                        ],
                    },
                    "window": {"start": "2026-09-15", "end": "2026-11-13"},
                    "expected_volume": {"items_per_target": 300, "children_per_item": 50},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US", "CA", "GB"]},
            "privacy": {"pseudonymize": ["username"], "retain_raw_identifiers": False},
            "retention": {"delete_after_days": 30, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
