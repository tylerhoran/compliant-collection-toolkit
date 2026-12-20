"""YouTube demo: a local news channel's election coverage in Q1 2026, videos and comments.

Shows: uploads-playlist enumeration across pages that stops once a page predates the window,
quota accounting from the rules file, comment pagination, comments posted after the window
being dropped, and a `comments_disabled` gap.
"""

from __future__ import annotations

from typing import Any

import httpx

from cct.collectors.youtube.collector import YouTubeCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data
from cct.stages.ratelimit import QuotaLedger

P = "youtube"


# Videos whose comment threads are bundled; any other in-window video has no comments yet.
COMMENT_PAGES = {"demo-vid-02": 2, "demo-vid-05": 1, "demo-vid-07": 1, "demo-vid-09": 1}
COMMENTS_DISABLED = {"demo-vid-04"}
PLAYLIST_PAGES = {None: 1, "PAGE2": 2, "PAGE3": 3}


def routes(r: Replay) -> None:
    def playlist(req: httpx.Request) -> httpx.Response:
        page = PLAYLIST_PAGES[req.url.params.get("pageToken")]
        return httpx.Response(200, json=data(P, f"playlist_items_page{page}.json"))

    def threads(req: httpx.Request) -> httpx.Response:
        vid = req.url.params["videoId"]
        if vid in COMMENTS_DISABLED:
            return httpx.Response(403, json=data(P, "error_comments_disabled.json"))
        if vid not in COMMENT_PAGES:
            return httpx.Response(200, json=data(P, "comment_threads_empty.json"))
        page = 2 if req.url.params.get("pageToken") else 1
        return httpx.Response(200, json=data(P, f"comment_threads_{vid}_page{page}.json"))

    r.route("GET", r"/channels$", data(P, "channels_list.json"))
    r.route("GET", r"/playlistItems$", playlist)
    r.route("GET", r"/videos$", data(P, "videos_list.json"))
    r.route("GET", r"/commentThreads$", threads)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    ledger = QuotaLedger(P, "demo", rules.limits, state)
    return YouTubeCollector(
        "demo-key",
        ledger,
        client=replay.client(),
        page_sizes=rules.limits.page_sizes,
        retry_sleep=0,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Local election coverage: news-channel uploads and comments",
        summary="Q1 2026 election videos from @examplenews (Riverton) with their public comments.",
        highlights=[
            "Enumerates uploads via playlistItems (1 unit) instead of search.list (100-call "
            "bucket); paging stops at the first page that predates the window",
            "Every call is charged to the quota ledger from rules/platforms/youtube.yaml "
            "(10,000 units/day)",
            "Comment author channel IDs are pseudonymized before anything is written",
            "A video with comments disabled is recorded as a gap, not silently skipped",
            "YouTube allows at most 30 days of storage, so the spec deletes data after 30 days",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "YouTube local election comments demo",
                "research_question": (
                    "How do audiences discuss local election coverage in YouTube comments?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0001"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {"channels": ["@examplenews"]},
                    "fields": {
                        "video": [
                            "video_id",
                            "channel_id",
                            "channel_title",
                            "published_at",
                            "title",
                            "view_count",
                            "comment_count",
                        ],
                        "comment": [
                            "comment_id",
                            "video_id",
                            "published_at",
                            "text",
                            "like_count",
                            "reply_count",
                            "author_channel_id",
                        ],
                    },
                    "window": {"start": "2026-01-01", "end": "2026-03-31"},
                    "expected_volume": {"items_per_target": 120, "children_per_item": 200},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {"pseudonymize": ["author_channel_id"], "retain_raw_identifiers": False},
            "retention": {"delete_after_days": 30, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
