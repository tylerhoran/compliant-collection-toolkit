"""Media Cloud demo: US regional news coverage of summer 2026 heat waves (story metadata only).

Shows: two boolean queries restricted to a collection, pagination_token paging checkpointed per
query, the weekly request quota charged to the quota ledger, a 429 answered with Retry-After
and retried, an out-of-window story dropped, and an undated story recorded as a gap.
"""

from __future__ import annotations

from typing import Any

import httpx

from cct.collectors.mediacloud.collector import MediaCloudCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep
from cct.stages.ratelimit import QuotaLedger

P = "mediacloud"
Q_HEAT = '"heat wave" OR heatwave OR "excessive heat"'
Q_COOL = '"cooling center*"'
# Fictional Media Cloud collection id ("Demo US regional news").
COLLECTION = "900001"


def routes(r: Replay) -> None:
    throttled: set[str] = set()

    def story_list(req: httpx.Request) -> httpx.Response:
        q = req.url.params["q"]
        token = req.url.params.get("pagination_token")
        if q == Q_HEAT:
            pages = {
                None: "heat_wave_page1.json",
                "eyJzb3J0IjogWzE3ODEwMDAwMDBdfQ==": "heat_wave_page2.json",
                "eyJzb3J0IjogWzE3ODMwMDAwMDBdfQ==": "heat_wave_page3.json",
            }
            name = pages[token]
            # The second page is throttled once (2 requests/minute): Retry-After, then served.
            if name == "heat_wave_page2.json" and name not in throttled:
                throttled.add(name)
                return httpx.Response(
                    429, headers={"Retry-After": "30"}, json=data(P, "error_rate_limited.json")
                )
            return httpx.Response(200, json=data(P, name))
        name = "cooling_centers_page2.json" if token else "cooling_centers_page1.json"
        return httpx.Response(200, json=data(P, name))

    r.route("GET", r"/api/search/story-list$", story_list)
    # Used only by deletion checks (`exists`); story metadata is still listed in the index.
    r.route("GET", r"/api/search/story$", data(P, "story_detail.json"))


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    ledger = QuotaLedger(P, "demo", rules.limits, state)
    return MediaCloudCollector(
        "demo-key",
        client=replay.client(),
        requests_per_second=None,
        sleep=no_sleep,
        ledger=ledger,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="News coverage of summer heat waves",
        summary="Story metadata from a fictional US regional-news collection, June-August 2026.",
        highlights=[
            "Metadata only (title, URL, outlet, dates, language); full story text is never "
            "requested",
            "Every request is charged to the 4,000-requests-per-week ledger from "
            "rules/platforms/mediacloud.yaml",
            "pagination_token paging is checkpointed per query; a 429 is retried after Retry-After",
            "A story with no publish_date is recorded as a gap; a pre-window story is dropped",
            "Media Cloud rules are needs_review, so real builds stay blocked until a human "
            "verifies the quota and terms",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "Heat-wave news coverage demo",
                "research_question": (
                    "How did regional news outlets frame public-health responses to the "
                    "summer 2026 heat waves?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0201"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {"queries": [Q_HEAT, Q_COOL], "collections": [COLLECTION]},
                    "fields": {
                        "story": [
                            "story_id",
                            "title",
                            "url",
                            "publish_date",
                            "indexed_date",
                            "media_name",
                            "media_url",
                            "language",
                        ]
                    },
                    "window": {"start": "2026-06-01", "end": "2026-08-31"},
                }
            ],
            "population": {"includes_minors": False, "regions": ["US"]},
            "privacy": {"pseudonymize": [], "retain_raw_identifiers": False},
            "retention": {"delete_after_days": 1095, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
