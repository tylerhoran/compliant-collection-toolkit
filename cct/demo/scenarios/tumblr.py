"""Tumblr demo: posts tagged "climate policy" and a local climate newsletter blog, Oct-Nov 2026.

Shows: `before`-timestamp pagination that stops once a page reaches the window start, the
`api_key` query parameter redacted in the request log, quota accounting, a duplicate post
(seen by tag and on the blog) dropped by dedupe, and a missing blog recorded as a gap.
"""

from __future__ import annotations

from typing import Any

import httpx

from cct.collectors.tumblr.collector import TumblrCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep
from cct.stages.ratelimit import QuotaLedger

P = "tumblr"


def _paged(pages: list[str]) -> Any:
    """Serve newest-first pages by the `before` cursor: the first page entirely older."""

    def handler(req: httpx.Request) -> httpx.Response:
        before = int(req.url.params["before"])
        for name in pages:
            body = data(P, name)
            resp = body["response"]
            posts = resp if isinstance(resp, list) else resp["posts"]
            if max(p["timestamp"] for p in posts) < before:
                return httpx.Response(200, json=body)
        empty: Any = [] if pages[0].startswith("tagged") else {"posts": []}
        return httpx.Response(200, json={"meta": {"status": 200, "msg": "OK"}, "response": empty})

    return handler


def routes(r: Replay) -> None:
    r.route(
        "GET",
        r"/v2/tagged$",
        _paged(["tagged_page1.json", "tagged_page2.json", "tagged_page3.json"]),
    )
    r.route(
        "GET",
        r"/v2/blog/civic-climate-desk\.tumblr\.com/posts$",
        _paged(["blog_posts_page1.json", "blog_posts_page2.json"]),
    )
    r.route(
        "GET",
        r"/v2/blog/[^/]+/posts$",
        lambda _req: httpx.Response(404, json=data(P, "error_blog_not_found.json")),
    )


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    ledger = QuotaLedger(P, "demo", rules.limits, state)
    return TumblrCollector(
        "demo-key",
        ledger,
        client=replay.client(),
        requests_per_second=None,
        retry_sleep=0,
        sleep=no_sleep,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Climate-policy posts by tag and blog",
        summary='Posts tagged "climate policy" and a local newsletter blog, Oct-Nov 2026.',
        highlights=[
            "Official Tumblr API v2; api_key is shown as [redacted] in the request "
            "log and in every error or gap",
            "Pages back through `before` timestamps and stops once a page reaches the window "
            "start; each call is charged to the 5,000 calls/day ledger",
            "Blog names and UUIDs are pseudonymized; record keys embed the blog name, so originals "
            "go only to the deletion-lookup vault",
            "The API License Agreement caps storage at 3 days, so the spec deletes after 3 days "
            "and honors platform deletions",
            "A post seen both by tag and on the blog is written once; a missing blog is recorded "
            "as a target_not_found gap",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "Tumblr climate policy discourse demo",
                "research_question": (
                    "How do residents and local outlets frame a municipal heat action plan "
                    "during its public comment period?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0201"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {
                        "tags": ["climate policy"],
                        "blogs": ["civic-climate-desk", "closed-heat-blog-demo"],
                    },
                    "fields": [
                        "post_id",
                        "blog_name",
                        "blog_uuid",
                        "type",
                        "published_at",
                        "tags",
                        "note_count",
                        "title",
                        "body",
                        "matched_tag",
                    ],
                    "window": {"start": "2026-10-01", "end": "2026-11-30"},
                    "expected_volume": {"items_per_target": 60},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {
                "pseudonymize": ["blog_name", "blog_uuid"],
                "retain_raw_identifiers": False,
                "deletion_lookup_vault": True,
            },
            "retention": {"delete_after_days": 3, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
