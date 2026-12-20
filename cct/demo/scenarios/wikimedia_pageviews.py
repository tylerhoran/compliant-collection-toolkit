"""Wikimedia pageviews demo: daily views of the heat-wave article in three language editions.

Shows: a 13-month window split into yearly request segments per article, a descriptive
User-Agent on every request (required by the Wikimedia User-Agent policy), a 429 retried after
Retry-After, and a 404 for a missing article recorded as a `no_data` gap per segment.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any
from urllib.parse import unquote

import httpx

from cct.collectors.wikimedia_pageviews.collector import WikimediaPageviewsCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep

P = "wikimedia_pageviews"
# Generic demo User-Agent: the policy needs a descriptive UA with a contact; a placeholder
# URL stands in for it here because the demo never reaches Wikimedia.
DEMO_USER_AGENT = "cct-offline-demo/0.1 (https://example.invalid/cct-demo)"
ARTICLES = [
    "en.wikipedia:Heat_wave",
    "de.wikipedia:Hitzewelle",
    "fr.wikipedia:Canicule",
    # Fictional title: the API answers 404 and the collector records a gap.
    "en.wikipedia:Demo_City_heat_emergency_of_2025",
]
_PATH = re.compile(
    r"/per-article/(?P<project>[^/]+)/[^/]+/[^/]+/(?P<article>.+)/daily/(?P<start>\d{8})\d\d/"
    r"(?P<end>\d{8})\d\d$"
)
_FILES = {
    ("en.wikipedia", "Heat_wave"),
    ("de.wikipedia", "Hitzewelle"),
    ("fr.wikipedia", "Canicule"),
}


def routes(r: Replay) -> None:
    throttled: set[str] = set()

    def per_article(req: httpx.Request) -> httpx.Response:
        m = _PATH.search(req.url.path)
        assert m is not None
        project, article = m["project"], unquote(m["article"])
        if (project, article) not in _FILES:
            return httpx.Response(404, json=data(P, "error_not_found.json"))
        # The first request for the German article is rate limited once.
        if project == "de.wikipedia" and project not in throttled:
            throttled.add(project)
            return httpx.Response(429, headers={"Retry-After": "1"}, json={"title": "Too Many"})
        lo, hi = m["start"], m["end"]
        # AQS returns the requested range only; slice the bundled series accordingly.
        items = [
            i
            for i in data(P, f"{project}_{article}.json")["items"]
            if lo <= i["timestamp"][:8] <= hi
        ]
        return httpx.Response(200, json={"items": items})

    r.route("GET", r"/metrics/pageviews/per-article/", per_article)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    return WikimediaPageviewsCollector(
        DEMO_USER_AGENT,
        client=replay.client(),
        requests_per_second=None,
        sleep=no_sleep,
        # Pin "today" so the window is always complete, whenever the demo runs.
        today=lambda: date(2026, 12, 19),
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Heat-wave article attention across languages",
        summary=(
            "Daily human pageviews of the heat-wave article on English, German and French "
            "Wikipedia, June 2025 - June 2026."
        ),
        highlights=[
            "Aggregate CC0 counts with no data about readers, so nothing needs pseudonymizing",
            "The 13-month window is fetched in yearly segments, checkpointed per article",
            "Every request carries a descriptive User-Agent, as the Wikimedia policy requires",
            "A 429 is retried after Retry-After; a missing article becomes a no_data gap",
            "Requests are strictly serial, paced at 200/min from "
            "rules/platforms/wikimedia_pageviews.yaml",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "Heat-wave information seeking demo",
                "research_question": (
                    "Does public attention to heat waves on Wikipedia rise with national heat "
                    "events, and does it differ across language editions?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0202"},
                "intended_uses": ["descriptive_analysis", "time_series_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {"articles": ARTICLES},
                    "fields": {
                        "pageviews": [
                            "project",
                            "article",
                            "date",
                            "granularity",
                            "access",
                            "agent",
                            "views",
                        ]
                    },
                    "window": {"start": "2025-06-01", "end": "2026-06-30"},
                }
            ],
            "population": {"includes_minors": False, "regions": ["US", "DE", "FR"]},
            "privacy": {"pseudonymize": [], "retain_raw_identifiers": False},
            "retention": {"delete_after_days": 1825, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
