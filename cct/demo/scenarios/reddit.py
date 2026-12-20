"""Reddit demo: a fictional city subreddit's local-election discussion in Q1 2026.

Reddit's rules file is `needs_review` (Reddit states that research through the Data API outside
Reddit for Researchers violates its policies), so the real compliance verdict blocks this
project; the runner treats the platform as active only for this offline replay.

Shows: application-only OAuth, the /r/{sub}/new listing paged with `after` until a page
predates the window, comment trees from /comments/{id}, a `comments_truncated` gap for a
"more" stub that is not expanded, and a `deleted_or_removed` gap for a deleted post.
"""

from __future__ import annotations

import re
from typing import Any

import httpx

from cct.collectors.reddit.collector import RedditCollector
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data, no_sleep

P = "reddit"
SUBREDDIT = "examplecity_demo"
LISTING_PAGES = {None: 1, "t3_dmo005": 2, "t3_dmo010": 3}
_COMMENTS = re.compile(r"/comments/(\w+)$")


def routes(r: Replay) -> None:
    def listing(req: httpx.Request) -> httpx.Response:
        page = LISTING_PAGES[req.url.params.get("after")]
        return httpx.Response(200, json=data(P, f"subreddit_new_page{page}.json"))

    def comments(req: httpx.Request) -> httpx.Response:
        match = _COMMENTS.search(req.url.path)
        assert match is not None
        return httpx.Response(200, json=data(P, f"comments_{match.group(1)}.json"))

    r.route("POST", r"/api/v1/access_token$", data(P, "token.json"))
    r.route("GET", rf"/r/{SUBREDDIT}/new$", listing)
    r.route("GET", r"/comments/\w+$", comments)


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    return RedditCollector(
        "demo-client-id",
        "demo-client-secret",
        "demo:cct-demo:0.1.0 (by /u/demo_researcher)",
        client=replay.client(),
        retry_sleep=0,
        sleep=no_sleep,
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Local-election discussion in a city subreddit",
        summary=f"Q1 2026 posts and comments from the fictional r/{SUBREDDIT} during a mayoral "
        "race and a property-tax levy vote.",
        highlights=[
            "Reddit rules are needs_review: Reddit says research via the Data API outside "
            "Reddit for Researchers violates its policies, so real builds are blocked",
            "Uses the official OAuth API with a descriptive User-Agent; never scrapes HTML",
            "The /new listing pages with `after` and stops at the first page older than the "
            "window; a deleted post is skipped and recorded as deleted_or_removed",
            "A 'more' stub (23 hidden replies) is recorded as comments_truncated instead of "
            "calling /api/morechildren",
            "Usernames and account ids are pseudonymized, and data is deleted after 2 days to "
            "follow Reddit's 48-hour deletion recommendation",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "Reddit local-election discussion demo",
                "research_question": (
                    "Which local issues dominate community discussion during a municipal "
                    "election, and how does discussion track campaign events?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0004"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {"subreddits": [SUBREDDIT]},
                    "fields": {
                        "post": [
                            "post_id",
                            "subreddit",
                            "author",
                            "author_fullname",
                            "created_at",
                            "edited_at",
                            "title",
                            "selftext",
                            "domain",
                            "is_self",
                            "score",
                            "upvote_ratio",
                            "num_comments",
                            "link_flair_text",
                        ],
                        "comment": [
                            "comment_id",
                            "post_id",
                            "parent_id",
                            "author",
                            "author_fullname",
                            "created_at",
                            "body",
                            "score",
                            "depth",
                            "is_submitter",
                        ],
                    },
                    "window": {"start": "2026-01-01", "end": "2026-03-31"},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {
                "pseudonymize": ["author", "author_fullname"],
                "retain_raw_identifiers": False,
            },
            "retention": {"delete_after_days": 2, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
        replay_routes=routes,
    )
]
