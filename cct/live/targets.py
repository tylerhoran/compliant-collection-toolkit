"""Credentials and small, public, institutional targets for live verification runs.

Targets are official or organizational accounts and broad topical queries, never private
individuals. They exist only to prove that a collector still works against the live API.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class LiveTarget:
    targets: dict[str, list[str]]
    # Env vars that must all be set. `any_of` groups: at least one var in each group.
    required_env: tuple[str, ...] = ()
    note: str = ""
    optional_env: tuple[str, ...] = field(default=())
    days: int = 3  # window length, ending yesterday


API_TARGETS: dict[str, LiveTarget] = {
    "youtube": LiveTarget(
        {"channels": ["@NASA"]},
        ("CCT_YOUTUBE_API_KEY",),
        "Free key from Google Cloud console (YouTube Data API v3).",
        days=21,  # enough uploads that comments are exercised, not just video metadata
    ),
    "telegram": LiveTarget(
        {"channels": ["@bbcrussian"]},  # active news org; the official @telegram channel is quiet
        ("CCT_TELEGRAM_API_ID", "CCT_TELEGRAM_API_HASH", "CCT_TELEGRAM_SESSIONS"),
        "api_id/api_hash from my.telegram.org, then `cct telegram-login <name>` once.",
        days=14,
    ),
    "bluesky": LiveTarget(
        {"actors": ["bsky.app"], "queries": ["climate"]},
        (),
        "Author feeds work without an account (public AppView). Search needs "
        "CCT_BLUESKY_HANDLE + CCT_BLUESKY_APP_PASSWORD.",
        optional_env=("CCT_BLUESKY_HANDLE", "CCT_BLUESKY_APP_PASSWORD"),
        days=14,
    ),
    "reddit": LiveTarget(
        {"subreddits": ["AskHistorians"]},
        ("CCT_REDDIT_CLIENT_ID", "CCT_REDDIT_CLIENT_SECRET", "CCT_REDDIT_USER_AGENT"),
        "Script app at reddit.com/prefs/apps; Data API terms apply.",
        days=1,
    ),
    "tumblr": LiveTarget(
        {"blogs": ["staff"], "tags": ["climate"]},
        ("CCT_TUMBLR_API_KEY",),
        "OAuth consumer key from tumblr.com/oauth/apps.",
        days=7,
    ),
    "x": LiveTarget(
        {"accounts": ["@NASA"]},
        ("CCT_X_BEARER_TOKEN",),
        "Bearer token from a paid X API tier; the free tier cannot read posts.",
        days=3,
    ),
    "tiktok_research": LiveTarget(
        {"queries": ["#climate"]},
        ("CCT_TIKTOK_CLIENT_KEY", "CCT_TIKTOK_CLIENT_SECRET"),
        "Requires an approved TikTok Research API application (academic).",
        days=2,
    ),
    "vk": LiveTarget(
        {"groups": ["vk"]},
        ("CCT_VK_ACCESS_TOKEN",),
        "Service token from a VK ID app (id.vk.com).",
        days=7,
    ),
    "mediacloud": LiveTarget(
        {"queries": ['"heat wave"'], "collections": ["34412234"]},  # United States - National
        ("CCT_MEDIACLOUD_API_KEY",),
        "Free account at search.mediacloud.org; key on the profile page.",
        days=3,
    ),
    "wikimedia_pageviews": LiveTarget(
        {"articles": ["en.wikipedia:Climate_change"]},
        ("CCT_WIKIMEDIA_USER_AGENT",),
        "No account. Wikimedia policy requires a User-Agent with your contact, e.g. "
        "'cct/0.1 (https://your-lab.example; you@your-lab.example)'.",
        days=7,
    ),
}


def import_env_var(platform: str) -> str:
    """Zeeschuimer imports are verified against a real export file the operator provides."""
    return f"CCT_LIVE_{platform.upper()}_FILE"
