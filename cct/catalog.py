"""The catalog: the only components the assembler may select.

Adding a component means adding it here, with tests. The assembler and runtime refuse any
name that is not registered (fail closed).
"""

from __future__ import annotations

from typing import Any

from cct import CATALOG_VERSION
from cct.collectors.bluesky.collector import BlueskyCollector
from cct.collectors.mediacloud.collector import MediaCloudCollector
from cct.collectors.reddit.collector import RedditCollector
from cct.collectors.telegram.collector import TelegramCollector
from cct.collectors.tiktok_research.collector import TikTokResearchCollector
from cct.collectors.tumblr.collector import TumblrCollector
from cct.collectors.vk.collector import VKCollector
from cct.collectors.wikimedia_pageviews.collector import WikimediaPageviewsCollector
from cct.collectors.x.collector import XCollector
from cct.collectors.youtube.collector import YouTubeCollector
from cct.collectors.zeeschuimer.collector import (
    DouyinImportCollector,
    GabImportCollector,
    ImgurImportCollector,
    InstagramImportCollector,
    LinkedInImportCollector,
    NineGagImportCollector,
    PinterestImportCollector,
    ThreadsImportCollector,
    TikTokCommentsImportCollector,
    TikTokImportCollector,
    TruthImportCollector,
    WeiboImportCollector,
    XiaohongshuCommentsImportCollector,
    XiaohongshuImportCollector,
    XImportCollector,
)
from cct.sinks.factory import SINKS

# platform name -> collector class (implements cct.collectors.base.Collector)
COLLECTORS: dict[str, Any] = {
    "youtube": YouTubeCollector,
    "telegram": TelegramCollector,
    "bluesky": BlueskyCollector,
    "reddit": RedditCollector,
    "tumblr": TumblrCollector,
    "x": XCollector,
    "tiktok_research": TikTokResearchCollector,
    "vk": VKCollector,
    "mediacloud": MediaCloudCollector,
    "wikimedia_pageviews": WikimediaPageviewsCollector,
    # Zeeschuimer browser-capture imports (no network; all rules files are needs_review).
    "instagram_import": InstagramImportCollector,
    "tiktok_import": TikTokImportCollector,
    "tiktok_comments_import": TikTokCommentsImportCollector,
    "threads_import": ThreadsImportCollector,
    "linkedin_import": LinkedInImportCollector,
    "x_import": XImportCollector,
    "truth_import": TruthImportCollector,
    "gab_import": GabImportCollector,
    "douyin_import": DouyinImportCollector,
    "weibo_import": WeiboImportCollector,
    "xiaohongshu_import": XiaohongshuImportCollector,
    "xiaohongshu_comments_import": XiaohongshuCommentsImportCollector,
    "pinterest_import": PinterestImportCollector,
    "ninegag_import": NineGagImportCollector,
    "imgur_import": ImgurImportCollector,
}

# Fixed stage order. Privacy stages run in memory before the sink; nothing earlier persists data.
STAGE_ORDER: tuple[str, ...] = (
    "validate",
    "project_fields",
    "pseudonymize",
    "dedupe",  # after pseudonymize, so dedupe state never holds a key embedding an identifier
    "provenance",
    "sink",
)

__all__ = ["CATALOG_VERSION", "COLLECTORS", "SINKS", "STAGE_ORDER"]
