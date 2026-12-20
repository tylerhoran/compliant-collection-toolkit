"""YouTube Data API v3 collector: channel uploads via playlistItems, video metadata, comments.

- Quota-aware: every call is charged to a persistent QuotaLedger using costs from the rules.
  On exhaustion the collector records a gap and stops; the next run resumes from checkpoints.
- search.list is never used (separate 100/day bucket); channels are enumerated through their
  uploads playlist.
- The API key is sent in the X-Goog-Api-Key header, so it never appears in URLs or logs.
- Never downloads video files.
- `urls`: explicit http(s) links in the video description, normalized and de-duplicated. Channel
  boilerplate (subscribe and social links repeated under every video) is kept here; analysis
  separates it from per-video links.
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import re
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any, ClassVar

import httpx

from cct.collectors.base import (
    CollectorEnv,
    CollectorUnavailable,
    parse_ts,
    unique_urls,
    urls_in_text,
    utcnow,
    window_bounds,
)
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket, account_fingerprint

API_BASE = "https://www.googleapis.com/youtube/v3"
API_KEY_ENV = "CCT_YOUTUBE_API_KEY"
_CHANNEL_ID = re.compile(r"^UC[\w-]{22}$")

# httpx logs request lines at INFO; keep them quiet so nothing request-related is echoed.
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.youtube")


class YouTubeAPIError(Exception):
    def __init__(self, status: int, reason: str, message: str) -> None:
        super().__init__(f"YouTube API {status} {reason}: {message}")
        self.status = status
        self.reason = reason


class _TargetDone(Exception):
    pass


def _int(v: Any) -> int | None:
    return int(v) if v is not None else None


class YouTubeCollector:
    platform: ClassVar[str] = "youtube"
    name: ClassVar[str] = "youtube"
    display_name: ClassVar[str] = "YouTube"
    api_name: ClassVar[str] = "YouTube Data API v3"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "youtube-data-api-v3"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "video": {
            "video_id": "string",
            "channel_id": "string",
            "channel_title": "string",
            "published_at": "timestamp",
            "title": "string",
            "description": "string",
            "tags": "string_list",
            "category_id": "string",
            "duration": "string",
            "default_language": "string",
            "view_count": "int",
            "like_count": "int",
            "comment_count": "int",
            "urls": "string_list",
        },
        "comment": {
            "comment_id": "string",
            "video_id": "string",
            "parent_id": "string",
            "published_at": "timestamp",
            "updated_at": "timestamp",
            "text": "string",
            "like_count": "int",
            "reply_count": "int",
            "author_channel_id": "string",
            "author_display_name": "string",
        },
    }

    def __init__(
        self,
        api_key: str,
        ledger: QuotaLedger,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        requests_per_second: float | None = None,
        page_sizes: dict[str, int] | None = None,
        max_retries: int = 3,
        retry_sleep: float = 1.0,
    ) -> None:
        if not api_key:
            raise CollectorUnavailable(f"{API_KEY_ENV} is not set")
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self._headers = {"X-Goog-Api-Key": api_key, "Accept": "application/json"}
        self.base_url = base_url.rstrip("/")
        self.ledger = ledger
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_sizes = page_sizes or {}
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep

    @classmethod
    def from_env(cls, ledger_factory: Any, **kw: Any) -> YouTubeCollector:
        key = os.environ.get(API_KEY_ENV, "")
        if not key:
            raise CollectorUnavailable(f"{API_KEY_ENV} is not set")
        return cls(key, ledger_factory(account_fingerprint(key)), **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> YouTubeCollector:
        return cls.from_env(
            env.ledger,
            requests_per_second=env.limits.requests_per_second,
            page_sizes=env.limits.page_sizes,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _get(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        """Call `<resource>.list`, charging the quota ledger first."""
        resource = method.split(".")[0]
        self.ledger.spend(method)
        if self.bucket:
            await self.bucket.acquire()
        for attempt in range(self.max_retries + 1):
            resp = await self._client.get(
                f"{self.base_url}/{resource}", params=params, headers=self._headers
            )
            if resp.status_code < 400:
                data: dict[str, Any] = resp.json()
                return data
            reason, message = _error_reason(resp)
            if resp.status_code == 403 and reason in {"quotaExceeded", "dailyLimitExceeded"}:
                raise QuotaExhausted("server-reported", 0, 0)
            transient = resp.status_code >= 500 or reason in {
                "rateLimitExceeded",
                "userRateLimitExceeded",
            }
            if transient and attempt < self.max_retries:
                await asyncio.sleep(self.retry_sleep * 2**attempt)
                continue
            raise YouTubeAPIError(resp.status_code, reason, message)
        raise AssertionError("unreachable")

    def _page(self, method: str, default: int) -> int:
        return self.page_sizes.get(method, default)

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        fields = source.fields_by_type(ctx.rules.default_record_type)
        want_videos = "video" in fields
        want_comments = "comment" in fields
        start, end = window_bounds(source.window.start, source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)

        pending_targets: list[str] = [f"channel:{c}" for c in source.targets.get("channels", [])]
        pending_targets += [f"video:{v}" for v in source.targets.get("videos", [])]
        try:
            while pending_targets:
                target = pending_targets[0]
                kind, ident = target.split(":", 1)
                try:
                    if kind == "channel":
                        video_ids = [
                            v async for v in self._channel_video_ids(ident, start, end, ctx)
                        ]
                    else:
                        video_ids = [ident]
                    async for item in self._videos(
                        video_ids, start, end, want_videos, want_comments, ckpt, ctx, target
                    ):
                        yield item
                except _TargetDone:
                    pass
                pending_targets.pop(0)
        except QuotaExhausted as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(pending_targets),
                    reason="quota_exhausted",
                    detail=f"{exc}; rerun after the quota resets to resume from checkpoints",
                )
            )

    async def _channel_video_ids(
        self, ident: str, start: datetime, end: datetime, ctx: RunContext
    ) -> AsyncIterator[str]:
        params: dict[str, Any] = {"part": "contentDetails"}
        if _CHANNEL_ID.match(ident):
            params["id"] = ident
        else:
            params["forHandle"] = ident if ident.startswith("@") else f"@{ident}"
        try:
            data = await self._get("channels.list", params)
        except YouTubeAPIError as exc:
            ctx.add_gap(
                Gap(platform=self.platform, target=ident, reason="api_error", detail=str(exc))
            )
            raise _TargetDone from exc
        items = data.get("items") or []
        if not items:
            ctx.add_gap(Gap(platform=self.platform, target=ident, reason="channel_not_found"))
            raise _TargetDone
        uploads = items[0]["contentDetails"]["relatedPlaylists"]["uploads"]

        token: str | None = None
        while True:
            p: dict[str, Any] = {
                "part": "contentDetails",
                "playlistId": uploads,
                "maxResults": self._page("playlistItems.list", 50),
            }
            if token:
                p["pageToken"] = token
            page = await self._get("playlistItems.list", p)
            page_items = page.get("items") or []
            all_older = bool(page_items)
            for it in page_items:
                cd = it.get("contentDetails", {})
                published = parse_ts(cd.get("videoPublishedAt"))
                if published is None:
                    continue  # private/deleted placeholder
                if published >= start:
                    all_older = False
                if start <= published <= end:
                    yield cd["videoId"]
            token = page.get("nextPageToken")
            # Uploads playlists are newest-first; stop once a whole page predates the window.
            if not token or all_older:
                break

    async def _videos(
        self,
        video_ids: list[str],
        start: datetime,
        end: datetime,
        want_videos: bool,
        want_comments: bool,
        ckpt: Checkpoints,
        ctx: RunContext,
        target: str,
    ) -> AsyncIterator[Record | CursorUpdate]:
        todo = [v for v in video_ids if not ckpt.get("video_done", v)]
        size = self._page("videos.list", 50)
        for i in range(0, len(todo), size):
            chunk = todo[i : i + size]
            data = await self._get(
                "videos.list",
                {
                    "part": "snippet,statistics,contentDetails",
                    "id": ",".join(chunk),
                    "maxResults": size,
                },
            )
            found = {item["id"]: item for item in data.get("items") or []}
            for vid in chunk:
                item = found.get(vid)
                if item is None:
                    ctx.add_gap(Gap(platform=self.platform, target=vid, reason="video_unavailable"))
                    yield ckpt.update("video_done", vid, True)
                    continue
                published = parse_ts(item["snippet"].get("publishedAt"))
                in_window = published is not None and start <= published <= end
                if target.startswith("video:") and not in_window:
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=vid,
                            reason="outside_window",
                            detail=f"published {item['snippet'].get('publishedAt')}",
                        )
                    )
                    yield ckpt.update("video_done", vid, True)
                    continue
                if want_videos:
                    yield self._video_record(item)
                if want_comments:
                    async for c in self._comments(vid, start, end, ckpt, ctx):
                        yield c
                yield ckpt.update("video_done", vid, True)

    async def _comments(
        self, video_id: str, start: datetime, end: datetime, ckpt: Checkpoints, ctx: RunContext
    ) -> AsyncIterator[Record | CursorUpdate]:
        token: str | None = ckpt.get("comments_page", video_id)
        while True:
            p: dict[str, Any] = {
                "part": "snippet",
                "videoId": video_id,
                "maxResults": self._page("commentThreads.list", 100),
                "order": "time",
                "textFormat": "plainText",
            }
            if token:
                p["pageToken"] = token
            try:
                page = await self._get("commentThreads.list", p)
            except YouTubeAPIError as exc:
                reason = "comments_disabled" if exc.reason == "commentsDisabled" else "api_error"
                ctx.add_gap(
                    Gap(platform=self.platform, target=video_id, reason=reason, detail=str(exc))
                )
                return
            items = page.get("items") or []
            all_older = bool(items)
            for thread in items:
                rec = self._comment_record(thread)
                published = parse_ts(rec["published_at"])
                if published is None:
                    continue
                if published >= start:
                    all_older = False
                if start <= published <= end:
                    yield rec
            token = page.get("nextPageToken")
            if not token or all_older:
                return
            yield ckpt.update("comments_page", video_id, token)

    # --------------------------------------------------------------- records
    @staticmethod
    def _video_record(item: dict[str, Any]) -> Record:
        sn = item.get("snippet", {})
        st = item.get("statistics", {})
        cd = item.get("contentDetails", {})
        return {
            TYPE_KEY: "video",
            KEY_KEY: f"youtube:video:{item['id']}",
            COLLECTED_AT_KEY: utcnow(),
            "video_id": item["id"],
            "channel_id": sn.get("channelId"),
            "channel_title": sn.get("channelTitle"),
            "published_at": sn.get("publishedAt"),
            "title": sn.get("title"),
            "description": sn.get("description"),
            "tags": sn.get("tags"),
            "category_id": sn.get("categoryId"),
            "duration": cd.get("duration"),
            "default_language": sn.get("defaultLanguage"),
            "view_count": _int(st.get("viewCount")),
            "like_count": _int(st.get("likeCount")),
            "comment_count": _int(st.get("commentCount")),
            "urls": unique_urls(urls_in_text(sn.get("description"))),
        }

    @staticmethod
    def _comment_record(thread: dict[str, Any]) -> Record:
        tsn = thread.get("snippet", {})
        top = tsn.get("topLevelComment", {})
        sn = top.get("snippet", {})
        author = sn.get("authorChannelId") or {}
        return {
            TYPE_KEY: "comment",
            KEY_KEY: f"youtube:comment:{top.get('id')}",
            COLLECTED_AT_KEY: utcnow(),
            "comment_id": top.get("id"),
            "video_id": sn.get("videoId") or tsn.get("videoId"),
            "parent_id": None,
            "published_at": sn.get("publishedAt"),
            "updated_at": sn.get("updatedAt"),
            "text": sn.get("textOriginal", sn.get("textDisplay")),
            "like_count": _int(sn.get("likeCount")),
            "reply_count": _int(tsn.get("totalReplyCount")),
            "author_channel_id": author.get("value"),
            "author_display_name": sn.get("authorDisplayName"),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Check which stored videos/comments still exist (for deletion handling)."""
        alive: set[str] = set()
        groups: dict[str, list[str]] = {"video": [], "comment": []}
        for k in keys:
            _, rtype, ident = k.split(":", 2)
            groups[rtype].append(ident)
        for rtype, method, resource in (
            ("video", "videos.list", "youtube:video:"),
            ("comment", "comments.list", "youtube:comment:"),
        ):
            ids = groups[rtype]
            for i in range(0, len(ids), 50):
                chunk = ids[i : i + 50]
                data = await self._get(method, {"part": "id", "id": ",".join(chunk)})
                alive.update(resource + it["id"] for it in data.get("items") or [])
        return alive


def _error_reason(resp: httpx.Response) -> tuple[str, str]:
    try:
        err = resp.json().get("error", {})
        errors = err.get("errors") or [{}]
        message = html.unescape(re.sub(r"<[^>]+>", "", str(err.get("message", ""))))
        return str(errors[0].get("reason", "unknown")), " ".join(message.split())[:300]
    except ValueError:
        return "unknown", resp.text[:300]
