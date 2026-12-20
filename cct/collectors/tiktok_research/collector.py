"""TikTok Research API collector: video search and comments for approved researchers.

- Official Research API only (open.tiktokapis.com/v2/research/*), authenticated with a client
  access token from POST /v2/oauth/token/ (client_credentials). Credentials travel in the
  form body / Authorization header, never in URLs. No scraping endpoints, no media downloads.
- `queries` targets are simple strings turned into the documented query object:
  "#tag" -> hashtag_name, "@user" -> username, "field:value" for keyword / hashtag_name /
  username / region_code / music_id / effect_id, anything else -> keyword.
- A video query may span at most 30 days, so the window is split into <=30-day chunks.
  Pagination uses cursor + search_id, checkpointed per (query, chunk); comments are
  checkpointed per video.
- Every call is charged to a persistent QuotaLedger (daily request quota from the rules).
  On exhaustion or repeated HTTP 429 the collector records a gap and stops.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any, ClassVar

import httpx

from cct.collectors.base import (
    CollectorEnv,
    CollectorUnavailable,
    iso,
    parse_ts,
    utcnow,
    window_bounds,
)
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket, account_fingerprint

API_BASE = "https://open.tiktokapis.com/v2"
CLIENT_KEY_ENV = "CCT_TIKTOK_CLIENT_KEY"
CLIENT_SECRET_ENV = "CCT_TIKTOK_CLIENT_SECRET"
# API fact (research-api-specs-query-videos): "The end_date must be no more than 30 days after
# the start_date." Chunks span 30 calendar days inclusive (end = start + 29) to stay inside it.
MAX_SPAN_DAYS = 30
TOKEN_REFRESH_MARGIN = 120.0

VIDEO_FIELDS = (
    "id,username,create_time,region_code,video_description,hashtag_names,voice_to_text,"
    "view_count,like_count,comment_count,share_count,music_id,video_duration"
)
COMMENT_FIELDS = "id,video_id,parent_comment_id,text,like_count,reply_count,create_time"

_QUERY_FIELDS = {
    "keyword": "keyword",
    "hashtag": "hashtag_name",
    "hashtag_name": "hashtag_name",
    "username": "username",
    "user": "username",
    "region": "region_code",
    "region_code": "region_code",
    "music_id": "music_id",
    "effect_id": "effect_id",
}

logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.tiktok_research")


class TikTokAPIError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(f"TikTok Research API {status} {code}: {message}")
        self.status = status
        self.code = code


class TikTokRateLimited(Exception):
    """HTTP 429 rate_limit_exceeded persisted through bounded retries (often the daily cap)."""


class TikTokAuthError(Exception):
    """The client access token could not be obtained."""


def build_query(target: str) -> dict[str, Any]:
    """Turn a simple target string into the documented Research API query object."""
    t = target.strip()
    field, value = "keyword", t
    if t.startswith("#"):
        field, value = "hashtag_name", t[1:]
    elif t.startswith("@"):
        field, value = "username", t[1:]
    elif ":" in t:
        prefix, rest = t.split(":", 1)
        if prefix.strip().lower() in _QUERY_FIELDS and rest.strip():
            field, value = _QUERY_FIELDS[prefix.strip().lower()], rest.strip()
    if field == "hashtag_name":
        value = value.lstrip("#")
    elif field == "username":
        value = value.lstrip("@")
    elif field == "region_code":
        value = value.upper()
    if not value:
        raise ValueError(f"empty TikTok query target {target!r}")
    return {"and": [{"operation": "EQ", "field_name": field, "field_values": [value]}]}


def date_chunks(start: date, end: date, span_days: int = MAX_SPAN_DAYS) -> list[tuple[date, date]]:
    """Split [start, end] into consecutive inclusive chunks of at most span_days days."""
    out: list[tuple[date, date]] = []
    cur = start
    while cur <= end:
        stop = min(cur + timedelta(days=span_days - 1), end)
        out.append((cur, stop))
        cur = stop + timedelta(days=1)
    return out


def _ts(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, int | float) or (isinstance(v, str) and v.isdigit()):
        return iso(datetime.fromtimestamp(int(v), UTC))
    return iso(parse_ts(str(v)))


def _int(v: Any) -> int | None:
    return int(v) if v is not None else None


def _str(v: Any) -> str | None:
    return str(v) if v is not None else None


class TikTokResearchCollector:
    platform: ClassVar[str] = "tiktok_research"
    name: ClassVar[str] = "tiktok_research"
    display_name: ClassVar[str] = "TikTok"
    api_name: ClassVar[str] = "TikTok Research API v2"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "tiktok-research-api-v2"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "video": {
            "video_id": "string",
            "username": "string",
            "create_time": "timestamp",
            "region_code": "string",
            "video_description": "string",
            "hashtag_names": "string_list",
            "voice_to_text": "string",
            "view_count": "int",
            "like_count": "int",
            "comment_count": "int",
            "share_count": "int",
            "music_id": "string",
            "video_duration": "int",
        },
        "comment": {
            "comment_id": "string",
            "video_id": "string",
            "parent_comment_id": "string",
            "create_time": "timestamp",
            "text": "string",
            "like_count": "int",
            "reply_count": "int",
        },
    }

    def __init__(
        self,
        client_key: str,
        client_secret: str,
        ledger: QuotaLedger,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        requests_per_second: float | None = None,
        page_sizes: dict[str, int] | None = None,
        max_retries: int = 3,
        retry_sleep: float = 2.0,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        clock: Callable[[], float] | None = None,
        today: Callable[[], date] | None = None,
    ) -> None:
        if not client_key or not client_secret:
            raise CollectorUnavailable(f"{CLIENT_KEY_ENV} and {CLIENT_SECRET_ENV} must be set")
        self._client = client or httpx.AsyncClient(timeout=60.0)
        self._owns_client = client is None
        self._client_key = client_key
        self._client_secret = client_secret
        self.base_url = base_url.rstrip("/")
        self.ledger = ledger
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_sizes = page_sizes or {}
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep
        self._sleep = sleep
        self._clock = clock or (lambda: datetime.now(UTC).timestamp())
        self._today = today or (lambda: datetime.now(UTC).date())
        self._token: str | None = None
        self._token_expires = 0.0

    @classmethod
    def from_env(cls, ledger_factory: Any, **kw: Any) -> TikTokResearchCollector:
        key = os.environ.get(CLIENT_KEY_ENV, "")
        secret = os.environ.get(CLIENT_SECRET_ENV, "")
        if not key or not secret:
            raise CollectorUnavailable(f"{CLIENT_KEY_ENV} and {CLIENT_SECRET_ENV} must be set")
        return cls(key, secret, ledger_factory(account_fingerprint(key)), **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> TikTokResearchCollector:
        return cls.from_env(
            env.ledger,
            requests_per_second=env.limits.requests_per_second,
            page_sizes=env.limits.page_sizes,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _access_token(self) -> str:
        if self._token and self._clock() < self._token_expires - TOKEN_REFRESH_MARGIN:
            return self._token
        resp = await self._client.post(
            f"{self.base_url}/oauth/token/",
            data={
                "client_key": self._client_key,
                "client_secret": self._client_secret,
                "grant_type": "client_credentials",
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        try:
            body = resp.json()
        except ValueError:
            body = {}
        token = body.get("access_token") if isinstance(body, dict) else None
        if resp.status_code >= 400 or not token:
            err = body.get("error", "unknown") if isinstance(body, dict) else "unknown"
            raise TikTokAuthError(f"token request failed: HTTP {resp.status_code} {err}")
        self._token = str(token)
        self._token_expires = self._clock() + float(body.get("expires_in") or 7200)
        return self._token

    async def _post(
        self, method: str, path: str, fields: str, body: dict[str, Any]
    ) -> dict[str, Any]:
        """POST a research endpoint, charging the quota ledger first."""
        self.ledger.spend(method)
        refreshed = False
        attempt = 0
        while True:
            if self.bucket:
                await self.bucket.acquire()
            token = await self._access_token()
            resp = await self._client.post(
                f"{self.base_url}{path}",
                params={"fields": fields},
                json=body,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
            code, message = _error(resp)
            if resp.status_code < 400 and code in ("ok", ""):
                data: dict[str, Any] = resp.json()
                return data
            if resp.status_code == 401 and not refreshed:
                refreshed = True
                self._token = None
                continue
            if resp.status_code == 429 or code == "rate_limit_exceeded":
                if attempt < self.max_retries:
                    await self._sleep(self.retry_sleep * 2**attempt)
                    attempt += 1
                    continue
                raise TikTokRateLimited(f"rate_limit_exceeded after {attempt + 1} attempts")
            if resp.status_code >= 500 and attempt < self.max_retries:
                await self._sleep(self.retry_sleep * 2**attempt)
                attempt += 1
                continue
            raise TikTokAPIError(resp.status_code, code, message)

    def _page(self, method: str, default: int) -> int:
        return self.page_sizes.get(method, default)

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        fields = source.fields_by_type(ctx.rules.default_record_type)
        want_videos = "video" in fields
        want_comments = "comment" in fields
        start, end = window_bounds(source.window.start, source.window.end)
        last_day = min(source.window.end, self._today())
        chunks = date_chunks(source.window.start, last_day)
        ckpt = Checkpoints(ctx.state, self.platform)

        pending = list(source.targets.get("queries", []))
        try:
            while pending:
                query = pending[0]
                try:
                    qobj = build_query(query)
                except ValueError as exc:
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=query,
                            reason="invalid_query",
                            detail=str(exc),
                        )
                    )
                    pending.pop(0)
                    continue
                for c_start, c_end in chunks:
                    async for item in self._query_chunk(
                        query,
                        qobj,
                        c_start,
                        c_end,
                        start,
                        end,
                        want_videos,
                        want_comments,
                        ckpt,
                        ctx,
                    ):
                        yield item
                pending.pop(0)
        except (QuotaExhausted, TikTokRateLimited, TikTokAuthError) as exc:
            reason = {
                QuotaExhausted: "quota_exhausted",
                TikTokRateLimited: "rate_limited",
                TikTokAuthError: "auth_failed",
            }[type(exc)]
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(f"query:{q}" for q in pending),
                    reason=reason,
                    detail=f"{exc}; rerun after the quota resets to resume from checkpoints",
                )
            )

    async def _query_chunk(
        self,
        query: str,
        qobj: dict[str, Any],
        c_start: date,
        c_end: date,
        start: datetime,
        end: datetime,
        want_videos: bool,
        want_comments: bool,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        key = f"{query}|{c_start:%Y%m%d}|{c_end:%Y%m%d}"
        if ckpt.get("chunk_done", key):
            return
        state: dict[str, Any] = dict(ckpt.get("video_page", key) or {})
        size = self._page("research.video.query", 100)
        while True:
            body: dict[str, Any] = {
                "query": qobj,
                "start_date": f"{c_start:%Y%m%d}",
                "end_date": f"{c_end:%Y%m%d}",
                "max_count": size,
            }
            if state.get("search_id"):
                body["cursor"] = state.get("cursor", 0)
                body["search_id"] = state["search_id"]
            try:
                page = await self._post(
                    "research.video.query", "/research/video/query/", VIDEO_FIELDS, body
                )
            except TikTokAPIError as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=f"query:{query}",
                        reason="api_error",
                        detail=str(exc),
                        start=iso(datetime.combine(c_start, datetime.min.time(), UTC)),
                        end=iso(datetime.combine(c_end, datetime.max.time(), UTC)),
                    )
                )
                return
            data = page.get("data") or {}
            for video in data.get("videos") or []:
                rec = self._video_record(video)
                created = parse_ts(rec["create_time"])
                if created is None or not start <= created <= end:
                    continue
                if want_videos:
                    yield rec
                if want_comments and rec["video_id"]:
                    async for c in self._comments(rec["video_id"], start, end, ckpt, ctx):
                        yield c
            if not data.get("has_more"):
                yield ckpt.update("chunk_done", key, True)
                return
            state = {"cursor": data.get("cursor"), "search_id": data.get("search_id")}
            yield ckpt.update("video_page", key, state)

    async def _comments(
        self, video_id: str, start: datetime, end: datetime, ckpt: Checkpoints, ctx: RunContext
    ) -> AsyncIterator[Record | CursorUpdate]:
        if ckpt.get("comments_done", video_id):
            return
        cursor = ckpt.get("comments_cursor", video_id, 0)
        size = self._page("research.video.comment.list", 100)
        while True:
            body: dict[str, Any] = {
                "video_id": int(video_id) if video_id.isdigit() else video_id,
                "max_count": size,
                "cursor": cursor,
            }
            try:
                page = await self._post(
                    "research.video.comment.list",
                    "/research/video/comment/list/",
                    COMMENT_FIELDS,
                    body,
                )
            except TikTokAPIError as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=f"video:{video_id}",
                        reason="api_error",
                        detail=str(exc),
                    )
                )
                return
            data = page.get("data") or {}
            for comment in data.get("comments") or []:
                rec = self._comment_record(comment, video_id)
                created = parse_ts(rec["create_time"])
                if created is not None and start <= created <= end:
                    yield rec
            if not data.get("has_more"):
                yield ckpt.update("comments_done", video_id, True)
                return
            cursor = data.get("cursor")
            yield ckpt.update("comments_cursor", video_id, cursor)

    # --------------------------------------------------------------- records
    @staticmethod
    def _video_record(v: dict[str, Any]) -> Record:
        vid = _str(v.get("id"))
        return {
            TYPE_KEY: "video",
            KEY_KEY: f"tiktok_research:video:{vid}",
            COLLECTED_AT_KEY: utcnow(),
            "video_id": vid,
            "username": v.get("username"),
            "create_time": _ts(v.get("create_time")),
            "region_code": v.get("region_code"),
            "video_description": v.get("video_description"),
            "hashtag_names": v.get("hashtag_names"),
            "voice_to_text": v.get("voice_to_text"),
            "view_count": _int(v.get("view_count")),
            "like_count": _int(v.get("like_count")),
            "comment_count": _int(v.get("comment_count")),
            "share_count": _int(v.get("share_count")),
            "music_id": _str(v.get("music_id")),
            "video_duration": _int(v.get("video_duration")),
        }

    @staticmethod
    def _comment_record(c: dict[str, Any], video_id: str) -> Record:
        cid = _str(c.get("id"))
        return {
            TYPE_KEY: "comment",
            KEY_KEY: f"tiktok_research:comment:{cid}",
            COLLECTED_AT_KEY: utcnow(),
            "comment_id": cid,
            "video_id": _str(c.get("video_id")) or video_id,
            "parent_comment_id": _str(c.get("parent_comment_id")),
            "create_time": _ts(c.get("create_time")),
            "text": c.get("text"),
            "like_count": _int(c.get("like_count")),
            "reply_count": _int(c.get("reply_count")),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Cannot check deletions: returns set(keys) unchanged.

        The Research API has no practical lookup-by-id: a video query needs a start/end date
        window of at most 30 days and the stored key carries no date, and comments cannot be
        fetched by id. Deletion handling therefore relies on the Research Terms' refresh
        obligation (rules retention.must_refresh_or_delete_days): re-run the collection at
        least that often and delete records that are no longer returned.
        """
        return set(keys)


def _error(resp: httpx.Response) -> tuple[str, str]:
    try:
        body = resp.json()
    except ValueError:
        return ("http_error" if resp.status_code >= 400 else ""), resp.text[:300]
    err = body.get("error") if isinstance(body, dict) else None
    if not isinstance(err, dict):
        return ("http_error" if resp.status_code >= 400 else ""), ""
    return str(err.get("code") or ""), str(err.get("message") or "")[:300]
