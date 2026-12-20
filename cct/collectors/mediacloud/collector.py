"""Media Cloud (v4 search API, search.mediacloud.org) collector: news story metadata.

- Uses the current search API (`/api/search/story-list`), not the retired v2 api.mediacloud.org.
  This mirrors what the official `mediacloud` Python client (SearchApi.story_list) does, over
  httpx so no new dependency is needed.
- The API key is sent as `Authorization: Token <key>` (header only, never in URLs).
- Each query in `targets.queries` is searched within the window, restricted to all ids given
  in `targets.collections` (cs) and `targets.sources` (ss). Media Cloud strongly recommends a
  collection or source restriction.
- Only story metadata is collected (id, title, url, dates, outlet, language). Full text is
  never requested: `expanded` is staff-only and Media Cloud cannot license third-party text.
- Paging uses the server's pagination_token, checkpointed per query so runs resume.
- Requests are paced from limits.requests_per_second; 429 honors Retry-After with bounded
  retries; the account quota (enforced server-side, reported as an error) stops the run with a
  gap.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
from collections.abc import AsyncIterator, Callable
from datetime import date
from typing import Any, ClassVar

import httpx

from cct.collectors.base import CollectorEnv, CollectorUnavailable, iso, parse_ts, utcnow
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket, account_fingerprint

API_BASE = "https://search.mediacloud.org/api"
API_KEY_ENV = "CCT_MEDIACLOUD_API_KEY"
PROVIDER = "onlinenews-mediacloud"
# Used when a 429 carries no Retry-After: one interval of the documented 2 requests/minute.
DEFAULT_RETRY_AFTER = 30.0

logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.mediacloud")


class MediaCloudAPIError(Exception):
    def __init__(self, status: int, note: str) -> None:
        super().__init__(f"Media Cloud API {status}: {note}")
        self.status = status
        self.note = note


class MediaCloudQuotaExceeded(Exception):
    pass


class MediaCloudAuthError(Exception):
    pass


class RateLimited(Exception):
    pass


def _retry_after(resp: httpx.Response) -> float:
    raw = resp.headers.get("Retry-After")
    try:
        return max(float(raw), 0.0) if raw is not None else DEFAULT_RETRY_AFTER
    except ValueError:
        return DEFAULT_RETRY_AFTER


def _note(resp: httpx.Response) -> str:
    try:
        body = resp.json()
        return str(body.get("note") or body.get("detail") or body.get("status") or "")[:300]
    except ValueError:
        return resp.text[:300]


def _publish_day(value: Any) -> str | None:
    if not value:
        return None
    s = str(value)[:10]
    try:
        return date.fromisoformat(s).isoformat()
    except ValueError:
        return None


class MediaCloudCollector:
    platform: ClassVar[str] = "mediacloud"
    name: ClassVar[str] = "mediacloud"
    display_name: ClassVar[str] = "Media Cloud"
    api_name: ClassVar[str] = "Media Cloud Search API (v4, search.mediacloud.org)"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "mediacloud-search-api-v4"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "story": {
            "story_id": "string",
            "title": "string",
            "url": "string",
            "publish_date": "date",
            "indexed_date": "timestamp",
            "media_name": "string",
            "media_url": "string",
            "language": "string",
        }
    }

    def __init__(
        self,
        api_key: str,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        requests_per_second: float | None = None,
        page_size: int | None = None,
        max_retries: int = 3,
        sleep: Callable[[float], Any] = asyncio.sleep,
        ledger: QuotaLedger | None = None,
    ) -> None:
        if not api_key:
            raise CollectorUnavailable(f"{API_KEY_ENV} is not set")
        self._client = client or httpx.AsyncClient(timeout=60.0)
        self._owns_client = client is None
        self._headers = {"Authorization": f"Token {api_key}", "Accept": "application/json"}
        self.base_url = base_url.rstrip("/")
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_size = page_size
        self.max_retries = max_retries
        self._sleep = sleep
        self.ledger = ledger

    @classmethod
    def from_env(cls, **kw: Any) -> MediaCloudCollector:
        key = os.environ.get(API_KEY_ENV, "")
        if not key:
            raise CollectorUnavailable(f"{API_KEY_ENV} is not set")
        return cls(key, **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> MediaCloudCollector:
        secret = os.environ.get(API_KEY_ENV, "")
        ledger = (
            env.ledger(account_fingerprint(secret)) if secret and env.limits.period_quotas else None
        )
        return cls.from_env(
            ledger=ledger,
            requests_per_second=env.limits.requests_per_second,
            page_size=env.limits.page_sizes.get("search/story-list"),
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _pause(self, seconds: float) -> None:
        res = self._sleep(seconds)
        if asyncio.iscoroutine(res):
            await res

    async def _get(self, endpoint: str, params: dict[str, Any]) -> dict[str, Any] | None:
        """GET /api/<endpoint>; returns None on 404."""
        for attempt in range(self.max_retries + 1):
            if self.ledger is not None:
                try:
                    self.ledger.spend(endpoint)
                except QuotaExhausted as exc:
                    raise MediaCloudQuotaExceeded(f"local quota ledger: {exc}") from exc
            if self.bucket:
                await self.bucket.acquire()
            resp = await self._client.get(
                f"{self.base_url}/{endpoint}", params=params, headers=self._headers
            )
            if resp.status_code < 400:
                data: dict[str, Any] = resp.json()
                return data
            if resp.status_code == 404:
                return None
            note = _note(resp)
            if resp.status_code in (401, 403):
                raise MediaCloudAuthError(f"HTTP {resp.status_code}: {note}")
            if "quota" in note.lower():
                # Over-quota is reported as an error response (HTTP 400 on current servers).
                raise MediaCloudQuotaExceeded(note)
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt < self.max_retries:
                    wait = _retry_after(resp) if resp.status_code == 429 else 2.0**attempt
                    await self._pause(wait)
                    continue
                if resp.status_code == 429:
                    raise RateLimited(f"HTTP 429 after {self.max_retries} retries")
            raise MediaCloudAPIError(resp.status_code, note)
        raise AssertionError("unreachable")

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        ckpt = Checkpoints(ctx.state, self.platform)
        queries = [q for q in source.targets.get("queries", []) if q.strip()]
        collections = [str(c).strip() for c in source.targets.get("collections", [])]
        sources = [str(s).strip() for s in source.targets.get("sources", [])]
        bad = [i for i in collections + sources if not i.isdigit()]
        if bad:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(bad),
                    reason="invalid_target",
                    detail="collection and source ids must be numeric",
                )
            )
            collections = [c for c in collections if c.isdigit()]
            sources = [s for s in sources if s.isdigit()]
        if not queries:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(collections + sources) or "(none)",
                    reason="no_query",
                    detail="Media Cloud story-list needs at least one entry in targets.queries",
                )
            )
            return
        if not collections and not sources:
            # The API rejects story-list without a collection (cs) or source (ss) filter
            # (HTTP 422, observed live 2026-12-20), so fail fast without spending quota.
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=" | ".join(queries),
                    reason="no_collection_or_source",
                    detail="Media Cloud needs targets.collections or targets.sources "
                    "(numeric ids from search.mediacloud.org, e.g. 34412234 = "
                    "United States - National)",
                )
            )
            return
        start, end = source.window.start, source.window.end
        pending = list(queries)
        try:
            while pending:
                q = pending[0]
                async for item in self._query(q, collections, sources, start, end, ckpt, ctx):
                    yield item
                pending.pop(0)
        except MediaCloudQuotaExceeded as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=" | ".join(pending),
                    reason="quota_exhausted",
                    detail=f"{exc}; rerun after the quota resets to resume from checkpoints",
                )
            )
        except MediaCloudAuthError as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=" | ".join(pending),
                    reason="auth_error",
                    detail=str(exc),
                )
            )

    @staticmethod
    def _query_key(q: str, cs: list[str], ss: list[str], start: date, end: date) -> str:
        raw = "\x1f".join([q, ",".join(sorted(cs)), ",".join(sorted(ss)), str(start), str(end)])
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    async def _query(
        self,
        q: str,
        collections: list[str],
        sources: list[str],
        start: date,
        end: date,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        key = self._query_key(q, collections, sources, start, end)
        if ckpt.get("query_done", key):
            return
        token: str | None = ckpt.get("query_page", key)
        lo, hi = start.isoformat(), end.isoformat()
        undated = 0
        while True:
            params: dict[str, Any] = {
                "q": q,
                "start": lo,
                "end": hi,
                "platform": PROVIDER,
            }
            if collections:
                params["cs"] = ",".join(collections)
            if sources:
                params["ss"] = ",".join(sources)
            if self.page_size:
                params["page_size"] = self.page_size
            if token:
                params["pagination_token"] = token
            try:
                data = await self._get("search/story-list", params)
            except RateLimited as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=q,
                        reason="rate_limited",
                        detail=f"{exc}; rerun to resume from the saved page",
                        start=lo,
                        end=hi,
                    )
                )
                return
            except (MediaCloudAPIError, httpx.HTTPError) as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=q,
                        reason="api_error",
                        detail=str(exc)[:300],
                        start=lo,
                        end=hi,
                    )
                )
                return
            if data is None:
                ctx.add_gap(Gap(platform=self.platform, target=q, reason="api_error", detail="404"))
                return
            for story in data.get("stories") or []:
                rec = self._record(story)
                day = rec["publish_date"]
                if day is None:
                    undated += 1
                    continue
                if lo <= day <= hi:
                    yield rec
            token = data.get("pagination_token")
            if not token:
                break
            yield ckpt.update("query_page", key, token)
        if undated:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=q,
                    reason="missing_publish_date",
                    detail=f"{undated} stories without publish_date could not be window-checked",
                    start=lo,
                    end=hi,
                )
            )
        yield ckpt.update("query_done", key, True)

    # --------------------------------------------------------------- records
    @staticmethod
    def _record(story: dict[str, Any]) -> Record:
        sid = str(story.get("id"))
        indexed = story.get("indexed_date")
        indexed_iso: str | None = None
        if indexed:
            try:
                indexed_iso = iso(parse_ts(str(indexed)))
            except ValueError:
                indexed_iso = None
        return {
            TYPE_KEY: "story",
            KEY_KEY: f"mediacloud:story:{sid}",
            COLLECTED_AT_KEY: utcnow(),
            "story_id": sid,
            "title": story.get("title"),
            "url": story.get("url"),
            "publish_date": _publish_day(story.get("publish_date")),
            "indexed_date": indexed_iso,
            "media_name": story.get("media_name"),
            "media_url": story.get("media_url"),
            "language": story.get("language"),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Check stories via `search/story` (one rate-limited call per key).

        A story is reported gone only when the API answers 404. Any other failure (rate limit,
        quota, server error) keeps the key, so records are never deleted on uncertainty.
        """
        alive: set[str] = set()
        for k in keys:
            sid = k.split(":", 2)[2]
            try:
                data = await self._get("search/story", {"storyId": sid, "platform": PROVIDER})
            except (
                MediaCloudAPIError,
                MediaCloudQuotaExceeded,
                MediaCloudAuthError,
                RateLimited,
                httpx.HTTPError,
            ):
                alive.add(k)
                continue
            if data is not None and (data.get("story") or {}).get("id") is not None:
                alive.add(k)
        return alive
