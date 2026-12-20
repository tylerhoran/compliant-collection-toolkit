"""Tumblr API v2 collector: posts by tag (/v2/tagged) and by blog (/v2/blog/{blog}/posts).

- API-key authentication. Tumblr documents the key only as the `api_key` query parameter
  (OAuth Consumer Key), so it must travel in the URL. It is therefore redacted from every
  error message and gap detail produced here, httpx/httpcore request logging is silenced, and
  no exception text that could embed the request URL is passed through unredacted.
- Quota-aware: each call is charged to a persistent QuotaLedger (5,000 calls/day per consumer
  key) and paced by a token bucket (1,000 calls/hour per consumer key) from the rules file.
- Paginates with the `before` timestamp on both endpoints, newest first, and checkpoints the
  cursor per target so runs resume.
- Never downloads media.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any, ClassVar

import httpx

from cct.collectors.base import (
    CollectorEnv,
    CollectorUnavailable,
    iso,
    utcnow,
    window_bounds,
)
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket, account_fingerprint

API_BASE = "https://api.tumblr.com/v2"
API_KEY_ENV = "CCT_TUMBLR_API_KEY"
USER_AGENT_ENV = "CCT_TUMBLR_USER_AGENT"
# Tumblr requires a User-Agent that is consistent across requests; this generic value is used
# unless the operator sets CCT_TUMBLR_USER_AGENT.
DEFAULT_USER_AGENT = "cct-research-collector/0.1.0"
DEFAULT_PAGE_SIZE = 20  # `limit` is 1-20 on both /tagged and /blog/{id}/posts
_API_KEY_PARAM = re.compile(r"(api_key=)[^&\s\"']+")

# httpx logs request lines (including the query string) at INFO: keep them quiet.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.tumblr")


class TumblrAPIError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Tumblr API {status}: {message}")
        self.status = status


class RateLimited(Exception):
    pass


def _blog_id(blog: str) -> str:
    """Normalize a blog target to a Tumblr blog identifier (name, hostname or t: uuid)."""
    b = blog.strip().removeprefix("https://").removeprefix("http://").strip("/")
    if b.startswith("t:") or "." in b:
        return b
    return f"{b}.tumblr.com"


def _plain(v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s or None


class TumblrCollector:
    platform: ClassVar[str] = "tumblr"
    name: ClassVar[str] = "tumblr"
    display_name: ClassVar[str] = "Tumblr"
    api_name: ClassVar[str] = "Tumblr API v2"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "tumblr-api-v2"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": {
            "post_id": "string",
            "blog_name": "string",
            "blog_uuid": "string",
            "post_url": "string",
            "type": "string",
            "published_at": "timestamp",
            "tags": "string_list",
            "note_count": "int",
            "title": "string",
            "body": "string",
            "summary": "string",
            "source_url": "string",
            "source_title": "string",
            "parent_post_url": "string",
            "matched_tag": "string",
        }
    }

    def __init__(
        self,
        api_key: str,
        ledger: QuotaLedger,
        *,
        user_agent: str = DEFAULT_USER_AGENT,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        requests_per_second: float | None = None,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_retries: int = 3,
        retry_sleep: float = 1.0,
        max_rate_wait: float = 900.0,
        sleep: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        if not api_key:
            raise CollectorUnavailable(f"{API_KEY_ENV} is not set")
        self._api_key = api_key
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self._headers = {
            "User-Agent": user_agent or DEFAULT_USER_AGENT,
            "Accept": "application/json",
        }
        self.base_url = base_url.rstrip("/")
        self.ledger = ledger
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_size = page_size
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep
        self.max_rate_wait = max_rate_wait
        self._sleep = sleep

    @classmethod
    def from_env(cls, ledger_factory: Any, **kw: Any) -> TumblrCollector:
        key = os.environ.get(API_KEY_ENV, "")
        if not key:
            raise CollectorUnavailable(f"{API_KEY_ENV} is not set")
        ua = os.environ.get(USER_AGENT_ENV, "") or DEFAULT_USER_AGENT
        return cls(key, ledger_factory(account_fingerprint(key)), user_agent=ua, **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> TumblrCollector:
        sizes = env.limits.page_sizes
        return cls.from_env(
            env.ledger,
            requests_per_second=env.limits.requests_per_second,
            page_size=min(sizes.get("tagged", DEFAULT_PAGE_SIZE), DEFAULT_PAGE_SIZE),
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    def redact(self, text: str) -> str:
        """Remove the API key from any text before it is logged or stored."""
        text = _API_KEY_PARAM.sub(r"\1***", text)
        return text.replace(self._api_key, "***") if self._api_key else text

    async def _wait(self, seconds: float) -> None:
        if seconds > self.max_rate_wait:
            raise RateLimited(
                f"rate-limit wait of {seconds:.0f}s exceeds {self.max_rate_wait:.0f}s"
            )
        res = self._sleep(seconds)
        if asyncio.iscoroutine(res):
            await res

    async def _get(self, method: str, path: str, params: dict[str, Any]) -> Any:
        """GET `path`, charging `method` to the quota ledger first. Returns `response`."""
        self.ledger.spend(method)
        query = {**params, "api_key": self._api_key}
        for attempt in range(self.max_retries + 1):
            if self.bucket:
                await self.bucket.acquire()
            try:
                resp = await self._client.get(
                    f"{self.base_url}{path}", params=query, headers=self._headers
                )
            except httpx.HTTPError as exc:
                # httpx exception text can include the URL (and so the key): redact.
                if attempt < self.max_retries:
                    await self._wait(self.retry_sleep * 2**attempt)
                    continue
                raise TumblrAPIError(0, self.redact(f"{type(exc).__name__}: {exc}")) from None
            if resp.status_code < 400:
                return resp.json().get("response")
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt < self.max_retries:
                    await self._wait(self._retry_after(resp, attempt))
                    continue
                if resp.status_code == 429:
                    raise RateLimited(self.redact(f"HTTP 429: {_meta_msg(resp)}"))
            raise TumblrAPIError(resp.status_code, self.redact(_meta_msg(resp)))
        raise AssertionError("unreachable")

    def _retry_after(self, resp: httpx.Response, attempt: int) -> float:
        raw = resp.headers.get("Retry-After")
        if raw:
            try:
                return float(raw)
            except ValueError:
                pass
        return float(self.retry_sleep * 2**attempt)

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        start, end = window_bounds(source.window.start, source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)
        pending: list[str] = [f"tag:{t}" for t in source.targets.get("tags", [])]
        pending += [f"blog:{b}" for b in source.targets.get("blogs", [])]
        try:
            while pending:
                target = pending[0]
                try:
                    async for item in self._target(target, start, end, ckpt, ctx):
                        yield item
                except TumblrAPIError as exc:
                    reason = "target_not_found" if exc.status == 404 else "api_error"
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=target,
                            reason=reason,
                            detail=self.redact(str(exc)),
                        )
                    )
                pending.pop(0)
        except (QuotaExhausted, RateLimited) as exc:
            reason = "quota_exhausted" if isinstance(exc, QuotaExhausted) else "rate_limited"
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(pending),
                    reason=reason,
                    detail=self.redact(f"{exc}; rerun later to resume from checkpoints"),
                )
            )

    async def _target(
        self, target: str, start: datetime, end: datetime, ckpt: Checkpoints, ctx: RunContext
    ) -> AsyncIterator[Record | CursorUpdate]:
        kind, ident = target.split(":", 1)
        end_ts = int(end.timestamp()) + 1
        start_ts = int(start.timestamp())
        before = int(ckpt.get("before", target, 0)) or end_ts
        while True:
            if kind == "tag":
                resp = await self._get(
                    "tagged",
                    "/tagged",
                    {"tag": ident, "before": before, "limit": self.page_size, "filter": "text"},
                )
                posts = resp if isinstance(resp, list) else []
            else:
                resp = await self._get(
                    "blog.posts",
                    f"/blog/{_blog_id(ident)}/posts",
                    {"before": before, "limit": self.page_size, "filter": "text"},
                )
                posts = (resp or {}).get("posts") or []
            if not posts:
                break
            next_before = before
            for post in posts:
                ts = post.get("timestamp")
                if ts is None:
                    continue
                cursor_ts = int(post.get("featured_timestamp") or ts)
                next_before = min(next_before, cursor_ts)
                if start_ts <= int(ts) < end_ts:
                    yield self._record(post, ident if kind == "tag" else None)
            if next_before >= before or next_before < start_ts:
                # No progress (defensive) or past the window start: done.
                break
            before = next_before
            yield ckpt.update("before", target, before)
        # Finished: clear the cursor so the next run starts again from the window end.
        yield ckpt.update("before", target, 0)

    # --------------------------------------------------------------- records
    @staticmethod
    def _record(p: dict[str, Any], matched_tag: str | None) -> Record:
        raw_blog = p.get("blog")
        blog: dict[str, Any] = raw_blog if isinstance(raw_blog, dict) else {}
        pid = str(p.get("id_string") or p.get("id"))
        blog_name = p.get("blog_name") or blog.get("name")
        body = next(
            (
                _plain(p.get(k))
                for k in ("body", "caption", "text", "description", "answer")
                if _plain(p.get(k))
            ),
            None,
        )
        title = _plain(p.get("title")) or _plain(p.get("question"))
        ts = p.get("timestamp")
        return {
            TYPE_KEY: "post",
            KEY_KEY: f"tumblr:post:{blog_name}:{pid}",
            COLLECTED_AT_KEY: utcnow(),
            "post_id": pid,
            "blog_name": blog_name,
            "blog_uuid": blog.get("uuid"),
            "post_url": p.get("post_url"),
            "type": p.get("type"),
            "published_at": iso(datetime.fromtimestamp(int(ts), tz=UTC)) if ts else None,
            "tags": list(p.get("tags") or []) or None,
            "note_count": p.get("note_count"),
            "title": title,
            "body": body,
            "summary": _plain(p.get("summary")),
            "source_url": p.get("source_url"),
            "source_title": p.get("source_title"),
            "parent_post_url": p.get("parent_post_url"),
            "matched_tag": matched_tag,
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Check each stored post with /blog/{blog}/posts?id=... (404 means gone).

        Tumblr has no batch lookup, so this costs one call per key. A renamed blog also reads as
        gone, which errs toward deletion.
        """
        alive: set[str] = set()
        for k in keys:
            _, _, rest = k.split(":", 2)
            blog, pid = rest.rsplit(":", 1)
            try:
                resp = await self._get(
                    "blog.posts", f"/blog/{_blog_id(blog)}/posts", {"id": pid, "limit": 1}
                )
            except TumblrAPIError as exc:
                if exc.status in (404, 410):
                    continue
                raise
            posts = (resp or {}).get("posts") or []
            if any(str(p.get("id_string") or p.get("id")) == pid for p in posts):
                alive.add(k)
        return alive


def _meta_msg(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return resp.reason_phrase or "error"
    meta = body.get("meta", {}) if isinstance(body, dict) else {}
    msg = str(meta.get("msg") or resp.reason_phrase or "error")
    errors = body.get("errors") if isinstance(body, dict) else None
    if isinstance(errors, list) and errors and isinstance(errors[0], dict):
        detail = errors[0].get("detail") or errors[0].get("title")
        if detail:
            msg = f"{msg} ({detail})"
    return msg[:200]
