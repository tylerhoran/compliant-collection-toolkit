"""X API v2 collector: search (recent / full-archive) and user timelines, as `post` records.

- Official, documented v2 endpoints only, with an app-only bearer token sent in the
  Authorization header (never in URLs). No guest tokens, no scraping, no media downloads.
- Queries use GET /2/tweets/search/recent (last 7 days). GET /2/tweets/search/all is used only
  when the source selects the `full_archive` access program AND the rules mark that program
  `active` (fail closed); otherwise the uncovered part of the window is recorded as a gap.
- Accounts: GET /2/users/by/username/:username -> GET /2/users/:id/tweets.
- Pagination via next_token / pagination_token, checkpointed per (target, window). A finished
  target stores its newest post id so later runs continue with since_id.
- Pacing from limits.requests_per_second; HTTP 429 honors retry-after (bounded). Usage-cap /
  spend-cap problems stop the run with a gap; the next run resumes from checkpoints.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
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
from cct.stages.ratelimit import TokenBucket

API_BASE = "https://api.x.com/2"
TOKEN_ENV = "CCT_X_BEARER_TOKEN"
FULL_ARCHIVE_PROGRAM = "full_archive"
# API facts (docs.x.com): recent search covers the last 7 days; timelines start 2010-11-06;
# end_time must be slightly in the past; GET /2/tweets accepts at most 100 ids.
RECENT_SEARCH_DAYS = 7
TIMELINE_MIN_START = datetime(2010, 11, 6, tzinfo=UTC)
END_TIME_LAG = timedelta(seconds=30)
LOOKUP_MAX_IDS = 100

# Field names per https://docs.x.com/x-api/fundamentals/fields (tweet.fields / expansions).
TWEET_FIELDS = (
    "author_id,created_at,conversation_id,public_metrics,lang,referenced_tweets,"
    "entities,in_reply_to_user_id"
)
EXPANSIONS = "author_id"
USER_FIELDS = "username"
_QUOTA_PROBLEMS = ("usage-capped", "spend-cap-reached")

logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.x")


class XAPIError(Exception):
    def __init__(self, status: int, problem: str, detail: str) -> None:
        super().__init__(f"X API {status} {problem}: {detail}")
        self.status = status
        self.problem = problem


class XQuotaExhausted(Exception):
    """Monthly usage cap or spend cap reached (server-reported)."""


class XRateLimited(Exception):
    """429 retries exhausted or the required wait exceeds max_retry_wait."""


class _TargetDone(Exception):
    pass


def _int(v: Any) -> int | None:
    return int(v) if v is not None else None


def _max_id(a: str | None, b: str | None) -> str | None:
    vals = [v for v in (a, b) if v]
    return max(vals, key=int) if vals else None


class XCollector:
    platform: ClassVar[str] = "x"
    name: ClassVar[str] = "x"
    display_name: ClassVar[str] = "X"
    api_name: ClassVar[str] = "X API v2"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "x-api-v2"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": {
            "post_id": "string",
            "author_id": "string",
            "username": "string",
            "text": "string",
            "created_at": "timestamp",
            "conversation_id": "string",
            "lang": "string",
            "in_reply_to_user_id": "string",
            "referenced_post_ids": "string_list",
            "referenced_post_types": "string_list",
            "hashtags": "string_list",
            "repost_count": "int",
            "reply_count": "int",
            "like_count": "int",
            "quote_count": "int",
            "bookmark_count": "int",
            "impression_count": "int",
        }
    }

    def __init__(
        self,
        bearer_token: str,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        requests_per_second: float | None = None,
        page_sizes: dict[str, int] | None = None,
        max_retries: int = 3,
        retry_sleep: float = 1.0,
        max_retry_wait: float = 900.0,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if not bearer_token:
            raise CollectorUnavailable(f"{TOKEN_ENV} is not set")
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self._headers = {"Authorization": f"Bearer {bearer_token}", "Accept": "application/json"}
        self.base_url = base_url.rstrip("/")
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_sizes = page_sizes or {}
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep
        self.max_retry_wait = max_retry_wait
        self._sleep = sleep
        self._now = now or (lambda: datetime.now(UTC))

    @classmethod
    def from_env(cls, **kw: Any) -> XCollector:
        token = os.environ.get(TOKEN_ENV, "")
        if not token:
            raise CollectorUnavailable(f"{TOKEN_ENV} is not set")
        return cls(token, **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> XCollector:
        return cls.from_env(
            requests_per_second=env.limits.requests_per_second,
            page_sizes=env.limits.page_sizes,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(self.max_retries + 1):
            if self.bucket:
                await self.bucket.acquire()
            resp = await self._client.get(
                f"{self.base_url}{path}", params=params, headers=self._headers
            )
            if resp.status_code < 400:
                data: dict[str, Any] = resp.json()
                return data
            problem, detail, body = _problem(resp)
            if any(problem.endswith(p) for p in _QUOTA_PROBLEMS):
                raise XQuotaExhausted(f"{problem}: {detail}")
            if resp.status_code == 429:
                wait = self._retry_after(resp, body)
                if attempt < self.max_retries and wait <= self.max_retry_wait:
                    log.info("x rate limited; waiting %.0fs", wait)
                    await self._sleep(wait)
                    continue
                raise XRateLimited(f"429 after {attempt + 1} attempts (wait {wait:.0f}s)")
            if resp.status_code >= 500 and attempt < self.max_retries:
                await self._sleep(self.retry_sleep * 2**attempt)
                continue
            raise XAPIError(resp.status_code, problem, detail)
        raise AssertionError("unreachable")

    def _retry_after(self, resp: httpx.Response, body: dict[str, Any]) -> float:
        for raw in (resp.headers.get("retry-after"), body.get("retry_after")):
            try:
                if raw is not None:
                    return max(float(raw), 0.0)
            except (TypeError, ValueError):
                pass
        reset = resp.headers.get("x-rate-limit-reset")
        if reset and reset.isdigit():
            return max(int(reset) - time.time(), 0.0) + 1.0
        return self.retry_sleep * 60

    def _page(self, method: str, default: int) -> int:
        return self.page_sizes.get(method, default)

    # --------------------------------------------------------------- collect
    def _full_archive(self, ctx: RunContext) -> bool:
        program = ctx.source.access_program
        if program != FULL_ARCHIVE_PROGRAM:
            return False
        prog = ctx.rules.programs.get(program)
        if prog is not None and prog.status == "active":
            return True
        ctx.add_gap(
            Gap(
                platform=self.platform,
                target="queries",
                reason="full_archive_not_permitted",
                detail="full_archive program is not active in the rules; using recent search",
            )
        )
        return False

    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        start, end = window_bounds(source.window.start, source.window.end)
        now = self._now()
        end_eff = min(end, now - END_TIME_LAG)
        ckpt = Checkpoints(ctx.state, self.platform)
        full_archive = self._full_archive(ctx) if source.targets.get("queries") else False

        pending: list[tuple[str, str]] = [("query", q) for q in source.targets.get("queries", [])]
        pending += [("account", a) for a in source.targets.get("accounts", [])]
        try:
            while pending:
                kind, ident = pending[0]
                try:
                    if kind == "query":
                        gen = self._search(ident, start, end, end_eff, full_archive, now, ckpt, ctx)
                    else:
                        gen = self._timeline(ident, start, end, end_eff, ckpt, ctx)
                    async for item in gen:
                        yield item
                except _TargetDone:
                    pass
                pending.pop(0)
        except (XQuotaExhausted, XRateLimited) as exc:
            reason = "quota_exhausted" if isinstance(exc, XQuotaExhausted) else "rate_limited"
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(f"{k}:{v}" for k, v in pending),
                    reason=reason,
                    detail=f"{exc}; rerun later to resume from checkpoints",
                )
            )

    async def _search(
        self,
        query: str,
        start: datetime,
        end: datetime,
        end_eff: datetime,
        full_archive: bool,
        now: datetime,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        method = "tweets.search.all" if full_archive else "tweets.search.recent"
        path = "/tweets/search/all" if full_archive else "/tweets/search/recent"
        eff_start = start
        if not full_archive:
            floor = now - timedelta(days=RECENT_SEARCH_DAYS) + timedelta(minutes=5)
            if start < floor:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=f"query:{query}",
                        reason="outside_recent_search_range",
                        detail="recent search covers only the last 7 days; full archive "
                        "requires the full_archive program",
                        start=iso(start),
                        end=iso(min(floor, end)),
                    )
                )
                eff_start = floor
        if eff_start >= end_eff:
            return
        base = {
            "query": query,
            "max_results": self._page(method, 100 if not full_archive else 500),
            "tweet.fields": TWEET_FIELDS,
            "expansions": EXPANSIONS,
            "user.fields": USER_FIELDS,
            "end_time": iso(end_eff),
        }
        key = f"{method}|{query}|{iso(start)}|{iso(end)}"
        async for item in self._paged(
            path, base, "next_token", key, eff_start, start, end, ckpt, ctx, f"query:{query}"
        ):
            yield item

    async def _timeline(
        self,
        account: str,
        start: datetime,
        end: datetime,
        end_eff: datetime,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        target = f"account:{account}"
        uid: str | None
        handle = account.strip().lstrip("@")
        if handle.isdigit():
            uid = handle
        else:
            uid = ckpt.get("user_id", handle.lower())
            if uid is None:
                try:
                    data = await self._get(f"/users/by/username/{handle}", {})
                except XAPIError as exc:
                    reason = "account_not_found" if exc.status == 404 else "api_error"
                    ctx.add_gap(
                        Gap(platform=self.platform, target=target, reason=reason, detail=str(exc))
                    )
                    raise _TargetDone from exc
                uid = (data.get("data") or {}).get("id")
                if not uid:
                    detail = "; ".join(
                        str(e.get("detail") or e.get("title")) for e in data.get("errors") or []
                    )
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=target,
                            reason="account_not_found",
                            detail=detail,
                        )
                    )
                    raise _TargetDone
                yield ckpt.update("user_id", handle.lower(), uid)
        eff_start = max(start, TIMELINE_MIN_START)
        if eff_start >= end_eff:
            return
        base = {
            "max_results": self._page("users.tweets", 100),
            "tweet.fields": TWEET_FIELDS,
            "expansions": EXPANSIONS,
            "user.fields": USER_FIELDS,
            "end_time": iso(end_eff),
        }
        key = f"users.tweets|{uid}|{iso(start)}|{iso(end)}"
        async for item in self._paged(
            f"/users/{uid}/tweets",
            base,
            "pagination_token",
            key,
            eff_start,
            start,
            end,
            ckpt,
            ctx,
            target,
        ):
            yield item

    async def _paged(
        self,
        path: str,
        base: dict[str, Any],
        token_param: str,
        key: str,
        eff_start: datetime,
        start: datetime,
        end: datetime,
        ckpt: Checkpoints,
        ctx: RunContext,
        target: str,
    ) -> AsyncIterator[Record | CursorUpdate]:
        """Page through a v2 list endpoint, checkpointing the token after each page.

        Checkpoint value: {newest_id, next_token, since_id, start_time, pass_newest}. A finished
        pass leaves only newest_id, so the next run asks for posts after it (since_id).
        """
        state: dict[str, Any] = dict(ckpt.get("pages", key) or {})
        newest_id: str | None = state.get("newest_id")
        token: str | None = state.get("next_token")
        if token:
            since_id = state.get("since_id")
            start_time = state.get("start_time")
            pass_newest = state.get("pass_newest")
        else:
            since_id = newest_id
            start_time = None if since_id else iso(eff_start)
            pass_newest = None
        while True:
            params = dict(base)
            if since_id:
                params["since_id"] = since_id
            elif start_time:
                params["start_time"] = start_time
            if token:
                params[token_param] = token
            try:
                page = await self._get(path, params)
            except XAPIError as exc:
                ctx.add_gap(
                    Gap(platform=self.platform, target=target, reason="api_error", detail=str(exc))
                )
                return
            users = {
                u["id"]: u.get("username")
                for u in (page.get("includes") or {}).get("users") or []
                if "id" in u
            }
            for post in page.get("data") or []:
                rec = self._post_record(post, users)
                created = parse_ts(rec["created_at"])
                if created is not None and start <= created <= end:
                    yield rec
            meta = page.get("meta") or {}
            pass_newest = _max_id(pass_newest, meta.get("newest_id"))
            token = meta.get("next_token")
            if not token:
                yield ckpt.update("pages", key, {"newest_id": _max_id(newest_id, pass_newest)})
                return
            yield ckpt.update(
                "pages",
                key,
                {
                    "newest_id": newest_id,
                    "next_token": token,
                    "since_id": since_id,
                    "start_time": start_time,
                    "pass_newest": pass_newest,
                },
            )

    # --------------------------------------------------------------- records
    @staticmethod
    def _post_record(post: dict[str, Any], users: dict[str, str | None]) -> Record:
        pm = post.get("public_metrics") or {}
        # Docs use both the legacy (referenced_tweets, retweet_count) and current
        # (referenced_posts, repost_count) names; accept either.
        refs = post.get("referenced_tweets") or post.get("referenced_posts") or []
        hashtags = [
            h["tag"] for h in (post.get("entities") or {}).get("hashtags") or [] if h.get("tag")
        ]
        author = post.get("author_id")
        return {
            TYPE_KEY: "post",
            KEY_KEY: f"x:post:{post['id']}",
            COLLECTED_AT_KEY: utcnow(),
            "post_id": post["id"],
            "author_id": author,
            "username": users.get(author) if author else post.get("username"),
            "text": post.get("text"),
            "created_at": post.get("created_at"),
            "conversation_id": post.get("conversation_id"),
            "lang": post.get("lang"),
            "in_reply_to_user_id": post.get("in_reply_to_user_id"),
            "referenced_post_ids": [r["id"] for r in refs if "id" in r],
            "referenced_post_types": [r.get("type") for r in refs if "id" in r],
            "hashtags": hashtags,
            "repost_count": _int(pm.get("repost_count", pm.get("retweet_count"))),
            "reply_count": _int(pm.get("reply_count")),
            "like_count": _int(pm.get("like_count")),
            "quote_count": _int(pm.get("quote_count")),
            "bookmark_count": _int(pm.get("bookmark_count")),
            "impression_count": _int(pm.get("impression_count")),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Return keys of posts still visible via GET /2/tweets?ids= (100 ids per call).

        Posts that were deleted, made protected, suspended or withheld come back in `errors`
        rather than `data`, so they are reported as gone (X requires deleting them).
        API failures propagate so a failed check never looks like a mass deletion.
        """
        ids = [k.split(":", 2)[2] for k in keys if k.startswith("x:post:")]
        alive: set[str] = set()
        for i in range(0, len(ids), LOOKUP_MAX_IDS):
            chunk = ids[i : i + LOOKUP_MAX_IDS]
            data = await self._get("/tweets", {"ids": ",".join(chunk)})
            alive.update(f"x:post:{t['id']}" for t in data.get("data") or [] if "id" in t)
        return alive


def _problem(resp: httpx.Response) -> tuple[str, str, dict[str, Any]]:
    """Parse an RFC 7807 problem (or legacy errors array) without echoing request data."""
    try:
        body = resp.json()
    except ValueError:
        return "unknown", resp.text[:300], {}
    if not isinstance(body, dict):
        return "unknown", str(body)[:300], {}
    problem = str(body.get("type") or body.get("title") or "unknown")
    detail = str(body.get("detail") or body.get("title") or "")
    errors = body.get("errors")
    if not body.get("type") and isinstance(errors, list) and errors:
        first = errors[0] if isinstance(errors[0], dict) else {}
        problem = str(first.get("type") or first.get("code") or problem)
        detail = str(first.get("message") or first.get("detail") or detail)
    return problem, detail[:300], body
