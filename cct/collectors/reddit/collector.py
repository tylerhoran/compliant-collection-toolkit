"""Reddit Data API collector (official OAuth API at oauth.reddit.com): posts and comments.

- Application-only OAuth (`client_credentials` grant for confidential "script"/web apps). The
  client id/secret go in the HTTP Basic auth header of the token request and the bearer token
  in the Authorization header of API calls; no secret ever appears in a URL or log line.
- A descriptive User-Agent is mandatory under Reddit's Data API rules and must contain the
  operator's Reddit username, so there is no default: CCT_REDDIT_USER_AGENT must be set.
- Paced by a token bucket from the rules file (100 QPM per OAuth client id), and honors the
  X-Ratelimit-Remaining/X-Ratelimit-Reset headers and 429 responses with bounded waits.
- Comments come from /comments/{id} only. Reddit truncates large trees with "more" stubs;
  the collector records those as gaps instead of issuing unbounded /api/morechildren calls.
- Never scrapes old.reddit/www.reddit HTML and never downloads media.

NOTE: Reddit's developer documentation states that research using the Data API outside the
Reddit for Researchers program violates its policies; rules/platforms/reddit.yaml is therefore
`needs_review` and builds are blocked until a human confirms authorization.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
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

API_BASE = "https://oauth.reddit.com"
TOKEN_URL = "https://www.reddit.com/api/v1/access_token"
CLIENT_ID_ENV = "CCT_REDDIT_CLIENT_ID"
CLIENT_SECRET_ENV = "CCT_REDDIT_CLIENT_SECRET"
USER_AGENT_ENV = "CCT_REDDIT_USER_AGENT"

DEFAULT_PAGE_SIZE = 100  # listing `limit` maximum per Reddit's API docs
INFO_CHUNK = 100  # fullnames per /api/info request
DELETED_MARKERS = frozenset({"[deleted]", "[removed]"})

# httpx logs request lines at INFO; keep them quiet so nothing request-related is echoed.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.reddit")


class RedditAPIError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Reddit API {status}: {message}")
        self.status = status


class RateLimited(Exception):
    """Rate-limit wait would exceed the configured bound; stop and resume later."""


def _strip_prefix(fullname: str | None) -> str | None:
    if not fullname:
        return None
    return fullname.split("_", 1)[1] if "_" in fullname else fullname


def _ts(epoch: Any) -> str | None:
    if epoch is None or epoch is False or isinstance(epoch, bool):
        return None
    try:
        return iso(datetime.fromtimestamp(float(epoch), tz=UTC))
    except (TypeError, ValueError):
        return None


def _is_gone(data: dict[str, Any], kind: str) -> bool:
    """True if Reddit shows the item, or its author account, as deleted or removed.

    An author of "[deleted]" means the account was deleted; Reddit then requires removing all
    author-identifying data, so the whole record is treated as gone (conservative).
    """
    if data.get("author") in DELETED_MARKERS:
        return True
    if kind == "t3":
        return bool(data.get("removed_by_category")) or data.get("selftext") in DELETED_MARKERS
    return data.get("body") in DELETED_MARKERS


class RedditCollector:
    platform: ClassVar[str] = "reddit"
    name: ClassVar[str] = "reddit"
    display_name: ClassVar[str] = "Reddit"
    api_name: ClassVar[str] = "Reddit Data API (OAuth)"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "reddit-data-api-oauth"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": {
            "post_id": "string",
            "subreddit": "string",
            "subreddit_id": "string",
            "author": "string",
            "author_fullname": "string",
            "created_at": "timestamp",
            "edited_at": "timestamp",
            "title": "string",
            "selftext": "string",
            "url": "string",
            "domain": "string",
            "permalink": "string",
            "is_self": "bool",
            "score": "int",
            "upvote_ratio": "float",
            "num_comments": "int",
            "over_18": "bool",
            "spoiler": "bool",
            "stickied": "bool",
            "locked": "bool",
            "link_flair_text": "string",
            "crosspost_parent": "string",
        },
        "comment": {
            "comment_id": "string",
            "post_id": "string",
            "parent_id": "string",
            "subreddit": "string",
            "author": "string",
            "author_fullname": "string",
            "created_at": "timestamp",
            "edited_at": "timestamp",
            "body": "string",
            "score": "int",
            "depth": "int",
            "is_submitter": "bool",
            "stickied": "bool",
            "distinguished": "string",
            "permalink": "string",
        },
    }

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        user_agent: str,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        token_url: str = TOKEN_URL,
        requests_per_second: float | None = None,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_retries: int = 3,
        retry_sleep: float = 1.0,
        max_rate_wait: float = 600.0,
        sleep: Callable[[float], Any] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not client_id or not client_secret:
            raise CollectorUnavailable(f"{CLIENT_ID_ENV} and {CLIENT_SECRET_ENV} must be set")
        if not user_agent:
            raise CollectorUnavailable(
                f"{USER_AGENT_ENV} must be set to a unique, descriptive User-Agent, e.g. "
                "'<platform>:<app id>:<version> (by /u/<your reddit username>)' as Reddit requires"
            )
        self._auth = (client_id, client_secret)
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self.user_agent = user_agent
        self.base_url = base_url.rstrip("/")
        self.token_url = token_url
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_size = page_size
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep
        self.max_rate_wait = max_rate_wait
        self._sleep = sleep
        self._clock = clock
        self._token: str | None = None
        self._token_expires = 0.0

    @classmethod
    def from_env(cls, **kw: Any) -> RedditCollector:
        cid = os.environ.get(CLIENT_ID_ENV, "")
        secret = os.environ.get(CLIENT_SECRET_ENV, "")
        ua = os.environ.get(USER_AGENT_ENV, "")
        return cls(cid, secret, ua, **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> RedditCollector:
        return cls.from_env(
            requests_per_second=env.limits.requests_per_second,
            page_size=env.limits.page_sizes.get("listing", DEFAULT_PAGE_SIZE),
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _ensure_token(self) -> str:
        if self._token and self._clock() < self._token_expires:
            return self._token
        if self.bucket:
            await self.bucket.acquire()
        resp = await self._client.post(
            self.token_url,
            data={"grant_type": "client_credentials"},
            auth=self._auth,
            headers={"User-Agent": self.user_agent},
        )
        if resp.status_code >= 400:
            # Never echo the response body: keep only the status code.
            raise RedditAPIError(resp.status_code, "OAuth token request failed")
        body = resp.json()
        token = body.get("access_token")
        if not token:
            raise RedditAPIError(resp.status_code, "OAuth token response had no access_token")
        self._token = str(token)
        # Refresh a minute early.
        self._token_expires = self._clock() + max(float(body.get("expires_in", 3600)) - 60, 0)
        return self._token

    async def _wait(self, seconds: float) -> None:
        if seconds > self.max_rate_wait:
            raise RateLimited(
                f"rate-limit wait of {seconds:.0f}s exceeds {self.max_rate_wait:.0f}s"
            )
        if seconds > 0:
            res = self._sleep(seconds)
            if asyncio.iscoroutine(res):
                await res

    async def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        params = dict(params or {})
        params.setdefault("raw_json", 1)
        refreshed = False
        attempt = 0
        while True:
            token = await self._ensure_token()
            if self.bucket:
                await self.bucket.acquire()
            resp = await self._client.get(
                f"{self.base_url}{path}",
                params=params,
                headers={
                    "Authorization": f"Bearer {token}",
                    "User-Agent": self.user_agent,
                    "Accept": "application/json",
                },
            )
            if resp.status_code < 400:
                await self._respect_headers(resp)
                return resp.json()
            if resp.status_code == 401 and not refreshed:
                self._token = None
                refreshed = True
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt < self.max_retries:
                    await self._wait(self._retry_after(resp, attempt))
                    attempt += 1
                    continue
                if resp.status_code == 429:
                    raise RateLimited(f"HTTP 429 after {self.max_retries} retries")
            raise RedditAPIError(resp.status_code, _error_message(resp))

    def _retry_after(self, resp: httpx.Response, attempt: int) -> float:
        for header in ("Retry-After", "X-Ratelimit-Reset"):
            raw = resp.headers.get(header)
            if raw:
                try:
                    return float(raw)
                except ValueError:
                    pass
        return float(self.retry_sleep * 2**attempt)

    async def _respect_headers(self, resp: httpx.Response) -> None:
        remaining = resp.headers.get("X-Ratelimit-Remaining")
        reset = resp.headers.get("X-Ratelimit-Reset")
        if remaining is None or reset is None:
            return
        try:
            if float(remaining) < 1:
                await self._wait(float(reset))
        except ValueError:
            return

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        fields = source.fields_by_type(ctx.rules.default_record_type)
        want_posts = "post" in fields
        want_comments = "comment" in fields
        start, end = window_bounds(source.window.start, source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)

        pending: list[str] = [f"subreddit:{s}" for s in source.targets.get("subreddits", [])]
        pending += [f"query:{q}" for q in source.targets.get("queries", [])]
        try:
            while pending:
                target = pending[0]
                try:
                    async for item in self._target(
                        target, start, end, want_posts, want_comments, ckpt, ctx
                    ):
                        yield item
                except RedditAPIError as exc:
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=target,
                            reason="api_error",
                            detail=str(exc),
                        )
                    )
                pending.pop(0)
        except RateLimited as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(pending),
                    reason="rate_limited",
                    detail=f"{exc}; rerun later to resume from checkpoints",
                )
            )

    def _listing_request(self, target: str) -> tuple[str, dict[str, Any]]:
        kind, ident = target.split(":", 1)
        if kind == "subreddit":
            sub = ident.removeprefix("/").removeprefix("r/")
            return f"/r/{sub}/new", {}
        return "/search", {"q": ident, "sort": "new", "t": "all", "type": "link"}

    async def _target(
        self,
        target: str,
        start: datetime,
        end: datetime,
        want_posts: bool,
        want_comments: bool,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        path, base_params = self._listing_request(target)
        after: str | None = ckpt.get("listing_after", target) or None
        skipped_gone = 0
        reached_start = False
        while True:
            params = {**base_params, "limit": self.page_size}
            if after:
                params["after"] = after
            try:
                page = await self._get(path, params)
            except RedditAPIError as exc:
                if exc.status in (403, 404):
                    reason = "target_unavailable"
                    ctx.add_gap(
                        Gap(platform=self.platform, target=target, reason=reason, detail=str(exc))
                    )
                    return
                raise
            data = page.get("data", {}) if isinstance(page, dict) else {}
            children = data.get("children") or []
            all_older = bool(children)
            for child in children:
                if child.get("kind") != "t3":
                    continue
                post = child.get("data", {})
                created = parse_ts(_ts(post.get("created_utc")))
                if created is None:
                    continue
                if created >= start or post.get("stickied"):
                    all_older = False
                if not (start <= created <= end):
                    continue
                if _is_gone(post, "t3"):
                    skipped_gone += 1
                    continue
                pid = str(post.get("id"))
                if ckpt.get("post_done", pid):
                    continue
                if want_posts:
                    yield self._post_record(post)
                if want_comments:
                    async for c in self._comments(pid, start, end, ctx):
                        yield c
                yield ckpt.update("post_done", pid, True)
            after = data.get("after")
            if all_older:
                reached_start = True
            if not after or all_older:
                break
            yield ckpt.update("listing_after", target, after)
        # Listing finished: clear the page cursor so the next run re-lists from the newest.
        yield ckpt.update("listing_after", target, "")
        if not reached_start:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=target,
                    reason="listing_exhausted",
                    detail="the listing ended before reaching the window start; Reddit listings "
                    "and search results are depth-limited, so older items may be missing",
                    start=iso(start),
                    end=iso(end),
                )
            )
        if skipped_gone:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=target,
                    reason="deleted_or_removed",
                    detail=f"{skipped_gone} posts in the window were deleted or removed and were "
                    "not collected",
                )
            )

    async def _comments(
        self, post_id: str, start: datetime, end: datetime, ctx: RunContext
    ) -> AsyncIterator[Record]:
        try:
            resp = await self._get(f"/comments/{post_id}", {"sort": "new"})
        except RedditAPIError as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=f"t3_{post_id}",
                    reason="api_error",
                    detail=str(exc),
                )
            )
            return
        if not isinstance(resp, list) or len(resp) < 2:
            ctx.add_gap(
                Gap(platform=self.platform, target=f"t3_{post_id}", reason="unexpected_response")
            )
            return
        truncated = 0
        stack = list(reversed(resp[1].get("data", {}).get("children") or []))
        while stack:
            child = stack.pop()
            kind = child.get("kind")
            data = child.get("data", {})
            if kind == "more":
                truncated += int(data.get("count") or len(data.get("children") or []))
                continue
            if kind != "t1":
                continue
            replies = data.get("replies")
            if isinstance(replies, dict):
                stack.extend(reversed(replies.get("data", {}).get("children") or []))
            created = parse_ts(_ts(data.get("created_utc")))
            if created is None or not (start <= created <= end) or _is_gone(data, "t1"):
                continue
            yield self._comment_record(data)
        if truncated:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=f"t3_{post_id}",
                    reason="comments_truncated",
                    detail=f"{truncated} comments behind 'more' stubs were not fetched "
                    "(/api/morechildren is not used)",
                )
            )

    # --------------------------------------------------------------- records
    @staticmethod
    def _post_record(p: dict[str, Any]) -> Record:
        ratio = p.get("upvote_ratio")
        return {
            TYPE_KEY: "post",
            KEY_KEY: f"reddit:post:{p.get('id')}",
            COLLECTED_AT_KEY: utcnow(),
            "post_id": p.get("id"),
            "subreddit": p.get("subreddit"),
            "subreddit_id": p.get("subreddit_id"),
            "author": p.get("author"),
            "author_fullname": p.get("author_fullname"),
            "created_at": _ts(p.get("created_utc")),
            "edited_at": _ts(p.get("edited")),
            "title": p.get("title"),
            "selftext": p.get("selftext") or None,
            "url": p.get("url"),
            "domain": p.get("domain"),
            "permalink": p.get("permalink"),
            "is_self": p.get("is_self"),
            "score": p.get("score"),
            "upvote_ratio": float(ratio) if ratio is not None else None,
            "num_comments": p.get("num_comments"),
            "over_18": p.get("over_18"),
            "spoiler": p.get("spoiler"),
            "stickied": p.get("stickied"),
            "locked": p.get("locked"),
            "link_flair_text": p.get("link_flair_text"),
            "crosspost_parent": _strip_prefix(p.get("crosspost_parent")),
        }

    @staticmethod
    def _comment_record(c: dict[str, Any]) -> Record:
        return {
            TYPE_KEY: "comment",
            KEY_KEY: f"reddit:comment:{c.get('id')}",
            COLLECTED_AT_KEY: utcnow(),
            "comment_id": c.get("id"),
            "post_id": _strip_prefix(c.get("link_id")),
            "parent_id": c.get("parent_id"),
            "subreddit": c.get("subreddit"),
            "author": c.get("author"),
            "author_fullname": c.get("author_fullname"),
            "created_at": _ts(c.get("created_utc")),
            "edited_at": _ts(c.get("edited")),
            "body": c.get("body"),
            "score": c.get("score"),
            "depth": c.get("depth"),
            "is_submitter": c.get("is_submitter"),
            "stickied": c.get("stickied"),
            "distinguished": c.get("distinguished"),
            "permalink": c.get("permalink"),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Check stored posts/comments via /api/info; deleted or removed items count as gone."""
        prefix = {"post": "t3", "comment": "t1"}
        by_fullname: dict[str, str] = {}
        for k in keys:
            _, rtype, ident = k.split(":", 2)
            by_fullname[f"{prefix[rtype]}_{ident}"] = k
        names = list(by_fullname)
        alive: set[str] = set()
        for i in range(0, len(names), INFO_CHUNK):
            chunk = names[i : i + INFO_CHUNK]
            page = await self._get("/api/info", {"id": ",".join(chunk)})
            for child in (page.get("data", {}) or {}).get("children") or []:
                kind = child.get("kind")
                data = child.get("data", {})
                fullname = data.get("name") or f"{kind}_{data.get('id')}"
                if fullname in by_fullname and not _is_gone(data, kind):
                    alive.add(by_fullname[fullname])
        return alive


def _error_message(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return resp.reason_phrase or "error"
    if isinstance(body, dict):
        return str(body.get("message") or body.get("error") or resp.reason_phrase)[:200]
    return resp.reason_phrase or "error"
