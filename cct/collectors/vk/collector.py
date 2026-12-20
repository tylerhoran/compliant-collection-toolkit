"""VK API collector: community/user wall posts (wall.get), keyword search (newsfeed.search),
and comments on collected posts, including reply threads (wall.getComments).

- Official VK API only (https://api.vk.ru/method/<method>, versioned with `v`).
- The access token is sent as `Authorization: Bearer <token>` (documented by VK), never in
  the URL or query string; httpx request logging is silenced.
- Pacing from limits.requests_per_second (VK error 6 "too many requests per second" and HTTP
  429 are retried with bounded backoff). VK error 29 (method call limit reached) stops the run
  with a quota_exhausted gap; checkpoints let the next run resume.
- wall.get pages are newest-first; paging stops once a page's non-pinned posts all predate the
  window. Offsets are checkpointed per wall, comment offsets per post, and the newsfeed.search
  `next_from` cursor per query.
- Never downloads media; attachments, geo and profile objects are not requested or stored.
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

from cct.collectors.base import CollectorEnv, CollectorUnavailable, iso, utcnow, window_bounds
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket, account_fingerprint

API_BASE = "https://api.vk.ru/method"
# Replies returned inline with each top-level comment (wall.getComments thread_items_count,
# documented maximum 10); longer threads are paged with comment_id.
THREAD_INLINE = 10
API_VERSION = "5.199"
TOKEN_ENV = "CCT_VK_ACCESS_TOKEN"
# The current newsfeed.search reference gives no maximum for `count`; 100 matches the
# documented maximum of the other paged wall methods and is used unless rules override it.
NEWSFEED_DEFAULT_COUNT = 100

# VK error codes (https://dev.vk.ru/en/reference/errors).
ERR_AUTH = 5
ERR_TOO_MANY_PER_SECOND = 6
ERR_FLOOD = 9
ERR_INTERNAL = 10
ERR_METHOD_LIMIT = 29
RETRYABLE = frozenset({ERR_TOO_MANY_PER_SECOND, ERR_FLOOD, ERR_INTERNAL})
TARGET_UNAVAILABLE = {
    15: "access_denied",
    18: "page_deleted_or_blocked",
    19: "content_blocked",
    30: "profile_private",
    100: "invalid_parameter",
    113: "invalid_user_id",
    203: "group_access_denied",
    212: "comments_access_denied",
}

logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.vk")

_GROUP_PREFIX = re.compile(r"^(?:club|public|event)(\d+)$")
_USER_PREFIX = re.compile(r"^id(\d+)$")


class VKAPIError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"VK API error {code}: {message}")
        self.code = code
        self.message = message


class VKMethodLimit(Exception):
    """Error 29: the token's quantitative limit for a method was reached."""


class VKAuthError(Exception):
    pass


class _TargetDone(Exception):
    pass


def _ts(unix: Any) -> str | None:
    if unix is None:
        return None
    return iso(datetime.fromtimestamp(int(unix), tz=UTC))


def _count(obj: Any) -> int | None:
    if isinstance(obj, dict) and obj.get("count") is not None:
        return int(obj["count"])
    return None


def _sid(v: Any) -> str | None:
    return None if v is None or v == 0 else str(v)


def wall_params(kind: str, ident: str) -> dict[str, Any]:
    """Map a target to wall.get owner parameters.

    groups: numeric id ("1", "-1"), "club1"/"public1", or a short name -> owner_id=-id or domain.
    walls: signed numeric owner id ("-1" community, "1" user), "id1", or a short name (domain).
    """
    s = ident.strip().lstrip("@")
    s = re.sub(r"^https?://(?:m\.)?vk\.(?:com|ru)/", "", s).strip("/")
    if kind == "groups":
        m = _GROUP_PREFIX.match(s)
        if m:
            return {"owner_id": -int(m.group(1))}
        if s.lstrip("-").isdigit():
            return {"owner_id": -abs(int(s))}
        return {"domain": s}
    m = _USER_PREFIX.match(s)
    if m:
        return {"owner_id": int(m.group(1))}
    m = _GROUP_PREFIX.match(s)
    if m:
        return {"owner_id": -int(m.group(1))}
    if s.lstrip("-").isdigit():
        return {"owner_id": int(s)}
    return {"domain": s}


class VKCollector:
    platform: ClassVar[str] = "vk"
    name: ClassVar[str] = "vk"
    display_name: ClassVar[str] = "VK (VKontakte)"
    api_name: ClassVar[str] = f"VK API (v{API_VERSION})"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = f"vk-api-{API_VERSION}"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": {
            "post_id": "int",
            "owner_id": "string",
            "from_id": "string",
            "signer_id": "string",
            "date": "timestamp",
            "text": "string",
            "post_type": "string",
            "comments_count": "int",
            "likes_count": "int",
            "reposts_count": "int",
            "views_count": "int",
            "is_pinned": "bool",
            "marked_as_ads": "bool",
            "repost_of": "string",
            "attachment_types": "string_list",
        },
        "comment": {
            "comment_id": "int",
            "post_id": "int",
            "owner_id": "string",
            "from_id": "string",
            "date": "timestamp",
            "text": "string",
            "reply_to_user": "string",
            "reply_to_comment": "int",
            "likes_count": "int",
            "thread_count": "int",
            "attachment_types": "string_list",
        },
    }

    def __init__(
        self,
        access_token: str,
        *,
        client: httpx.AsyncClient | None = None,
        base_url: str = API_BASE,
        api_version: str = API_VERSION,
        requests_per_second: float | None = None,
        page_sizes: dict[str, int] | None = None,
        max_retries: int = 3,
        retry_sleep: float = 1.0,
        sleep: Callable[[float], Any] = asyncio.sleep,
        ledger: QuotaLedger | None = None,
    ) -> None:
        if not access_token:
            raise CollectorUnavailable(f"{TOKEN_ENV} is not set")
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self._headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
        self.base_url = base_url.rstrip("/")
        self.api_version = api_version
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_sizes = page_sizes or {}
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep
        self._sleep = sleep
        self._handled: set[str] = set()
        self.ledger = ledger

    @classmethod
    def from_env(cls, **kw: Any) -> VKCollector:
        token = os.environ.get(TOKEN_ENV, "")
        if not token:
            raise CollectorUnavailable(f"{TOKEN_ENV} is not set")
        return cls(token, **kw)

    @classmethod
    async def create(cls, env: CollectorEnv) -> VKCollector:
        secret = os.environ.get(TOKEN_ENV, "")
        ledger = (
            env.ledger(account_fingerprint(secret)) if secret and env.limits.period_quotas else None
        )
        return cls.from_env(
            ledger=ledger,
            requests_per_second=env.limits.requests_per_second,
            page_sizes=env.limits.page_sizes,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _pause(self, seconds: float) -> None:
        res = self._sleep(seconds)
        if asyncio.iscoroutine(res):
            await res

    async def _call(self, method: str, params: dict[str, Any]) -> Any:
        query = {**params, "v": self.api_version}
        for attempt in range(self.max_retries + 1):
            if self.ledger is not None:
                try:
                    self.ledger.spend(method)
                except QuotaExhausted as exc:
                    raise VKMethodLimit(f"local quota ledger: {exc}") from exc
            if self.bucket:
                await self.bucket.acquire()
            resp = await self._client.get(
                f"{self.base_url}/{method}", params=query, headers=self._headers
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt < self.max_retries:
                    raw = resp.headers.get("Retry-After")
                    wait = float(raw) if raw and raw.isdigit() else self.retry_sleep * 2**attempt
                    await self._pause(wait)
                    continue
                raise VKAPIError(resp.status_code, f"HTTP {resp.status_code}")
            if resp.status_code >= 400:
                raise VKAPIError(resp.status_code, f"HTTP {resp.status_code}")
            body = resp.json()
            err = body.get("error")
            if not err:
                return body.get("response")
            code = int(err.get("error_code", 0))
            msg = str(err.get("error_msg", ""))[:300]
            if code in RETRYABLE and attempt < self.max_retries:
                await self._pause(self.retry_sleep * 2**attempt)
                continue
            if code == ERR_METHOD_LIMIT:
                raise VKMethodLimit(f"{method}: {msg}")
            if code == ERR_AUTH:
                raise VKAuthError(msg)
            raise VKAPIError(code, msg)
        raise AssertionError("unreachable")

    def _page(self, method: str, default: int) -> int:
        return self.page_sizes.get(method, default)

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        fields = source.fields_by_type(ctx.rules.default_record_type)
        want_posts = "post" in fields
        want_comments = "comment" in fields
        start, end = window_bounds(source.window.start, source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)

        pending: list[tuple[str, str]] = [("groups", g) for g in source.targets.get("groups", [])]
        pending += [("walls", w) for w in source.targets.get("walls", [])]
        pending += [("queries", q) for q in source.targets.get("queries", [])]
        try:
            while pending:
                kind, ident = pending[0]
                try:
                    if kind == "queries":
                        gen = self._search(ident, start, end, want_posts, want_comments, ckpt, ctx)
                    else:
                        gen = self._wall(
                            kind, ident, start, end, want_posts, want_comments, ckpt, ctx
                        )
                    async for item in gen:
                        yield item
                except _TargetDone:
                    pass
                pending.pop(0)
        except VKMethodLimit as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(f"{k}:{i}" for k, i in pending),
                    reason="quota_exhausted",
                    detail=f"method call limit reached ({exc}); rerun later to resume",
                )
            )
        except VKAuthError as exc:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=", ".join(f"{k}:{i}" for k, i in pending),
                    reason="auth_error",
                    detail=f"VK error 5: {exc}",
                )
            )

    def _target_gap(self, ctx: RunContext, target: str, exc: VKAPIError) -> None:
        reason = TARGET_UNAVAILABLE.get(exc.code, "api_error")
        ctx.add_gap(Gap(platform=self.platform, target=target, reason=reason, detail=str(exc)))

    async def _wall(
        self,
        kind: str,
        ident: str,
        start: datetime,
        end: datetime,
        want_posts: bool,
        want_comments: bool,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        target = f"{kind}:{ident}"
        owner = wall_params(kind, ident)
        offset = int(ckpt.get("wall_offset", target, 0))
        size = self._page("wall.get", 100)
        lo, hi = start.timestamp(), end.timestamp()
        while True:
            try:
                page = await self._call(
                    "wall.get", {**owner, "offset": offset, "count": size, "filter": "all"}
                )
            except VKAPIError as exc:
                self._target_gap(ctx, target, exc)
                raise _TargetDone from exc
            items = (page or {}).get("items") or []
            total = int((page or {}).get("count") or 0)
            all_older = bool(items)
            for post in items:
                ts = post.get("date")
                if ts is None:
                    continue
                # A pinned post can be old and sits on top; it must not end paging early,
                # and an old pinned post must not keep paging alive either.
                if ts >= lo and not post.get("is_pinned"):
                    all_older = False
                if lo <= ts <= hi:
                    async for item in self._emit_post(
                        post, want_posts, want_comments, start, end, ckpt, ctx
                    ):
                        yield item
            offset += len(items)
            if not items or offset >= total or all_older:
                return
            yield ckpt.update("wall_offset", target, offset)

    async def _search(
        self,
        q: str,
        start: datetime,
        end: datetime,
        want_posts: bool,
        want_comments: bool,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        target = f"queries:{q}"
        if ckpt.get("search_done", q):
            return
        start_from: str | None = ckpt.get("search_from", q)
        lo, hi = start.timestamp(), end.timestamp()
        while True:
            params: dict[str, Any] = {
                "q": q,
                "start_time": int(lo),
                "end_time": int(hi),
                "count": self._page("newsfeed.search", NEWSFEED_DEFAULT_COUNT),
            }
            if start_from:
                params["start_from"] = start_from
            try:
                page = await self._call("newsfeed.search", params)
            except VKAPIError as exc:
                self._target_gap(ctx, target, exc)
                raise _TargetDone from exc
            for post in (page or {}).get("items") or []:
                ts = post.get("date")
                if ts is not None and lo <= ts <= hi:
                    async for item in self._emit_post(
                        post, want_posts, want_comments, start, end, ckpt, ctx
                    ):
                        yield item
            start_from = (page or {}).get("next_from")
            if not start_from or not (page or {}).get("items"):
                break
            yield ckpt.update("search_from", q, start_from)
        yield ckpt.update("search_done", q, True)

    async def _emit_post(
        self,
        post: dict[str, Any],
        want_posts: bool,
        want_comments: bool,
        start: datetime,
        end: datetime,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        pkey = f"{post.get('owner_id')}_{post.get('id')}"
        # Checkpoints commit after each batch is written, so also remember posts handled in
        # this run (a post found on a wall and again by search must not be fetched twice).
        if pkey in self._handled or ckpt.get("post_done", pkey):
            return
        self._handled.add(pkey)
        if want_posts:
            yield self._post_record(post)
        if want_comments and (_count(post.get("comments")) or 0) > 0:
            async for c in self._comments(post, start, end, ckpt, ctx):
                yield c
        yield ckpt.update("post_done", pkey, True)

    async def _comments(
        self,
        post: dict[str, Any],
        start: datetime,
        end: datetime,
        ckpt: Checkpoints,
        ctx: RunContext,
    ) -> AsyncIterator[Record | CursorUpdate]:
        owner_id, post_id = post.get("owner_id"), post.get("id")
        pkey = f"{owner_id}_{post_id}"
        offset = int(ckpt.get("comments_offset", pkey, 0))
        size = self._page("wall.getComments", 100)
        lo, hi = start.timestamp(), end.timestamp()
        while True:
            try:
                page = await self._call(
                    "wall.getComments",
                    {
                        "owner_id": owner_id,
                        "post_id": post_id,
                        "offset": offset,
                        "count": size,
                        "sort": "asc",
                        "need_likes": 1,
                        "preview_length": 0,
                        "thread_items_count": THREAD_INLINE,
                    },
                )
            except VKAPIError as exc:
                self._target_gap(ctx, f"post:{pkey}", exc)
                return
            items = (page or {}).get("items") or []
            total = int((page or {}).get("current_level_count") or (page or {}).get("count") or 0)
            past_end = False
            for c in items:
                ts = c.get("date")
                if ts is None:
                    continue
                if ts > hi:
                    past_end = True  # ascending order: everything after is also outside
                    continue  # replies come after their parent, so they are outside too
                if lo <= ts and not c.get("deleted"):
                    yield self._comment_record(c, owner_id, post_id)
                # Replies can fall in the window even when the parent does not, and a
                # deleted parent can still have live replies.
                async for reply in self._replies(c, owner_id, post_id, lo, hi, ctx):
                    yield reply
            offset += len(items)
            if not items or offset >= total or past_end:
                return
            yield ckpt.update("comments_offset", pkey, offset)

    async def _replies(
        self,
        parent: dict[str, Any],
        owner_id: Any,
        post_id: Any,
        lo: float,
        hi: float,
        ctx: RunContext,
    ) -> AsyncIterator[Record]:
        """Replies in a comment's thread: the inline first page, then wall.getComments with
        comment_id for the rest (ascending, so paging stops past the window)."""
        thread = parent.get("thread") or {}
        total = int(thread.get("count") or 0)
        if not total:
            return
        seen: set[Any] = set()
        inline = thread.get("items") or []
        for r in inline:
            seen.add(r.get("id"))
            ts = r.get("date")
            if ts is not None and lo <= ts <= hi and not r.get("deleted"):
                yield self._comment_record(r, owner_id, post_id)
        if len(inline) >= total:
            return
        offset, size = 0, self._page("wall.getComments", 100)
        while True:
            try:
                page = await self._call(
                    "wall.getComments",
                    {
                        "owner_id": owner_id,
                        "post_id": post_id,
                        "comment_id": parent.get("id"),
                        "offset": offset,
                        "count": size,
                        "sort": "asc",
                        "need_likes": 1,
                        "preview_length": 0,
                    },
                )
            except VKAPIError as exc:
                self._target_gap(ctx, f"thread:{owner_id}_{parent.get('id')}", exc)
                return
            items = (page or {}).get("items") or []
            for r in items:
                ts = r.get("date")
                if ts is not None and ts > hi:
                    return
                if r.get("id") in seen:
                    continue
                seen.add(r.get("id"))
                if ts is not None and lo <= ts and not r.get("deleted"):
                    yield self._comment_record(r, owner_id, post_id)
            offset += len(items)
            if not items or offset >= int((page or {}).get("count") or 0):
                return

    # --------------------------------------------------------------- records
    @staticmethod
    def _post_record(post: dict[str, Any]) -> Record:
        owner_id, post_id = post.get("owner_id"), post.get("id")
        copy = (post.get("copy_history") or [None])[0]
        repost_of = f"{copy.get('owner_id')}_{copy.get('id')}" if isinstance(copy, dict) else None
        return {
            TYPE_KEY: "post",
            KEY_KEY: f"vk:post:{owner_id}_{post_id}",
            COLLECTED_AT_KEY: utcnow(),
            "post_id": int(post_id) if post_id is not None else None,
            "owner_id": _sid(owner_id),
            "from_id": _sid(post.get("from_id")),
            "signer_id": _sid(post.get("signer_id")),
            "date": _ts(post.get("date")),
            "text": post.get("text"),
            "post_type": post.get("post_type"),
            "comments_count": _count(post.get("comments")),
            "likes_count": _count(post.get("likes")),
            "reposts_count": _count(post.get("reposts")),
            "views_count": _count(post.get("views")),
            "is_pinned": bool(post.get("is_pinned")),
            "marked_as_ads": bool(post.get("marked_as_ads")),
            "repost_of": repost_of,
            "attachment_types": _attachment_types(post),
        }

    @staticmethod
    def _comment_record(c: dict[str, Any], owner_id: Any, post_id: Any) -> Record:
        return {
            TYPE_KEY: "comment",
            KEY_KEY: f"vk:comment:{owner_id}_{c.get('id')}",
            COLLECTED_AT_KEY: utcnow(),
            "comment_id": int(c["id"]),
            "post_id": int(post_id) if post_id is not None else None,
            "owner_id": _sid(owner_id),
            "from_id": _sid(c.get("from_id")),
            "date": _ts(c.get("date")),
            "text": c.get("text"),
            "reply_to_user": _sid(c.get("reply_to_user")),
            "reply_to_comment": c.get("reply_to_comment"),
            "likes_count": _count(c.get("likes")),
            "thread_count": _count(c.get("thread")),
            "attachment_types": _attachment_types(c),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Check which stored posts/comments still exist (for deletion handling).

        Posts: wall.getById in batches of 100 (deleted/hidden posts are absent from the
        response). Comments: wall.getComment per comment; that method needs a user token with
        the exceptional `wall` right, so if the token cannot check (any error other than a
        definite not-found/deleted answer) the comment is kept, never deleted on uncertainty.
        """
        alive: set[str] = set()
        posts = [k for k in keys if k.split(":", 2)[1] == "post"]
        comments = [k for k in keys if k.split(":", 2)[1] == "comment"]
        for i in range(0, len(posts), 100):
            chunk = posts[i : i + 100]
            ids = [k.split(":", 2)[2] for k in chunk]
            try:
                resp = await self._call("wall.getById", {"posts": ",".join(ids)})
            except (VKAPIError, VKMethodLimit, VKAuthError):
                alive.update(chunk)
                continue
            items = resp.get("items", []) if isinstance(resp, dict) else (resp or [])
            found = {f"{p.get('owner_id')}_{p.get('id')}" for p in items}
            alive.update(k for k, ident in zip(chunk, ids, strict=True) if ident in found)
        for k in comments:
            owner, cid = k.split(":", 2)[2].split("_", 1)
            try:
                resp = await self._call("wall.getComment", {"owner_id": owner, "comment_id": cid})
            except VKAPIError as exc:
                if exc.code not in (18, 100, 104):
                    alive.add(k)
                continue
            except (VKMethodLimit, VKAuthError):
                alive.add(k)
                continue
            items = resp.get("items", []) if isinstance(resp, dict) else []
            if any(str(c.get("id")) == cid and not c.get("deleted") for c in items):
                alive.add(k)
        return alive


def _attachment_types(item: dict[str, Any]) -> list[str] | None:
    """Attachment kinds only (photo, sticker, video...): never URLs, ids or media."""
    kinds = sorted({a["type"] for a in item.get("attachments") or [] if a.get("type")})
    return kinds or None
