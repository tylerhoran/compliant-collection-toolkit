"""Bluesky collector: AT Protocol XRPC (app.bsky.*) via the account's PDS.

- Targets: `queries` (app.bsky.feed.searchPosts, since/until from the window, sort=latest) and
  `actors` (handles or DIDs; app.bsky.feed.getAuthorFeed with filter=posts_with_replies,
  filtered client-side to the window). Reposts in author feeds (reason
  app.bsky.feed.defs#reasonRepost) become records flagged `is_repost`, keyed separately from the
  original post, with the reposting account in `reposted_by_*` and the original author in
  `author_*`; their window time is the repost time. Pinned posts (reasonPin) are skipped, since
  the same post also appears at its own position.
- Links: `urls` from link facets (app.bsky.richtext.facet#link) and external embeds
  (app.bsky.embed.external, also inside recordWithMedia), normalized and de-duplicated.
- Quotes: `quote_uri` plus the quoted author's DID and handle from the embed view.
- Replies: the parent and root authors' DIDs, read from the AT-URIs (no extra calls).
- Named accounts (spec privacy.named_accounts.bluesky): listed handles and DIDs are resolved to
  each other once at collection start (app.bsky.actor.getProfiles), and handle/DID pairs seen in
  responses are learned too, so fields carrying only a DID still match.
- Authenticates with an app password (com.atproto.server.createSession). An unauthenticated
  searchPosts on public.api.bsky.app is refused (403), so every read goes through the PDS with
  the documented `atproto-proxy` header for the Bluesky AppView. Tokens travel only in the
  Authorization header; the password only in the createSession JSON body. Nothing is logged.
- createSession calls are charged to a persistent daily ledger bucket from the rules file;
  request pacing uses a TokenBucket at limits.requests_per_second. HTTP 429 honors Retry-After /
  RateLimit-Reset with bounded retries; giving up records a gap and the next run resumes from
  checkpoints.
- Never downloads images, video, or other blobs; only the embed type is recorded.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta
from typing import Any, ClassVar

import httpx

from cct.collectors.base import (
    CollectorEnv,
    CollectorUnavailable,
    iso,
    parse_ts,
    unique_urls,
    utcnow,
    window_bounds,
)
from cct.core.named import named_set, normalize_value
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket, account_fingerprint

DEFAULT_SERVICE = "https://bsky.social"
# Bluesky's public AppView serves public reads without an account. Search is not served there
# (it returns 403 without auth, verified 2026-12-20), so query targets need a login.
PUBLIC_APPVIEW = "https://public.api.bsky.app"
HANDLE_ENV = "CCT_BLUESKY_HANDLE"
APP_PASSWORD_ENV = "CCT_BLUESKY_APP_PASSWORD"
SERVICE_ENV = "CCT_BLUESKY_SERVICE"
APPVIEW_PROXY = "did:web:api.bsky.app#bsky_appview"
CREATE_SESSION = "com.atproto.server.createSession"
REFRESH_SESSION = "com.atproto.server.refreshSession"
SEARCH = "app.bsky.feed.searchPosts"
AUTHOR_FEED = "app.bsky.feed.getAuthorFeed"
GET_POSTS = "app.bsky.feed.getPosts"
GET_PROFILES = "app.bsky.actor.getProfiles"
REPOST_REASON = "app.bsky.feed.defs#reasonRepost"
REPOST_MARK = "#repost:"

# httpx logs request lines at INFO; keep them quiet so nothing request-related is echoed.
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cct.collectors.bluesky")


class BlueskyAPIError(Exception):
    def __init__(self, status: int, error: str, message: str) -> None:
        super().__init__(f"Bluesky API {status} {error}: {message}")
        self.status = status
        self.error = error
        self.message = message


class BlueskyAuthError(BlueskyAPIError):
    pass


class RateLimited(Exception):
    """A 429 whose wait exceeds the configured maximum, or retries were exhausted."""


class _TargetDone(Exception):
    pass


def _int(v: Any) -> int | None:
    return int(v) if v is not None else None


def _ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return parse_ts(value)
    except ValueError:
        return None


class BlueskyCollector:
    platform: ClassVar[str] = "bluesky"
    name: ClassVar[str] = "bluesky"
    display_name: ClassVar[str] = "Bluesky"
    api_name: ClassVar[str] = "Bluesky AT Protocol XRPC API (app.bsky)"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "atproto-xrpc-app.bsky"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": {
            "uri": "string",
            "cid": "string",
            "author_did": "string",
            "author_handle": "string",
            "text": "string",
            "created_at": "timestamp",
            "indexed_at": "timestamp",
            "reply_count": "int",
            "repost_count": "int",
            "like_count": "int",
            "quote_count": "int",
            "langs": "string_list",
            "reply_parent_uri": "string",
            "reply_root_uri": "string",
            "quote_uri": "string",
            "embed_type": "string",
            "hashtags": "string_list",
            "urls": "string_list",
            "quote_author_did": "string",
            "quote_author_handle": "string",
            "reply_parent_author_did": "string",
            "reply_root_author_did": "string",
            "is_repost": "bool",
            "reposted_by_did": "string",
            "reposted_by_handle": "string",
            "reposted_at": "timestamp",
        }
    }

    def __init__(
        self,
        handle: str,
        app_password: str,
        ledger: QuotaLedger | None,
        *,
        service: str = DEFAULT_SERVICE,
        client: httpx.AsyncClient | None = None,
        requests_per_second: float | None = None,
        page_sizes: dict[str, int] | None = None,
        max_retries: int = 3,
        retry_sleep: float = 1.0,
        max_rate_wait: float = 300.0,
        sleep: Callable[[float], Any] = asyncio.sleep,
        clock: Callable[[], float] = time.time,
        public: bool = False,
    ) -> None:
        if not public and (not handle or not app_password):
            raise CollectorUnavailable(f"{HANDLE_ENV} and {APP_PASSWORD_ENV} must be set")
        self.public = public
        self._client = client or httpx.AsyncClient(timeout=30.0)
        self._owns_client = client is None
        self._identifier = handle
        self._password = app_password
        self.service = service.rstrip("/")
        self.pds = self.service
        self.ledger = ledger
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_sizes = page_sizes or {}
        self.max_retries = max_retries
        self.retry_sleep = retry_sleep
        self.max_rate_wait = max_rate_wait
        self._sleep = sleep
        self._clock = clock
        self._access: str | None = None
        self._refresh: str | None = None
        # Named accounts for this run (normalized) and the ctx that receives learned aliases.
        self._named: frozenset[str] = frozenset()
        self._ctx: RunContext | None = None
        self._named_resolved = False

    @classmethod
    def from_env(cls, ledger_factory: Any, **kw: Any) -> BlueskyCollector:
        handle = os.environ.get(HANDLE_ENV, "")
        password = os.environ.get(APP_PASSWORD_ENV, "")
        if not handle and not password:
            # Public mode: author feeds and deletion checks via the public AppView, no login.
            log.info("bluesky: no credentials set; using the public AppView (no search)")
            return cls("", "", None, public=True, **kw)
        if not handle or not password:
            raise CollectorUnavailable(f"{HANDLE_ENV} and {APP_PASSWORD_ENV} must both be set")
        service = os.environ.get(SERVICE_ENV) or DEFAULT_SERVICE
        if not service.startswith("https://"):
            raise CollectorUnavailable(f"{SERVICE_ENV} must be an https:// URL")
        return cls(
            handle,
            password,
            ledger_factory(account_fingerprint(handle.lower())),
            service=service,
            **kw,
        )

    @classmethod
    async def create(cls, env: CollectorEnv) -> BlueskyCollector:
        return cls.from_env(
            env.ledger,
            requests_per_second=env.limits.requests_per_second,
            page_sizes=env.limits.page_sizes,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    # ------------------------------------------------------------------ HTTP
    async def _send(
        self,
        method: str,
        nsid: str,
        *,
        base: str,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        token: str | None = None,
        proxy: bool = False,
    ) -> dict[str, Any]:
        """One XRPC call with pacing, 429 handling and bounded retries on 5xx."""
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if proxy:
            headers["atproto-proxy"] = APPVIEW_PROXY
        for attempt in range(self.max_retries + 1):
            if self.bucket:
                await self.bucket.acquire()
            resp = await self._client.request(
                method, f"{base}/xrpc/{nsid}", params=params, json=json, headers=headers
            )
            if resp.status_code < 400:
                data: dict[str, Any] = resp.json()
                return data
            if resp.status_code == 429:
                wait = self._retry_after(resp)
                if wait > self.max_rate_wait or attempt >= self.max_retries:
                    raise RateLimited(f"{nsid}: HTTP 429; server asked to wait {wait:.0f}s")
                log.warning("bluesky rate limited on %s; waiting %.0fs", nsid, wait)
                await self._sleep(wait)
                continue
            if resp.status_code >= 500 and attempt < self.max_retries:
                await self._sleep(self.retry_sleep * 2**attempt)
                continue
            error, message = _error_body(resp)
            raise BlueskyAPIError(resp.status_code, error, message)
        raise AssertionError("unreachable")

    def _retry_after(self, resp: httpx.Response) -> float:
        ra = resp.headers.get("retry-after")
        if ra:
            try:
                return max(0.0, float(ra))
            except ValueError:
                pass
        reset = resp.headers.get("ratelimit-reset")
        if reset:
            try:
                return max(0.0, float(reset) - self._clock())
            except ValueError:
                pass
        return self.retry_sleep

    async def _login(self) -> None:
        if self.ledger is not None:
            self.ledger.spend(CREATE_SESSION)
        try:
            data = await self._send(
                "POST",
                CREATE_SESSION,
                base=self.service,
                json={"identifier": self._identifier, "password": self._password},
            )
        except BlueskyAPIError as exc:
            raise BlueskyAuthError(exc.status, exc.error, exc.message) from None
        self._set_session(data)

    async def _refresh_session(self) -> bool:
        if not self._refresh:
            return False
        try:
            data = await self._send("POST", REFRESH_SESSION, base=self.pds, token=self._refresh)
        except BlueskyAPIError:
            return False
        self._set_session(data)
        return True

    def _set_session(self, data: dict[str, Any]) -> None:
        self._access = data["accessJwt"]
        self._refresh = data.get("refreshJwt")
        pds = _pds_endpoint(data.get("didDoc"))
        if pds:
            self.pds = pds

    async def _get(self, nsid: str, params: dict[str, Any]) -> dict[str, Any]:
        """Authenticated app.bsky.* read via the PDS, refreshing an expired session once.

        In public mode, reads go to the public AppView without credentials.
        """
        if self.public:
            return await self._send("GET", nsid, base=PUBLIC_APPVIEW, params=params)
        if self._access is None:
            await self._login()
        try:
            return await self._send(
                "GET", nsid, base=self.pds, params=params, token=self._access, proxy=True
            )
        except BlueskyAPIError as exc:
            if exc.error not in {"ExpiredToken", "InvalidToken"} and exc.status != 401:
                raise
        if not await self._refresh_session():
            await self._login()
        return await self._send(
            "GET", nsid, base=self.pds, params=params, token=self._access, proxy=True
        )

    def _page(self, nsid: str, default: int) -> int:
        return self.page_sizes.get(nsid, default)

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        if "post" not in source.fields_by_type(ctx.rules.default_record_type):
            return
        start, end = window_bounds(source.window.start, source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)
        self._ctx = ctx
        listed = ctx.spec.privacy.named_accounts.accounts.get(self.platform, [])
        self._named = named_set(self.platform, listed)

        pending: list[str] = [f"query:{q}" for q in source.targets.get("queries", [])]
        pending += [f"actor:{a}" for a in source.targets.get("actors", [])]
        try:
            if self._named and not self._named_resolved:
                self._named_resolved = True
                await self._resolve_named(ctx, listed)
            while pending:
                kind, ident = pending[0].split(":", 1)
                try:
                    if kind == "query" and self.public:
                        ctx.add_gap(
                            Gap(
                                platform=self.platform,
                                target=ident,
                                reason="requires_login",
                                detail="searchPosts is not served without an account; set "
                                f"{HANDLE_ENV} and {APP_PASSWORD_ENV} to collect query targets",
                            )
                        )
                    elif kind == "query":
                        async for item in self._search(ident, start, end, ckpt, ctx):
                            yield item
                    else:
                        async for item in self._author_feed(ident, start, end, ckpt, ctx):
                            yield item
                except _TargetDone:
                    pass
                pending.pop(0)
        except QuotaExhausted as exc:
            self._gap_all(ctx, pending, "quota_exhausted", f"{exc}; rerun after the daily reset")
        except RateLimited as exc:
            self._gap_all(ctx, pending, "rate_limited", f"{exc}; rerun to resume from checkpoints")
        except BlueskyAuthError as exc:
            self._gap_all(ctx, pending, "auth_failed", str(exc))

    async def _resolve_named(self, ctx: RunContext, listed: list[str]) -> None:
        """Map listed handles to DIDs and listed DIDs to handles (one getProfiles per 25)."""
        actors = [a.strip().lstrip("@") for a in listed]
        for i in range(0, len(actors), 25):
            try:
                data = await self._get(GET_PROFILES, {"actors": actors[i : i + 25]})
            except BlueskyAPIError as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=", ".join(actors[i : i + 25]),
                        reason="named_account_unresolved",
                        detail=str(exc),
                    )
                )
                continue
            for prof in data.get("profiles") or []:
                self._learn(prof)

    def _learn(self, actor: Any) -> None:
        """If a handle/DID pair belongs to a named account, its other half is named too.

        Pairs come from AppView views, whose handles are verified (an unverified handle is shown
        as "handle.invalid" and never learned)."""
        if not self._named or self._ctx is None or not isinstance(actor, dict):
            return
        did = normalize_value(self.platform, actor.get("did"))
        handle = normalize_value(self.platform, actor.get("handle"))
        if not did or not handle or handle == "handle.invalid":
            return
        if did in self._named or handle in self._named:
            self._ctx.named_aliases.update({did, handle})

    def _gap_all(self, ctx: RunContext, pending: list[str], reason: str, detail: str) -> None:
        ctx.add_gap(
            Gap(platform=self.platform, target=", ".join(pending), reason=reason, detail=detail)
        )

    async def _search(
        self, query: str, start: datetime, end: datetime, ckpt: Checkpoints, ctx: RunContext
    ) -> AsyncIterator[Record | CursorUpdate]:
        if ckpt.get("query_done", query):
            return
        cursor: str | None = ckpt.get("search_cursor", query)
        resumed = cursor is not None
        # `until` is exclusive; the window end date is inclusive.
        until = datetime.combine(end.date() + timedelta(days=1), datetime.min.time(), end.tzinfo)
        seen = 0
        hits_total: int | None = None
        while True:
            params: dict[str, Any] = {
                "q": query,
                "sort": "latest",
                "since": iso(start),
                "until": iso(until),
                "limit": self._page(SEARCH, 100),
            }
            if cursor:
                params["cursor"] = cursor
            try:
                page = await self._get(SEARCH, params)
            except BlueskyAuthError:
                raise
            except BlueskyAPIError as exc:
                ctx.add_gap(
                    Gap(platform=self.platform, target=query, reason="api_error", detail=str(exc))
                )
                raise _TargetDone from exc
            if hits_total is None:
                hits_total = _int(page.get("hitsTotal"))
            posts = page.get("posts") or []
            seen += len(posts)
            for post in posts:
                rec = self._post_record(post)
                self._learn_post(post)
                if _in_window(rec, start, end):
                    yield rec
            cursor = page.get("cursor")
            if not cursor or not posts:
                break
            yield ckpt.update("search_cursor", query, cursor)
        if not resumed and hits_total is not None and seen < hits_total:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=query,
                    reason="search_results_truncated",
                    detail=f"search returned {seen} of hitsTotal={hits_total} (hitsTotal may be "
                    "approximate; searchPosts pagination may not reach every hit)",
                    start=iso(start),
                    end=iso(end),
                )
            )
        yield ckpt.update("query_done", query, True)

    async def _author_feed(
        self, actor: str, start: datetime, end: datetime, ckpt: Checkpoints, ctx: RunContext
    ) -> AsyncIterator[Record | CursorUpdate]:
        actor = actor.lstrip("@")
        if ckpt.get("actor_done", actor):
            return
        cursor: str | None = ckpt.get("author_cursor", actor)
        while True:
            params: dict[str, Any] = {
                "actor": actor,
                "filter": "posts_with_replies",
                "limit": self._page(AUTHOR_FEED, 100),
            }
            if cursor:
                params["cursor"] = cursor
            try:
                page = await self._get(AUTHOR_FEED, params)
            except BlueskyAuthError:
                raise
            except BlueskyAPIError as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=actor,
                        reason=_actor_error_reason(exc),
                        detail=str(exc),
                    )
                )
                raise _TargetDone from exc
            feed = page.get("feed") or []
            all_older = bool(feed)
            for item in feed:
                reason = item.get("reason") or {}
                if reason and reason.get("$type") != REPOST_REASON:
                    continue  # pinned post: it also appears at its own position
                post = item.get("post") or {}
                rec = self._post_record(post, reason or None)
                self._learn_post(post)
                self._learn(reason.get("by"))
                ts = _record_ts(rec)
                if ts is not None and ts >= start:
                    all_older = False
                if _in_window(rec, start, end):
                    yield rec
            cursor = page.get("cursor")
            # Author feeds are newest-first; stop once a whole page predates the window.
            if not cursor or not feed or all_older:
                break
            yield ckpt.update("author_cursor", actor, cursor)
        yield ckpt.update("actor_done", actor, True)

    def _learn_post(self, post: dict[str, Any]) -> None:
        self._learn(post.get("author"))
        self._learn(_quoted_view(post.get("embed") or {}).get("author"))

    # --------------------------------------------------------------- records
    @staticmethod
    def _post_record(post: dict[str, Any], repost: dict[str, Any] | None = None) -> Record:
        record = post.get("record") or {}
        author = post.get("author") or {}
        reply = record.get("reply") or {}
        embed = record.get("embed") or {}
        created = _ts(record.get("createdAt"))
        indexed = _ts(post.get("indexedAt"))
        langs = record.get("langs")
        quote_uri = _quote_uri(embed)
        quoted = _quoted_view(post.get("embed") or {})
        quoted_author = quoted.get("author") or {} if quoted.get("uri") == quote_uri else {}
        parent_uri = (reply.get("parent") or {}).get("uri")
        root_uri = (reply.get("root") or {}).get("uri")
        by = (repost or {}).get("by") or {}
        key = f"bluesky:post:{post.get('uri')}"
        if repost is not None:
            # Separate from the original post's key (both may be collected); the deletion check
            # looks up the original post.
            key += f"{REPOST_MARK}{by.get('did')}"
        return {
            TYPE_KEY: "post",
            KEY_KEY: key,
            COLLECTED_AT_KEY: utcnow(),
            "uri": post.get("uri"),
            "cid": post.get("cid"),
            "author_did": author.get("did"),
            "author_handle": author.get("handle"),
            "text": record.get("text"),
            "created_at": iso(created),
            "indexed_at": iso(indexed),
            "reply_count": _int(post.get("replyCount")),
            "repost_count": _int(post.get("repostCount")),
            "like_count": _int(post.get("likeCount")),
            "quote_count": _int(post.get("quoteCount")),
            "langs": list(langs) if isinstance(langs, list) else None,
            "reply_parent_uri": (reply.get("parent") or {}).get("uri"),
            "reply_root_uri": (reply.get("root") or {}).get("uri"),
            "quote_uri": quote_uri,
            "embed_type": embed.get("$type"),
            "hashtags": _hashtags(record),
            "urls": _urls(record),
            "quote_author_did": quoted_author.get("did") or _uri_did(quote_uri),
            "quote_author_handle": quoted_author.get("handle"),
            "reply_parent_author_did": _uri_did(parent_uri),
            "reply_root_author_did": _uri_did(root_uri),
            "is_repost": repost is not None,
            "reposted_by_did": by.get("did"),
            "reposted_by_handle": by.get("handle"),
            "reposted_at": iso(_ts((repost or {}).get("indexedAt"))),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        """Check which stored posts are still served (app.bsky.feed.getPosts, 25 URIs per call).

        A post is reported missing if it was deleted, its account was deleted, deactivated or
        taken down, or it is otherwise no longer served by the AppView to this account.
        """
        by_uri: dict[str, list[str]] = {}
        for k in keys:
            if k.startswith("bluesky:post:"):
                uri = k.split(":", 2)[2].split(REPOST_MARK, 1)[0]
                by_uri.setdefault(uri, []).append(k)
        uris = list(by_uri)
        size = min(self._page(GET_POSTS, 25), 25)
        alive: set[str] = set()
        for i in range(0, len(uris), size):
            chunk = uris[i : i + size]
            data = await self._get(GET_POSTS, {"uris": chunk})
            for p in data.get("posts") or []:
                # A repost record lives as long as the original post is served (whether the
                # repost itself was undone is not checked).
                alive.update(by_uri.get(p["uri"], []))
        return alive


# ---------------------------------------------------------------------------
# helpers


def _record_ts(rec: Record) -> datetime | None:
    """When the record entered the feed: the repost time for reposts, else creation time."""
    if rec.get("is_repost"):
        return _ts(rec.get("reposted_at"))
    return _ts(rec.get("created_at")) or _ts(rec.get("indexed_at"))


def _in_window(rec: Record, start: datetime, end: datetime) -> bool:
    ts = _record_ts(rec)
    return ts is not None and start <= ts <= end


def _uri_did(uri: Any) -> str | None:
    """The author DID embedded in an AT-URI (at://did:.../collection/rkey)."""
    if not isinstance(uri, str) or not uri.startswith("at://did:"):
        return None
    return uri.removeprefix("at://").split("/", 1)[0] or None


def _quoted_view(embed_view: dict[str, Any]) -> dict[str, Any]:
    """The quoted post's view (app.bsky.embed.record#viewRecord) from a post view's embed."""
    etype = embed_view.get("$type")
    if etype == "app.bsky.embed.record#view":
        rec = embed_view.get("record") or {}
    elif etype == "app.bsky.embed.recordWithMedia#view":
        rec = (embed_view.get("record") or {}).get("record") or {}
    else:
        return {}
    return rec if rec.get("$type") == "app.bsky.embed.record#viewRecord" else {}


def _urls(record: dict[str, Any]) -> list[str] | None:
    """Links from link facets and external embeds (also inside recordWithMedia)."""
    raws: list[str | None] = []
    for facet in record.get("facets") or []:
        for feat in facet.get("features") or []:
            if feat.get("$type") == "app.bsky.richtext.facet#link":
                raws.append(feat.get("uri"))
    embed = record.get("embed") or {}
    if embed.get("$type") == "app.bsky.embed.recordWithMedia":
        embed = embed.get("media") or {}
    if embed.get("$type") == "app.bsky.embed.external":
        raws.append((embed.get("external") or {}).get("uri"))
    return unique_urls(raws)


def _quote_uri(embed: dict[str, Any]) -> str | None:
    etype = embed.get("$type")
    if etype == "app.bsky.embed.record":
        uri = (embed.get("record") or {}).get("uri")
    elif etype == "app.bsky.embed.recordWithMedia":
        uri = ((embed.get("record") or {}).get("record") or {}).get("uri")
    else:
        return None
    # Only quotes of posts; embedded feeds, lists, or starter packs are not quotes.
    return uri if isinstance(uri, str) and "/app.bsky.feed.post/" in uri else None


def _hashtags(record: dict[str, Any]) -> list[str] | None:
    tags: list[str] = []
    for facet in record.get("facets") or []:
        for feat in facet.get("features") or []:
            if feat.get("$type") == "app.bsky.richtext.facet#tag" and feat.get("tag"):
                tags.append(str(feat["tag"]))
    tags += [str(t) for t in record.get("tags") or [] if t]
    out = list(dict.fromkeys(tags))
    return out or None


def _pds_endpoint(did_doc: Any) -> str | None:
    if not isinstance(did_doc, dict):
        return None
    for svc in did_doc.get("service") or []:
        if str(svc.get("id", "")).endswith("#atproto_pds"):
            ep = svc.get("serviceEndpoint")
            if isinstance(ep, str) and ep.startswith("https://"):
                return ep.rstrip("/")
    return None


def _actor_error_reason(exc: BlueskyAPIError) -> str:
    if exc.error in {"BlockedActor", "BlockedByActor"}:
        return "actor_blocked"
    if "not found" in exc.message.lower() or exc.error in {"ActorNotFound", "NotFound"}:
        return "actor_not_found"
    return "api_error"


def _error_body(resp: httpx.Response) -> tuple[str, str]:
    try:
        body = resp.json()
        return str(body.get("error", "unknown")), str(body.get("message", ""))[:300]
    except ValueError:
        return "unknown", resp.text[:300]
