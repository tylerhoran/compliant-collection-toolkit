"""Telegram channel-history collector (MTProto user API via Telethon).

- Uses user sessions, never the Bot API (bots cannot call messages.getHistory).
- FloodWait-aware: a FLOOD_WAIT_X error benches that session for X seconds; the pool rotates
  to another session or sleeps until one is free. Waits beyond `max_flood_wait` end the target
  with a recorded gap rather than hammering the API.
- Resumes from (channel, last_message_id) checkpoints.
- Records message-id gaps (deleted or service messages) in the manifest.
- Links: `urls` from URL / text-URL message entities and the link-preview (webpage) media,
  normalized and de-duplicated.
- Forwards: kind of the original sender (channel, user, chat or hidden), its identifier, the
  original post id and date. A channel is identified by its @username when Telethon already holds
  the channel entity (it arrives with the history page, or was resolved before), else by its
  marked id `-100<id>`. Users are identified by numeric id only, hidden senders by their forward
  name; both are always pseudonymized (the rules never mark them nameable in a way that matches).
- Named accounts (spec privacy.named_accounts.telegram): listed @usernames are resolved to
  channel ids once at collection start (FloodWait-aware, cached), so forwards that carry only a
  channel id still match.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime
from pathlib import Path
from typing import Any, ClassVar, Protocol

from cct.collectors.base import (
    CollectorEnv,
    CollectorUnavailable,
    iso,
    parse_ts,
    unique_urls,
    utcnow,
    window_bounds,
)
from cct.core.named import normalize_listed
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints
from cct.stages.ratelimit import TokenBucket

API_ID_ENV = "CCT_TELEGRAM_API_ID"
API_HASH_ENV = "CCT_TELEGRAM_API_HASH"
SESSIONS_ENV = "CCT_TELEGRAM_SESSIONS"
SESSION_DIR = Path.home() / ".cct" / "telegram"


class TelegramClientLike(Protocol):
    """The subset of telethon.TelegramClient the collector uses (eases recorded tests)."""

    async def get_entity(self, entity: Any) -> Any: ...
    def iter_messages(self, entity: Any, **kwargs: Any) -> AsyncIterator[Any]: ...
    async def get_messages(self, entity: Any, **kwargs: Any) -> Any: ...


class GiveUp(Exception):
    pass


class SessionPool:
    """Round-robin over sessions, benching any that hit FLOOD_WAIT."""

    def __init__(
        self,
        clients: list[TelegramClientLike],
        max_flood_wait: float = 900,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        if not clients:
            raise CollectorUnavailable("no Telegram sessions configured")
        self.clients = clients
        self.available_at = [0.0] * len(clients)
        self.max_flood_wait = max_flood_wait
        self._clock = clock
        self._sleep = sleep
        self._next = 0
        self.flood_waits: list[float] = []

    async def acquire(self) -> int:
        while True:
            now = self._clock()
            n = len(self.clients)
            for off in range(n):
                i = (self._next + off) % n
                if self.available_at[i] <= now:
                    self._next = (i + 1) % n
                    return i
            wait = min(self.available_at) - now
            if wait > self.max_flood_wait:
                raise GiveUp(f"all sessions flood-waited; shortest wait {wait:.0f}s")
            await self._sleep(wait)

    def bench(self, index: int, seconds: float) -> None:
        self.flood_waits.append(seconds)
        self.available_at[index] = self._clock() + seconds


def _flood_seconds(exc: BaseException) -> int | None:
    try:
        from telethon.errors import FloodWaitError
    except ImportError:  # pragma: no cover
        return None
    if isinstance(exc, FloodWaitError):
        return int(exc.seconds)
    return None


def _peer_id(peer: Any) -> str | None:
    if peer is None:
        return None
    for attr in ("user_id", "channel_id", "chat_id"):
        v = getattr(peer, attr, None)
        if v is not None:
            return str(v)
    return None


def _is_service(msg: Any) -> bool:
    return type(msg).__name__ == "MessageService"


def _username(entity: Any) -> str | None:
    """A channel's public username (newer layers may list several under `usernames`)."""
    name = getattr(entity, "username", None)
    if name:
        return str(name)
    for u in getattr(entity, "usernames", None) or []:
        if getattr(u, "active", False) and getattr(u, "username", None):
            return str(u.username)
    return None


def _message_urls(msg: Any) -> list[str] | None:
    """Links from URL and text-URL entities and from the link preview (webpage) media."""
    from telethon.tl.types import MessageEntityTextUrl, MessageEntityUrl

    raws: list[str | None] = []
    if getattr(msg, "entities", None) and getattr(msg, "message", None):
        try:
            pairs = msg.get_entities_text(cls=(MessageEntityUrl, MessageEntityTextUrl))
        except Exception:  # malformed offsets: skip entities rather than fail the message
            pairs = []
        for ent, text in pairs:
            raws.append(ent.url if isinstance(ent, MessageEntityTextUrl) else text)
    media = getattr(msg, "media", None)
    page = getattr(media, "webpage", None) if media is not None else None
    if page is not None:
        raws.append(getattr(page, "url", None))
    return unique_urls(raws)


class TelegramCollector:
    platform: ClassVar[str] = "telegram"
    name: ClassVar[str] = "telegram"
    display_name: ClassVar[str] = "Telegram"
    api_name: ClassVar[str] = "Telegram MTProto API (Telethon)"
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "mtproto-telethon"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "message": {
            "message_id": "int",
            "channel_id": "int",
            "channel_username": "string",
            "date": "timestamp",
            "edit_date": "timestamp",
            "text": "string",
            "views": "int",
            "forwards": "int",
            "replies_count": "int",
            "author_id": "string",
            "author_signature": "string",
            "reply_to_message_id": "int",
            "fwd_from_id": "string",
            "is_forward": "bool",
            "fwd_from_kind": "string",
            "fwd_from_source": "string",
            "fwd_from_post_id": "int",
            "fwd_from_date": "timestamp",
            "urls": "string_list",
            "media_type": "string",
            "grouped_id": "int",
        }
    }

    def __init__(
        self,
        pool: SessionPool,
        *,
        requests_per_second: float | None = None,
        page_size: int = 100,
        closers: list[Callable[[], Any]] | None = None,
    ) -> None:
        self.pool = pool
        self.bucket = TokenBucket(requests_per_second) if requests_per_second else None
        self.page_size = page_size
        self._closers = closers or []
        self._entities: dict[tuple[int, str], Any] = {}
        # channel id -> public username, from entities Telethon already holds (no extra calls).
        self._usernames: dict[int, str] = {}
        self._named_resolved = False

    @classmethod
    async def create(cls, env: CollectorEnv) -> TelegramCollector:
        return await collector_from_env(
            env.limits.requests_per_second, env.limits.page_sizes.get("messages.getHistory", 100)
        )

    async def aclose(self) -> None:
        for close in self._closers:
            res = close()
            if asyncio.iscoroutine(res):
                await res

    async def _entity(self, idx: int, channel: Any) -> Any:
        key = (idx, str(channel))
        if key not in self._entities:
            self._entities[key] = await self.pool.clients[idx].get_entity(channel)
        return self._entities[key]

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        start, end = window_bounds(ctx.source.window.start, ctx.source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)
        await self._resolve_named(ctx)
        for channel in ctx.source.targets.get("channels", []):
            async for item in self._channel(channel, start, end, ckpt, ctx):
                yield item

    async def _channel(
        self, channel: str, start: datetime, end: datetime, ckpt: Checkpoints, ctx: RunContext
    ) -> AsyncIterator[Record | CursorUpdate]:
        last_id = int(ckpt.get("channel_last_id", channel, 0))
        seen_ids: list[int] = []
        while True:
            try:
                idx = await self.pool.acquire()
            except GiveUp as exc:
                ctx.add_gap(
                    Gap(
                        platform=self.platform, target=channel, reason="flood_wait", detail=str(exc)
                    )
                )
                break
            client = self.pool.clients[idx]
            try:
                entity = await self._entity(idx, channel)
                self._remember(entity)
                n = 0
                async for msg in client.iter_messages(
                    entity, reverse=True, offset_date=start, min_id=last_id, limit=None
                ):
                    if n % self.page_size == 0 and self.bucket:
                        await self.bucket.acquire()
                    n += 1
                    msg_date = parse_ts(getattr(msg, "date", None))
                    if msg_date is not None and msg_date > end:
                        break
                    last_id = int(msg.id)
                    seen_ids.append(last_id)
                    if not _is_service(msg):
                        yield self._record(msg, entity)
                    yield ckpt.update("channel_last_id", channel, last_id)
                break  # channel finished (end of history or past the window)
            except Exception as exc:
                wait = _flood_seconds(exc)
                if wait is not None:
                    self.pool.bench(idx, wait)
                    continue  # resume from last_id on another (or the same, later) session
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=channel,
                        reason=type(exc).__name__,
                        detail=str(exc)[:300],
                    )
                )
                break
        self._report_id_gaps(channel, seen_ids, ctx)

    def _remember(self, entity: Any) -> None:
        cid, name = getattr(entity, "id", None), _username(entity)
        if isinstance(cid, int) and name and type(entity).__name__ not in ("User", "UserEmpty"):
            self._usernames[cid] = name

    async def _resolve_named(self, ctx: RunContext) -> None:
        """Resolve listed named @usernames to channel ids once (cached across targets).

        A FLOOD_WAIT benches the session and the next one is tried; if none is free within
        max_flood_wait the account stays unresolved (forwards carrying only its id are then
        pseudonymized, the safe direction) and a gap is recorded.
        """
        if self._named_resolved:
            return
        self._named_resolved = True
        listed = ctx.spec.privacy.named_accounts.accounts.get(self.platform, [])
        for entry in listed:
            norm = normalize_listed(self.platform, entry)
            if norm is None:
                continue
            if norm.startswith("-100"):
                ctx.named_aliases.add(norm)
                continue
            while True:
                try:
                    idx = await self.pool.acquire()
                except GiveUp as exc:
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=entry,
                            reason="named_account_unresolved",
                            detail=str(exc),
                        )
                    )
                    break
                try:
                    if self.bucket:
                        await self.bucket.acquire()
                    entity = await self._entity(idx, entry)
                except Exception as exc:
                    wait = _flood_seconds(exc)
                    if wait is not None:
                        self.pool.bench(idx, wait)
                        continue
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=entry,
                            reason="named_account_unresolved",
                            detail=type(exc).__name__,
                        )
                    )
                    break
                if getattr(entity, "broadcast", False) is True:
                    self._remember(entity)
                    ctx.named_aliases.add(f"-100{entity.id}")
                else:  # a user or group: never named on Telegram
                    ctx.add_gap(
                        Gap(
                            platform=self.platform,
                            target=entry,
                            reason="named_account_not_channel",
                            detail="only broadcast channels can be named; it stays pseudonymized",
                        )
                    )
                break

    def _report_id_gaps(self, channel: str, ids: list[int], ctx: RunContext) -> None:
        if len(ids) < 2:
            return
        ids = sorted(set(ids))
        missing = (ids[-1] - ids[0] + 1) - len(ids)
        if missing > 0:
            ctx.add_gap(
                Gap(
                    platform=self.platform,
                    target=channel,
                    reason="message_ids_missing",
                    detail=f"{missing} message ids absent between {ids[0]} and {ids[-1]} "
                    "(deleted, or not visible to this account)",
                )
            )

    def _forward(self, msg: Any, fwd: Any) -> dict[str, Any]:
        """Forward provenance. Identifiers here are pseudonymized downstream."""
        if fwd is None:
            return {
                "is_forward": False,
                "fwd_from_kind": None,
                "fwd_from_source": None,
                "fwd_from_post_id": None,
                "fwd_from_date": None,
            }
        peer = getattr(fwd, "from_id", None)
        kind, source = "unknown", None
        if peer is not None and getattr(peer, "channel_id", None) is not None:
            kind = "channel"
            cid = int(peer.channel_id)
            chat = getattr(getattr(msg, "forward", None), "chat", None)
            if chat is not None and getattr(chat, "id", None) == cid:
                self._remember(chat)
            name = self._usernames.get(cid)
            source = f"@{name}" if name else f"-100{cid}"
        elif peer is not None and getattr(peer, "user_id", None) is not None:
            kind, source = "user", str(peer.user_id)
        elif peer is not None and getattr(peer, "chat_id", None) is not None:
            kind, source = "chat", f"chat:{peer.chat_id}"
        elif getattr(fwd, "from_name", None):
            # The sender hides their account; only a display name is given.
            kind, source = "hidden", f"hidden:{fwd.from_name}"
        return {
            "is_forward": True,
            "fwd_from_kind": kind,
            "fwd_from_source": source,
            "fwd_from_post_id": getattr(fwd, "channel_post", None),
            "fwd_from_date": iso(getattr(fwd, "date", None)),
        }

    def _record(self, msg: Any, entity: Any) -> Record:
        channel_id = int(getattr(entity, "id", 0))
        reply_to = getattr(msg, "reply_to", None)
        fwd = getattr(msg, "fwd_from", None)
        replies = getattr(msg, "replies", None)
        media = getattr(msg, "media", None)
        return {
            TYPE_KEY: "message",
            KEY_KEY: f"telegram:message:{channel_id}:{msg.id}",
            COLLECTED_AT_KEY: utcnow(),
            "message_id": int(msg.id),
            "channel_id": channel_id,
            "channel_username": getattr(entity, "username", None),
            "date": iso(getattr(msg, "date", None)),
            "edit_date": iso(getattr(msg, "edit_date", None)),
            "text": getattr(msg, "message", None) or None,
            "views": getattr(msg, "views", None),
            "forwards": getattr(msg, "forwards", None),
            "replies_count": getattr(replies, "replies", None) if replies else None,
            "author_id": _peer_id(getattr(msg, "from_id", None)),
            "author_signature": getattr(msg, "post_author", None),
            "reply_to_message_id": getattr(reply_to, "reply_to_msg_id", None) if reply_to else None,
            "fwd_from_id": _peer_id(getattr(fwd, "from_id", None)) if fwd else None,
            **self._forward(msg, fwd),
            "urls": _message_urls(msg),
            "media_type": type(media).__name__ if media is not None else None,
            "grouped_id": getattr(msg, "grouped_id", None),
        }

    # ---------------------------------------------------------------- exists
    async def exists(self, keys: list[str]) -> set[str]:
        by_channel: dict[int, list[int]] = {}
        for k in keys:
            _, _, ch_s, mid = k.split(":")
            by_channel.setdefault(int(ch_s), []).append(int(mid))
        alive: set[str] = set()
        for ch, ids in by_channel.items():
            from telethon.tl.types import PeerChannel

            idx = await self.pool.acquire()
            client = self.pool.clients[idx]
            entity = await self._entity(idx, PeerChannel(ch))
            msgs = await client.get_messages(entity, ids=ids)
            for m in msgs or []:
                if m is not None and not _is_service(m):
                    alive.add(f"telegram:message:{ch}:{m.id}")
        return alive


# ---------------------------------------------------------------------------
# Session construction from the environment


def session_names() -> list[str]:
    raw = os.environ.get(SESSIONS_ENV, "")
    return [s.strip() for s in raw.split(",") if s.strip()]


def make_client(name: str) -> Any:
    """Create (not start) a Telethon client for a named session stored under ~/.cct/telegram."""
    api_id = os.environ.get(API_ID_ENV)
    api_hash = os.environ.get(API_HASH_ENV)
    if not api_id or not api_hash:
        raise CollectorUnavailable(f"{API_ID_ENV} and {API_HASH_ENV} must be set")
    from telethon import TelegramClient

    SESSION_DIR.mkdir(parents=True, exist_ok=True)
    client = TelegramClient(str(SESSION_DIR / name), int(api_id), api_hash)
    # Handle every FLOOD_WAIT ourselves (per-session benching) instead of Telethon auto-sleeping.
    client.flood_sleep_threshold = 0
    return client


async def collector_from_env(
    requests_per_second: float | None, page_size: int = 100
) -> TelegramCollector:
    names = session_names()
    if not names:
        raise CollectorUnavailable(
            f"{SESSIONS_ENV} is empty; run `cct telegram-login <name>` and list session names"
        )
    clients = []
    for name in names:
        client = make_client(name)
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            raise CollectorUnavailable(f"Telegram session {name!r} is not logged in")
        clients.append(client)
    return TelegramCollector(
        SessionPool(clients),
        requests_per_second=requests_per_second,
        page_size=page_size,
        closers=[c.disconnect for c in clients],
    )
