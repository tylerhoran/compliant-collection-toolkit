"""Telegram demo: two public channels' public-health messaging in Q1 2026.

Telegram uses MTProto (Telethon), not HTTP, so there is nothing for an httpx MockTransport to
answer. Instead the real `TelegramCollector` and `SessionPool` run against an in-memory fake
client defined here, which serves a bundled synthetic history as real Telethon message objects
(no Telethon client, no network, no session files). Each emulated MTProto request is appended to
the replay's call log so the demo shows the request sequence.

Shows: per-session FLOOD_WAIT benching with resume from (channel, last_message_id) on a second
session, the window filter (messages before/after the window are skipped), a service message
that advances the cursor without becoming a record, and a `message_ids_missing` gap for
messages the channel deleted.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from telethon.errors import FloodWaitError
from telethon.tl import types as tl

from cct.collectors.base import iso, parse_ts
from cct.collectors.telegram.collector import (
    SessionPool,
    TelegramClientLike,
    TelegramCollector,
)
from cct.core.rules import PlatformRules
from cct.core.state import StateStore
from cct.demo.base import Call, DemoScenario, Replay, data, no_sleep

P = "telegram"
FLOOD_SECONDS = 45  # FLOOD_WAIT_45 on the first session, part-way through the first channel
FLOOD_AFTER = 4  # messages served by that session before the flood wait


def _message(channel_id: int, m: dict[str, Any]) -> Any:
    """Build a real Telethon message object from a bundled history entry."""
    date = parse_ts(m["date"])
    peer = tl.PeerChannel(channel_id)
    if m.get("service"):
        return tl.MessageService(
            id=m["id"], peer_id=peer, date=date, action=tl.MessageActionPinMessage()
        )
    return tl.Message(
        id=m["id"],
        peer_id=peer,
        date=date,
        message=m.get("message", ""),
        views=m.get("views"),
        forwards=m.get("forwards"),
        post_author=m.get("post_author"),
        fwd_from=tl.MessageFwdHeader(date=date, from_id=tl.PeerChannel(m["fwd_from_channel"]))
        if "fwd_from_channel" in m
        else None,
        reply_to=tl.MessageReplyHeader(reply_to_msg_id=m["reply_to"]) if "reply_to" in m else None,
        replies=tl.MessageReplies(replies=m["replies"], replies_pts=0) if "replies" in m else None,
        media=tl.MessageMediaPhoto() if m.get("media") == "photo" else None,
        edit_date=parse_ts(m.get("edit_date")),
        grouped_id=m.get("grouped_id"),
    )


class DemoHistory:
    """The bundled synthetic channel histories, keyed by username and by channel id."""

    def __init__(self) -> None:
        raw = data(P, "channel_history.json")["channels"]
        self.channels = {
            c["username"]: SimpleNamespace(id=c["id"], username=c["username"], title=c["title"])
            for c in raw
        }
        self.messages = {c["id"]: [_message(c["id"], m) for m in c["messages"]] for c in raw}

    def resolve(self, entity: Any) -> Any:
        channel_id = getattr(entity, "channel_id", None)
        for ch in self.channels.values():
            if ch.id == channel_id or ch.username == str(entity).lstrip("@"):
                return ch
        raise ValueError(f"No user has {entity!r} as username")


class DemoTelegramClient:
    """In-memory stand-in for telethon.TelegramClient (the TelegramClientLike subset).

    Emulates iter_messages(reverse=True, offset_date, min_id): oldest first, strictly after
    `offset_date` and `min_id`. Optionally raises one FloodWaitError after `flood_after`
    messages, as Telegram does when a session sends requests too quickly.
    """

    def __init__(
        self,
        name: str,
        history: DemoHistory,
        calls: list[Call],
        flood_after: int | None = None,
        flood_seconds: int = FLOOD_SECONDS,
    ) -> None:
        self.name = name
        self.history = history
        self.calls = calls
        self.flood_after = flood_after
        self.flood_seconds = flood_seconds

    def _log(self, method: str, detail: str, status: int = 200) -> Call:
        call = Call("MTPROTO", f"{method} {detail} [session {self.name}]", status)
        self.calls.append(call)
        return call

    async def get_entity(self, entity: Any) -> Any:
        ch = self.history.resolve(entity)
        self._log("contacts.resolveUsername", f"@{ch.username}")
        return ch

    async def iter_messages(self, entity: Any, **kw: Any) -> AsyncIterator[Any]:
        offset: datetime = kw["offset_date"]
        min_id: int = kw.get("min_id") or 0
        call = self._log(
            "messages.getHistory",
            f"@{entity.username} min_id={min_id} offset_date={iso(offset)} limit=100",
        )
        served = 0
        for msg in sorted(self.history.messages[entity.id], key=lambda m: m.id):
            if msg.date <= offset or msg.id <= min_id:
                continue
            if self.flood_after is not None and served >= self.flood_after:
                self.flood_after = None  # flood once
                call.status = 420
                raise FloodWaitError(request=None, capture=self.flood_seconds)
            served += 1
            yield msg

    async def get_messages(self, entity: Any, **kwargs: Any) -> Any:
        by_id = {m.id: m for m in self.history.messages[entity.id]}
        ids = kwargs.get("ids") or []
        self._log("channels.getMessages", f"@{entity.username} ids={len(ids)}")
        return [by_id.get(i) for i in ids]


async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
    history = DemoHistory()
    clients: list[TelegramClientLike] = [
        DemoTelegramClient("demo-a", history, replay.calls, flood_after=FLOOD_AFTER),
        DemoTelegramClient("demo-b", history, replay.calls),
    ]
    now = [0.0]

    async def sleep(seconds: float) -> None:  # advance a virtual clock instead of waiting
        now[0] += seconds
        await no_sleep(seconds)

    pool = SessionPool(clients, clock=lambda: now[0], sleep=sleep)
    return TelegramCollector(
        pool, page_size=rules.limits.page_sizes.get("messages.getHistory", 100)
    )


SCENARIOS = [
    DemoScenario(
        platform=P,
        title="Public-health messaging on Telegram channels",
        summary="Q1 2026 posts from two fictional public channels on a measles vaccination "
        "campaign and a school-exemption bill.",
        highlights=[
            "Uses the MTProto user API through a session pool, never the Bot API (bots cannot "
            "read channel history)",
            f"A FLOOD_WAIT_{FLOOD_SECONDS} benches session demo-a; the pool resumes from the last "
            "message id on session demo-b, with no duplicates",
            "Two deleted messages show up as a message_ids_missing gap in the run manifest",
            "Post signatures and forward sources are pseudonymized before anything is written",
            "Telegram's API terms forbid ML training on collected data, so the spec declares "
            "only content and descriptive analysis",
        ],
        spec={
            "spec_version": 1,
            "project": {
                "title": "Telegram public-health messaging demo",
                "research_question": (
                    "How do local public channels frame vaccination campaigns and outbreak "
                    "alerts, and how far do those messages travel?"
                ),
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": "DEMO-0002"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": P,
                    "targets": {"channels": ["@demo_health_desk", "@demo_civic_wire"]},
                    "fields": [
                        "message_id",
                        "channel_id",
                        "channel_username",
                        "date",
                        "edit_date",
                        "text",
                        "views",
                        "forwards",
                        "replies_count",
                        "author_signature",
                        "reply_to_message_id",
                        "fwd_from_id",
                        "media_type",
                        "grouped_id",
                    ],
                    "window": {"start": "2026-01-01", "end": "2026-03-31"},
                }
            ],
            "population": {"includes_minors": "unknown", "regions": ["US"]},
            "privacy": {
                "pseudonymize": ["author_signature", "fwd_from_id"],
                "retain_raw_identifiers": False,
            },
            "retention": {"delete_after_days": 365, "honor_platform_deletions": True},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=make,
    )
]
