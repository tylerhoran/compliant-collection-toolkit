"""Recorded-response tests for the Telegram collector using real Telethon message types."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest
from telethon.errors import FloodWaitError
from telethon.tl import types as t

from cct.collectors.base import CollectorUnavailable, parse_ts
from cct.collectors.telegram.collector import SessionPool, TelegramCollector, collector_from_env
from cct.core.pipeline import KEY_KEY, CursorUpdate
from tests.conftest import fixture_json
from tests.helpers import make_ctx

HISTORY = fixture_json("telegram", "channel_history.json")


def build_message(m: dict[str, Any]) -> Any:
    date = parse_ts(m["date"])
    peer = t.PeerChannel(HISTORY["channel"]["id"])
    if m.get("service"):
        return t.MessageService(
            id=m["id"],
            peer_id=peer,
            date=date,
            action=t.MessageActionChatEditTitle(title="renamed"),
        )
    return t.Message(
        id=m["id"],
        peer_id=peer,
        date=date,
        message=m.get("message", ""),
        views=m.get("views"),
        forwards=m.get("forwards"),
        post_author=m.get("post_author"),
        from_id=t.PeerUser(m["from_user"]) if "from_user" in m else None,
        fwd_from=t.MessageFwdHeader(date=date, from_id=t.PeerChannel(m["fwd_from_channel"]))
        if "fwd_from_channel" in m
        else None,
        reply_to=t.MessageReplyHeader(reply_to_msg_id=m["reply_to"]) if "reply_to" in m else None,
        replies=t.MessageReplies(replies=m["replies"], replies_pts=0) if "replies" in m else None,
        media=t.MessageMediaPhoto() if m.get("media") == "photo" else None,
        edit_date=parse_ts(m.get("edit_date")),
        grouped_id=m.get("grouped_id"),
    )


MESSAGES = [build_message(m) for m in HISTORY["messages"]]


class FakeClient:
    """Emulates telethon iter_messages(reverse=True, offset_date, min_id) over a fixed history."""

    def __init__(
        self,
        flood_after: int | None = None,
        flood_seconds: int = 30,
        deleted: set[int] | None = None,
    ):
        self.flood_after = flood_after
        self.flood_seconds = flood_seconds
        self.deleted = deleted or set()
        self.calls: list[dict[str, Any]] = []

    async def get_entity(self, entity: Any) -> Any:
        return SimpleNamespace(**HISTORY["channel"])

    async def iter_messages(self, entity: Any, **kw: Any) -> AsyncIterator[Any]:
        self.calls.append(kw)
        offset: datetime = kw["offset_date"]
        min_id: int = kw.get("min_id", 0)
        n = 0
        for msg in sorted(MESSAGES, key=lambda m: m.id):
            if msg.date <= offset or msg.id <= min_id:
                continue
            if self.flood_after is not None and n >= self.flood_after:
                self.flood_after = None  # flood once
                raise FloodWaitError(request=None, capture=self.flood_seconds)
            n += 1
            yield msg

    async def get_messages(self, entity: Any, ids: list[int]) -> list[Any]:
        by_id = {m.id: m for m in MESSAGES}
        return [None if i in self.deleted else by_id.get(i) for i in ids]


def fake_clock() -> tuple[list[float], Any, Any]:
    now = [0.0]

    async def sleep(s: float) -> None:
        now[0] += s

    return now, (lambda: now[0]), sleep


async def collect(collector: TelegramCollector, ctx) -> list[Any]:
    return [i async for i in collector.collect(ctx)]


def records(items: list[Any]) -> list[dict[str, Any]]:
    return [i for i in items if not isinstance(i, CursorUpdate)]


async def test_collects_window_and_maps_fields(tg_spec, rules) -> None:
    ctx = make_ctx(tg_spec, rules)
    items = await collect(TelegramCollector(SessionPool([FakeClient()])), ctx)
    recs = records(items)
    assert [r["message_id"] for r in recs] == [11, 14, 15, 16]
    r11, r14, r15 = recs[0], recs[1], recs[2]
    assert r11[KEY_KEY] == "telegram:message:1001:11"
    assert r11["channel_username"] == "example" and r11["views"] == 120
    assert r11["author_signature"] == "Editor A" and r11["replies_count"] == 2
    assert r14["fwd_from_id"] == "7777" and r14["reply_to_message_id"] == 11
    assert r14["media_type"] == "MessageMediaPhoto"
    assert r15["author_id"] == "4242" and r15["edit_date"] == "2026-02-10T11:00:00Z"
    assert r15["date"] == "2026-02-10T10:00:00Z"
    # Cursor advances through the service message (12) and stops at the last in-window id.
    cursors = [i.value for i in items if isinstance(i, CursorUpdate)]
    assert cursors == [11, 12, 14, 15, 16]
    # id 13 missing between 11 and 16 -> gap recorded
    gaps = [g for g in ctx.gaps if g.reason == "message_ids_missing"]
    assert len(gaps) == 1 and gaps[0].detail.startswith("1 message ids absent")


async def test_resume_from_checkpoint(tg_spec, rules) -> None:
    ctx = make_ctx(tg_spec, rules)
    ctx.state.set_checkpoints([("telegram:channel_last_id", "@example", 14)])
    client = FakeClient()
    items = await collect(TelegramCollector(SessionPool([client])), ctx)
    assert [r["message_id"] for r in records(items)] == [15, 16]
    assert client.calls[0]["min_id"] == 14


async def test_flood_wait_rotates_to_another_session(tg_spec, rules) -> None:
    _, clock, sleep = fake_clock()
    a, b = FakeClient(flood_after=2, flood_seconds=60), FakeClient()
    pool = SessionPool([a, b], clock=clock, sleep=sleep)
    ctx = make_ctx(tg_spec, rules)
    items = await collect(TelegramCollector(pool), ctx)
    assert [r["message_id"] for r in records(items)] == [11, 14, 15, 16]
    assert pool.flood_waits == [60]
    assert b.calls and b.calls[0]["min_id"] == 12  # resumed after last id seen on session a


async def test_flood_wait_single_session_sleeps(tg_spec, rules) -> None:
    now, clock, sleep = fake_clock()
    pool = SessionPool([FakeClient(flood_after=1, flood_seconds=45)], clock=clock, sleep=sleep)
    ctx = make_ctx(tg_spec, rules)
    items = await collect(TelegramCollector(pool), ctx)
    assert len(records(items)) == 4
    assert now[0] == pytest.approx(45)


async def test_excessive_flood_wait_gives_up_with_gap(tg_spec, rules) -> None:
    _, clock, sleep = fake_clock()
    pool = SessionPool(
        [FakeClient(flood_after=1, flood_seconds=86400)],
        max_flood_wait=600,
        clock=clock,
        sleep=sleep,
    )
    ctx = make_ctx(tg_spec, rules)
    items = await collect(TelegramCollector(pool), ctx)
    assert [r["message_id"] for r in records(items)] == [11]
    assert "flood_wait" in {g.reason for g in ctx.gaps}


async def test_unresolvable_channel_is_gap(tg_spec, rules) -> None:
    class Missing(FakeClient):
        async def get_entity(self, entity: Any) -> Any:
            raise ValueError('No user has "example" as username')

    ctx = make_ctx(tg_spec, rules)
    items = await collect(TelegramCollector(SessionPool([Missing()])), ctx)
    assert items == []
    assert [g.reason for g in ctx.gaps] == ["ValueError"]


async def test_exists_reports_deleted(rules) -> None:
    c = TelegramCollector(SessionPool([FakeClient(deleted={14})]))
    alive = await c.exists(
        ["telegram:message:1001:11", "telegram:message:1001:14", "telegram:message:1001:12"]
    )
    assert alive == {"telegram:message:1001:11"}  # 14 deleted, 12 is a service message


def test_empty_pool_rejected() -> None:
    with pytest.raises(CollectorUnavailable):
        SessionPool([])


async def test_from_env_requires_sessions() -> None:
    with pytest.raises(CollectorUnavailable):
        await collector_from_env(1.0)


def test_schema_covers_rules(rules) -> None:
    for rtype, rt in rules["telegram"].record_types.items():
        assert set(rt.allowed_fields) == set(TelegramCollector.schemas[rtype])
