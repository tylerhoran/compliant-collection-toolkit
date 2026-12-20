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


def _entities(m: dict[str, Any]) -> list[Any] | None:
    out: list[Any] = []
    for e in m.get("entities", []):
        if e["type"] == "url":
            out.append(t.MessageEntityUrl(offset=e["offset"], length=e["length"]))
        else:
            out.append(t.MessageEntityTextUrl(offset=e["offset"], length=e["length"], url=e["url"]))
    return out or None


def _fwd_header(m: dict[str, Any]) -> Any:
    fdate = parse_ts(m.get("fwd_date") or m["date"])
    if "fwd_from_channel" in m:
        return t.MessageFwdHeader(
            date=fdate,
            from_id=t.PeerChannel(m["fwd_from_channel"]),
            channel_post=m.get("fwd_channel_post"),
        )
    if "fwd_from_user" in m:
        return t.MessageFwdHeader(date=fdate, from_id=t.PeerUser(m["fwd_from_user"]))
    if "fwd_from_name" in m:
        return t.MessageFwdHeader(date=fdate, from_name=m["fwd_from_name"])
    return None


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
    media: Any = None
    if m.get("media") == "photo":
        media = t.MessageMediaPhoto()
    if "webpage" in m:
        media = t.MessageMediaWebPage(
            webpage=t.WebPage(
                id=1, url=m["webpage"], display_url=m["webpage"], hash=0, attributes=None
            )
        )
    msg = t.Message(
        id=m["id"],
        peer_id=peer,
        date=date,
        message=m.get("message", ""),
        entities=_entities(m),
        views=m.get("views"),
        forwards=m.get("forwards"),
        post_author=m.get("post_author"),
        from_id=t.PeerUser(m["from_user"]) if "from_user" in m else None,
        fwd_from=_fwd_header(m),
        reply_to=t.MessageReplyHeader(reply_to_msg_id=m["reply_to"]) if "reply_to" in m else None,
        replies=t.MessageReplies(replies=m["replies"], replies_pts=0) if "replies" in m else None,
        media=media,
        edit_date=parse_ts(m.get("edit_date")),
        grouped_id=m.get("grouped_id"),
    )
    if "fwd_chat_username" in m:
        # Telethon attaches the forwarded-from channel entity that came with the history page.
        chat = SimpleNamespace(
            id=m["fwd_from_channel"], username=m["fwd_chat_username"], broadcast=True
        )
        msg._forward = SimpleNamespace(chat=chat)
    return msg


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
    assert r14["media_type"] == "MessageMediaWebPage"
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


async def test_links_and_forward_provenance(tg_spec, rules) -> None:
    ctx = make_ctx(tg_spec, rules)
    recs = {r["message_id"]: r for r in records(await collect(_collector(), ctx))}
    # URL entity (scheme added) and text-URL entity (tracking parameter dropped) are one link.
    assert recs[11]["urls"] == ["http://example.com/a", "https://example.com/a"]
    assert recs[11]["is_forward"] is False and recs[11]["fwd_from_kind"] is None
    r14 = recs[14]
    assert r14["urls"] == ["https://news.example.org/story"]  # link preview, fragment dropped
    assert r14["is_forward"] is True and r14["fwd_from_kind"] == "channel"
    # The forwarded-from channel entity came with the page: its @username, no extra request.
    assert r14["fwd_from_source"] == "@otherchan"
    assert r14["fwd_from_post_id"] == 555 and r14["fwd_from_date"] == "2026-01-04T09:00:00Z"
    assert (recs[15]["fwd_from_kind"], recs[15]["fwd_from_source"]) == ("user", "5151")
    assert recs[16]["fwd_from_kind"] == "hidden"
    assert recs[16]["fwd_from_source"] == "hidden:Anon Person"


def _collector(client: Any = None) -> TelegramCollector:
    return TelegramCollector(SessionPool([client or FakeClient()]))


def test_forward_from_unresolved_channel_uses_marked_id() -> None:
    c = _collector()
    hdr = t.MessageFwdHeader(date=parse_ts("2026-01-01T00:00:00Z"), from_id=t.PeerChannel(42))
    msg = t.Message(id=1, peer_id=t.PeerChannel(1001), date=hdr.date, message="x", fwd_from=hdr)
    rec = c._record(msg, SimpleNamespace(id=1001, username="example"))
    assert rec["fwd_from_source"] == "-10042" and rec["urls"] is None


class NamedClient(FakeClient):
    """Resolves @newsroom to broadcast channel 42 and @someone to a user."""

    def __init__(self, flood_first: bool = False) -> None:
        super().__init__()
        self.resolved: list[Any] = []
        self.flood_first = flood_first

    async def get_entity(self, entity: Any) -> Any:
        self.resolved.append(entity)
        if self.flood_first:
            self.flood_first = False
            raise FloodWaitError(request=None, capture=5)
        if entity == "@newsroom":
            return SimpleNamespace(id=42, username="NewsRoom", broadcast=True)
        if entity == "@someone":
            return SimpleNamespace(id=9, username="someone", broadcast=False)
        return await super().get_entity(entity)


def _named_spec(tg_spec, accounts: list[str]):
    from tests.conftest import mutate

    return mutate(
        tg_spec,
        **{
            "privacy.named_accounts": {
                "justification": "Outlets.",
                "accounts": {"telegram": accounts},
            }
        },
    )


async def test_named_handles_resolve_once_to_channel_ids(tg_spec, rules) -> None:
    _, clock, sleep = fake_clock()
    client = NamedClient(flood_first=True)
    c = TelegramCollector(SessionPool([client], clock=clock, sleep=sleep))
    ctx = make_ctx(_named_spec(tg_spec, ["@newsroom", "@someone", "123"]), rules)
    await collect(c, ctx)
    # FloodWait on the first resolution: benched, retried; resolved once, not per target.
    assert client.resolved.count("@newsroom") == 2 and c.pool.flood_waits == [5]
    assert ctx.named_aliases == {"-10042", "-100123"}
    # A forward from channel 42 that carries only the id now shows its @username.
    hdr = t.MessageFwdHeader(date=parse_ts("2026-01-01T00:00:00Z"), from_id=t.PeerChannel(42))
    msg = t.Message(id=1, peer_id=t.PeerChannel(1001), date=hdr.date, message="", fwd_from=hdr)
    assert c._record(msg, SimpleNamespace(id=1001))["fwd_from_source"] == "@NewsRoom"
    # @someone is not a broadcast channel: never named, recorded as a gap.
    assert "named_account_not_channel" in {g.reason for g in ctx.gaps}
