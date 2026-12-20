from __future__ import annotations

import os
import stat
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow.fs as pafs
import pytest

from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, PROVENANCE_KEY, TYPE_KEY
from cct.core.rules import Limits
from cct.core.state import StateStore
from cct.sinks.base import ParquetSink, SinkStage, arrow_schema
from cct.stages.project import ProjectFieldsStage
from cct.stages.provenance import ProvenanceStage
from cct.stages.pseudonymize import (
    PseudonymizeStage,
    PseudonymKeyError,
    load_or_create_key,
    pseudonym,
)
from cct.stages.ratelimit import QuotaExhausted, QuotaLedger, TokenBucket
from cct.stages.retention import honor_platform_deletions, remove_keys, sweep_expired
from cct.stages.validate import ValidateStage
from tests.helpers import make_ctx

KEY = bytes(range(32))


# ------------------------------------------------------------------ ratelimit
async def test_token_bucket_waits() -> None:
    now = [0.0]
    sleeps: list[float] = []

    async def sleep(s: float) -> None:
        sleeps.append(s)
        now[0] += s

    bucket = TokenBucket(rate=2.0, capacity=1.0, clock=lambda: now[0], sleep=sleep)
    await bucket.acquire()
    await bucket.acquire()
    await bucket.acquire()
    assert sleeps == pytest.approx([0.5, 0.5])


def test_token_bucket_rejects_zero_rate() -> None:
    with pytest.raises(ValueError):
        TokenBucket(rate=0)


def _ledger(limits: Limits, state: StateStore, when: datetime) -> QuotaLedger:
    return QuotaLedger("youtube", "acct", limits, state, safety_margin=0.0, now=lambda: when)


def test_quota_ledger_spends_and_exhausts(rules) -> None:
    limits = rules["youtube"].limits.model_copy(update={"daily_quota_units": 3})
    state = StateStore(":memory:")
    led = _ledger(limits, state, datetime(2026, 1, 1, 12, tzinfo=UTC))
    for _ in range(3):
        led.spend("videos.list")
    assert led.remaining("videos.list") == 0
    with pytest.raises(QuotaExhausted):
        led.spend("playlistItems.list")


def test_quota_ledger_separate_bucket(rules) -> None:
    state = StateStore(":memory:")
    led = _ledger(rules["youtube"].limits, state, datetime(2026, 1, 1, tzinfo=UTC))
    led.spend("search.list")
    assert state.quota_used("youtube", "acct", led.quota_day(), "search.list") == 1
    assert state.quota_used("youtube", "acct", led.quota_day(), "units") == 0


def test_quota_ledger_unknown_method_fails_closed(rules) -> None:
    led = _ledger(rules["youtube"].limits, StateStore(":memory:"), datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(KeyError):
        led.spend("videos.delete")


def test_quota_day_uses_pacific_time(rules) -> None:
    # 05:00 UTC on Jan 2 is still Jan 1 in Los Angeles: same quota day as Jan 1 evening.
    led = _ledger(
        rules["youtube"].limits, StateStore(":memory:"), datetime(2026, 1, 2, 5, tzinfo=UTC)
    )
    assert led.quota_day() == date(2026, 1, 1)


def test_quota_safety_margin(rules) -> None:
    limits = rules["youtube"].limits.model_copy(update={"daily_quota_units": 100})
    led = QuotaLedger("youtube", "a", limits, StateStore(":memory:"), safety_margin=0.1)
    assert led.remaining("videos.list") == 90


def test_period_quota_week_and_month() -> None:
    limits = Limits(period_quotas={"week": 2, "month": 3})
    state = StateStore(":memory:")
    # 2026-12-14 is a Monday; the week bucket resets on 2026-12-21, the month on 2027-01-01.
    led = _ledger(limits, state, datetime(2026, 12, 14, 9, tzinfo=UTC))
    led.spend("search/story-list")
    led.spend("anything")  # period quotas count every call, whatever the method
    with pytest.raises(QuotaExhausted, match="calls:week"):
        led.spend("search/story-list")
    led = _ledger(limits, state, datetime(2026, 12, 21, 9, tzinfo=UTC))
    led.spend("x")
    with pytest.raises(QuotaExhausted, match="calls:month"):
        led.spend("x")
    # All-or-nothing: the failed call charged no bucket.
    assert led.remaining("x") == 0
    led = _ledger(limits, state, datetime(2027, 1, 4, 9, tzinfo=UTC))
    assert led.remaining("x") == 2


def test_period_quota_stacks_with_daily_units(rules) -> None:
    limits = rules["youtube"].limits.model_copy(
        update={"daily_quota_units": 10, "period_quotas": {"week": 1}}
    )
    led = _ledger(limits, StateStore(":memory:"), datetime(2026, 1, 1, tzinfo=UTC))
    led.spend("videos.list")
    with pytest.raises(QuotaExhausted, match="calls:week"):
        led.spend("videos.list")
    with pytest.raises(KeyError):
        led.spend("unknown.method")  # daily-costed methods still fail closed when unknown


# --------------------------------------------------------------- pseudonymize
def test_pseudonym_deterministic_and_keyed() -> None:
    a = pseudonym(KEY, "telegram", 123)
    assert a == pseudonym(KEY, "telegram", "123")
    assert a.startswith("p_") and len(a) == 34
    assert a != pseudonym(bytes(32), "telegram", 123)
    assert a != pseudonym(KEY, "youtube", 123)


async def test_pseudonymize_stage(tg_spec, rules) -> None:
    stage = PseudonymizeStage(KEY, "telegram", ["author_id", "fwd_from_id"])
    batch = [
        {TYPE_KEY: "message", KEY_KEY: "k", "author_id": "42", "fwd_from_id": None, "text": "hi"}
    ]
    out = await stage.process(batch, make_ctx(tg_spec, rules))
    assert out[0]["author_id"] == pseudonym(KEY, "telegram", "42")
    assert out[0]["fwd_from_id"] is None
    assert out[0]["text"] == "hi"


def test_key_created_with_owner_only_permissions(tmp_path: Path) -> None:
    path = tmp_path / "keys" / "p.key"
    key = load_or_create_key(path)
    assert len(key) == 32
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert load_or_create_key(path) == key


def test_key_refused_inside_output_dir(tmp_path: Path) -> None:
    with pytest.raises(PseudonymKeyError, match="must not live inside"):
        load_or_create_key(tmp_path / "data" / "k.key", forbidden_parent=tmp_path / "data")


def test_key_from_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("CCT_PSEUDONYM_KEY", KEY.hex())
    assert load_or_create_key(tmp_path / "unused.key") == KEY
    assert not (tmp_path / "unused.key").exists()
    monkeypatch.setenv("CCT_PSEUDONYM_KEY", "abcd")
    with pytest.raises(PseudonymKeyError):
        load_or_create_key(tmp_path / "unused.key")


def test_short_key_rejected() -> None:
    with pytest.raises(PseudonymKeyError):
        PseudonymizeStage(b"short", "telegram", [])


# ---------------------------------------------------------------- project/validate
async def test_project_fields_minimizes(yt_spec, rules) -> None:
    stage = ProjectFieldsStage({"comment": ["comment_id", "text"]})
    ctx = make_ctx(yt_spec, rules)
    out = await stage.process(
        [
            {
                TYPE_KEY: "comment",
                KEY_KEY: "c",
                "comment_id": "c",
                "text": "t",
                "author_display_name": "x",
            },
            {TYPE_KEY: "video", KEY_KEY: "v", "video_id": "v"},
        ],
        ctx,
    )
    assert out == [{TYPE_KEY: "comment", KEY_KEY: "c", "comment_id": "c", "text": "t"}]
    assert ctx.counts["dropped_unrequested_video"] == 1


async def test_validate_drops_bad_records(tg_spec, rules) -> None:
    stage = ValidateStage(
        "telegram",
        {"message": {"message_id": "int", "channel_id": "int", "text": "string"}},
        {"message": ["channel_id", "message_id"]},
    )
    ctx = make_ctx(tg_spec, rules)
    good = {TYPE_KEY: "message", KEY_KEY: "a", "message_id": 1, "channel_id": 9, "text": None}
    out = await stage.process(
        [
            good,
            {TYPE_KEY: "message", KEY_KEY: "b", "message_id": "1", "channel_id": 9},
            {TYPE_KEY: "message", KEY_KEY: "c", "message_id": 2},
            {TYPE_KEY: "message", "message_id": 3, "channel_id": 9},
            {TYPE_KEY: "nope", KEY_KEY: "d"},
        ],
        ctx,
    )
    assert out == [good]
    assert ctx.counts["invalid"] == 4
    assert {g.reason for g in ctx.gaps} == {"invalid_record"}
    await stage.finalize(ctx)
    assert any("text" in n for n in stage.notes)


async def test_validate_rejects_bool_as_int(tg_spec, rules) -> None:
    stage = ValidateStage("telegram", {"message": {"message_id": "int"}}, {"message": []})
    out = await stage.process(
        [{TYPE_KEY: "message", KEY_KEY: "a", "message_id": True}], make_ctx(tg_spec, rules)
    )
    assert out == []


async def test_provenance_stage(tg_spec, rules) -> None:
    ctx = make_ctx(tg_spec, rules)
    out = await ProvenanceStage("telegram@0.1.0", "mtproto").process(
        [{TYPE_KEY: "message", KEY_KEY: "a", COLLECTED_AT_KEY: "2026-01-01T00:00:00Z"}], ctx
    )
    prov = out[0][PROVENANCE_KEY]
    assert prov["spec_hash"] == tg_spec.spec_hash()
    assert prov["collected_at"] == "2026-01-01T00:00:00Z"
    assert prov["collector"] == "telegram@0.1.0"
    assert COLLECTED_AT_KEY not in out[0]


# ------------------------------------------------------------------- retention
async def _write(
    tmp_path: Path, tg_spec, rules, keys: list[str], days: int
) -> tuple[StateStore, ParquetSink]:
    state = StateStore(tmp_path / "s.sqlite")
    sink = ParquetSink("local_parquet", pafs.LocalFileSystem(), str(tmp_path / "data"))
    schema = arrow_schema({"message_id": "int"}, ["message_id"], set())
    stage = SinkStage(sink, "telegram", {"message": schema}, days, today=date(2026, 1, 1))
    ctx = make_ctx(tg_spec, rules, state)
    batch = [
        {TYPE_KEY: "message", KEY_KEY: k, "message_id": i, PROVENANCE_KEY: None}
        for i, k in enumerate(keys)
    ]
    await stage.process(batch, ctx)
    state.mark_seen(keys, "r")
    return state, sink


async def test_sweep_expired(tmp_path: Path, tg_spec, rules) -> None:
    state, sink = await _write(tmp_path, tg_spec, rules, ["a", "b"], days=10)
    assert sweep_expired(state, sink, date(2026, 1, 10)).deleted_files == []
    res = sweep_expired(state, sink, date(2026, 1, 11))
    assert len(res.deleted_files) == 1
    assert state.files() == []
    assert not list((tmp_path / "data").rglob("*.parquet"))


async def test_remove_keys_rewrites(tmp_path: Path, tg_spec, rules) -> None:
    state, sink = await _write(tmp_path, tg_spec, rules, ["a", "b", "c"], days=10)
    res = remove_keys(state, sink, ["b"])
    assert res.removed_records == 1 and len(res.rewritten_files) == 1
    table = sink.read_table(state.files()[0]["uri"])
    assert table[KEY_KEY].to_pylist() == ["a", "c"]
    assert state.files()[0]["n_records"] == 2
    assert state.seen_any(["a", "b"]) == {"a"}


async def test_remove_all_keys_deletes_file(tmp_path: Path, tg_spec, rules) -> None:
    state, sink = await _write(tmp_path, tg_spec, rules, ["a"], days=10)
    res = remove_keys(state, sink, ["a"])
    assert len(res.deleted_files) == 1 and state.files() == []


async def test_honor_platform_deletions(tmp_path: Path, tg_spec, rules) -> None:
    state, sink = await _write(tmp_path, tg_spec, rules, ["a", "b", "c"], days=10)

    async def exists(keys: list[str]) -> set[str]:
        return {k for k in keys if k != "c"}

    res = await honor_platform_deletions(state, sink, "telegram", exists, chunk=2)
    assert res.removed_records == 1


def test_expiry_registered(tmp_path: Path) -> None:
    state = StateStore(tmp_path / "s.sqlite")
    state.register_file("u", "p", "t", "r", date(2026, 1, 1) + timedelta(days=1), 3)
    assert state.expired_files(date(2026, 1, 1)) == []
    assert state.expired_files(date(2026, 1, 2)) == ["u"]


# ------------------------------------------------ identifier-bearing record keys
async def test_pseudonymize_rewrites_identifier_keys(tg_spec, rules) -> None:
    from cct.stages.pseudonymize import is_pseudonymized_key

    stage = PseudonymizeStage(KEY, "bluesky", ["author_did"], key_types=["post"])
    raw = "bluesky:post:at://did:plc:abc/app.bsky.feed.post/3k"
    rec = {"_type": "post", "_key": raw, "author_did": "did:plc:abc"}
    other = {"_type": "other", "_key": "bluesky:other:1"}
    out = await stage.process([rec, other], make_ctx(tg_spec, rules))
    assert out[0]["_key"].startswith("bluesky:post:p_") and "did:plc" not in out[0]["_key"]
    assert is_pseudonymized_key(out[0]["_key"])
    assert out[1]["_key"] == "bluesky:other:1" and not is_pseudonymized_key("telegram:message:1:2")
    # Deterministic, so dedupe across runs still works.
    again = await stage.process([{"_type": "post", "_key": raw}], make_ctx(tg_spec, rules))
    assert again[0]["_key"] == out[0]["_key"]


async def test_deletion_check_skips_pseudonymized_keys(tmp_path: Path, tg_spec, rules) -> None:
    pk = "telegram:message:p_" + "0" * 32
    state, sink = await _write(tmp_path, tg_spec, rules, ["a", pk], days=10)
    asked: list[str] = []

    async def exists(keys: list[str]) -> set[str]:
        asked.extend(keys)
        return set()  # a naive lookup would call everything deleted

    res = await honor_platform_deletions(state, sink, "telegram", exists)
    assert pk not in asked and res.removed_records == 1 and res.unverifiable_records == 1
