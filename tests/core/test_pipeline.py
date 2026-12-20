from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from cct.core.pipeline import KEY_KEY, TYPE_KEY, CursorUpdate, Pipeline, Record, RunContext
from cct.core.state import StateStore
from cct.stages.dedupe import DedupeStage
from tests.helpers import make_ctx


class Recorder:
    name = "recorder"

    def __init__(self, fail_on_batch: int | None = None) -> None:
        self.batches: list[list[str]] = []
        self.fail_on_batch = fail_on_batch

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        if self.fail_on_batch is not None and len(self.batches) == self.fail_on_batch:
            raise RuntimeError("sink down")
        self.batches.append([r[KEY_KEY] for r in batch])
        return batch

    async def commit(self, ctx: RunContext) -> None:
        return None

    async def finalize(self, ctx: RunContext) -> None:
        return None


def rec(i: int) -> Record:
    return {TYPE_KEY: "message", KEY_KEY: f"k{i}", "message_id": i}


async def items(n: int) -> AsyncIterator[Record | CursorUpdate]:
    for i in range(1, n + 1):
        yield rec(i)
        yield CursorUpdate("telegram:channel_last_id", "@c", i)


async def test_batches_and_cursor(tg_spec, rules) -> None:
    ctx = make_ctx(tg_spec, rules)
    sink = Recorder()
    await Pipeline([DedupeStage(), sink], batch_size=2).run(items(5), ctx)
    assert sink.batches == [["k1", "k2"], ["k3", "k4"], ["k5"]]
    assert ctx.state.get_checkpoint("telegram:channel_last_id", "@c") == 5
    assert ctx.counts["collected"] == 5


async def test_cursor_not_committed_past_failed_write(tg_spec, rules, tmp_path: Path) -> None:
    state = StateStore(tmp_path / "s.sqlite")
    ctx = make_ctx(tg_spec, rules, state)
    with pytest.raises(RuntimeError):
        await Pipeline([DedupeStage(), Recorder(fail_on_batch=1)], batch_size=2).run(items(5), ctx)
    # First batch (k1, k2) was written; cursor must stop at 2, and k3/k4 must not be marked seen.
    assert state.get_checkpoint("telegram:channel_last_id", "@c") == 2
    assert state.seen_any(["k1", "k2", "k3", "k4"]) == {"k1", "k2"}


async def test_resume_skips_duplicates(tg_spec, rules, tmp_path: Path) -> None:
    state = StateStore(tmp_path / "s.sqlite")
    await Pipeline([DedupeStage(), Recorder()], batch_size=2).run(
        items(3), make_ctx(tg_spec, rules, state)
    )
    sink = Recorder()
    ctx = make_ctx(tg_spec, rules, state, run_id="run-2")
    await Pipeline([DedupeStage(), sink], batch_size=2).run(items(4), ctx)
    assert sink.batches == [["k4"]]
    assert ctx.counts["duplicates"] == 3


async def test_dedupe_within_batch(tg_spec, rules) -> None:
    async def dupes() -> AsyncIterator[Record | CursorUpdate]:
        for i in (1, 1, 2):
            yield rec(i)

    sink = Recorder()
    await Pipeline([DedupeStage(), sink], batch_size=10).run(dupes(), make_ctx(tg_spec, rules))
    assert sink.batches == [["k1", "k2"]]


async def test_cursor_without_records_commits_immediately(tg_spec, rules) -> None:
    async def only_cursor() -> AsyncIterator[Record | CursorUpdate]:
        yield CursorUpdate("s", "k", 1)

    ctx = make_ctx(tg_spec, rules)
    await Pipeline([Recorder()]).run(only_cursor(), ctx)
    assert ctx.state.get_checkpoint("s", "k") == 1


def test_batch_size_validated() -> None:
    with pytest.raises(ValueError):
        Pipeline([], batch_size=0)
