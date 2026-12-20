"""Stage interface and pipeline runner.

A collector yields records (plain dicts) and CursorUpdates. The runner batches records,
passes each batch through the stages in order (the sink is a stage), and only after a batch
has been fully written does it commit stage state (e.g. dedupe keys) and pending cursors.
A crash therefore re-collects at most one batch, which dedupe then drops.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import AsyncIterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from cct.core.provenance import Gap

if TYPE_CHECKING:
    from cct.core.rules import PlatformRules
    from cct.core.spec import ProjectSpec, Source
    from cct.core.state import StateStore

Record = dict[str, Any]

# Reserved record keys (never treated as data fields).
TYPE_KEY = "_type"
KEY_KEY = "_key"
PROVENANCE_KEY = "_provenance"
COLLECTED_AT_KEY = "_collected_at"
RESERVED = frozenset({TYPE_KEY, KEY_KEY, PROVENANCE_KEY, COLLECTED_AT_KEY})

log = logging.getLogger("cct.pipeline")


@dataclass(frozen=True)
class CursorUpdate:
    """Resumable position, committed only after every record yielded before it is written."""

    scope: str
    key: str
    value: Any


@dataclass
class RunContext:
    run_id: str
    spec: ProjectSpec
    spec_hash: str
    source: Source
    rules: PlatformRules
    state: StateStore
    gaps: list[Gap] = field(default_factory=list)
    counts: Counter[str] = field(default_factory=Counter)
    outputs: list[str] = field(default_factory=list)
    # Normalized ids of accounts listed in privacy.named_accounts for this source's platform,
    # learned by the collector (e.g. the DID or channel id a listed handle resolves to), so
    # values that carry only the id still match. Read by the pseudonymize stage.
    named_aliases: set[str] = field(default_factory=set)

    def add_gap(self, gap: Gap) -> None:
        log.warning("gap recorded: %s %s: %s", gap.platform, gap.target, gap.reason)
        self.gaps.append(gap)


@runtime_checkable
class Stage(Protocol):
    name: str

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        """Transform or filter a batch. Must not persist state that commit() would."""
        ...

    async def commit(self, ctx: RunContext) -> None:
        """Persist state for the batch just written (called after the sink succeeds)."""
        ...

    async def finalize(self, ctx: RunContext) -> None:
        """Called once after the last batch."""
        ...


class BaseStage:
    """Convenience base with no-op commit/finalize."""

    name = "stage"

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        return batch

    async def commit(self, ctx: RunContext) -> None:
        return None

    async def finalize(self, ctx: RunContext) -> None:
        return None


class Pipeline:
    def __init__(self, stages: list[Stage], batch_size: int = 500) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self.stages = stages
        self.batch_size = batch_size

    @property
    def stage_names(self) -> list[str]:
        return [s.name for s in self.stages]

    async def run(self, items: AsyncIterable[Record | CursorUpdate], ctx: RunContext) -> None:
        batch: list[Record] = []
        pending: list[CursorUpdate] = []
        async for item in items:
            if isinstance(item, CursorUpdate):
                pending.append(item)
                if not batch:
                    self._commit_cursors(pending, ctx)
                continue
            batch.append(item)
            if len(batch) >= self.batch_size:
                await self._flush(batch, pending, ctx)
        await self._flush(batch, pending, ctx)
        for stage in self.stages:
            await stage.finalize(ctx)

    async def _flush(
        self, batch: list[Record], pending: list[CursorUpdate], ctx: RunContext
    ) -> None:
        if batch:
            ctx.counts["collected"] += len(batch)
            out = list(batch)
            for stage in self.stages:
                out = await stage.process(out, ctx)
                if not out:
                    break  # everything filtered (e.g. duplicates); nothing to write
            for stage in self.stages:
                await stage.commit(ctx)
            batch.clear()
        self._commit_cursors(pending, ctx)

    @staticmethod
    def _commit_cursors(pending: list[CursorUpdate], ctx: RunContext) -> None:
        if pending:
            ctx.state.set_checkpoints((c.scope, c.key, c.value) for c in pending)
            pending.clear()
