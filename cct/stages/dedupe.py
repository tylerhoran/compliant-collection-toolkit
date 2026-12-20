"""Drop records already written in this or earlier runs (by the collector-assigned `_key`)."""

from __future__ import annotations

from cct.core.pipeline import KEY_KEY, BaseStage, Record, RunContext


class DedupeStage(BaseStage):
    name = "dedupe"

    def __init__(self) -> None:
        self._pending: list[str] = []

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        keys = [r[KEY_KEY] for r in batch]
        already = ctx.state.seen_any(keys) | set(self._pending)
        out: list[Record] = []
        for rec in batch:
            k = rec[KEY_KEY]
            if k in already:
                ctx.counts["duplicates"] += 1
                continue
            already.add(k)
            self._pending.append(k)
            out.append(rec)
        return out

    async def commit(self, ctx: RunContext) -> None:
        if self._pending:
            ctx.state.mark_seen(self._pending, ctx.run_id)
            self._pending.clear()
