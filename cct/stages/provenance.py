"""Attach `_provenance` to every record."""

from __future__ import annotations

from cct.core.pipeline import COLLECTED_AT_KEY, PROVENANCE_KEY, BaseStage, Record, RunContext
from cct.core.provenance import record_provenance


class ProvenanceStage(BaseStage):
    name = "provenance"

    def __init__(self, collector: str, source_api_version: str) -> None:
        self.collector = collector
        self.source_api_version = source_api_version

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        for rec in batch:
            rec[PROVENANCE_KEY] = record_provenance(
                spec_hash=ctx.spec_hash,
                collector=self.collector,
                source_api_version=self.source_api_version,
                run_id=ctx.run_id,
                collected_at=rec.pop(COLLECTED_AT_KEY, None),
            )
        return batch
