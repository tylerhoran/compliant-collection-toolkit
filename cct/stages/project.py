"""Data minimization: keep only the fields the spec requested for each record type."""

from __future__ import annotations

from cct.core.pipeline import RESERVED, TYPE_KEY, BaseStage, Record, RunContext


class ProjectFieldsStage(BaseStage):
    name = "project_fields"

    def __init__(self, fields_by_type: dict[str, list[str]]) -> None:
        self.fields_by_type = {k: set(v) for k, v in fields_by_type.items()}

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        out: list[Record] = []
        for rec in batch:
            keep = self.fields_by_type.get(rec[TYPE_KEY])
            if keep is None:
                # Record type not requested by the spec: drop entirely.
                ctx.counts[f"dropped_unrequested_{rec[TYPE_KEY]}"] += 1
                continue
            out.append({k: v for k, v in rec.items() if k in keep or k in RESERVED})
        return out
