"""Schema and data-quality checks. Invalid records are dropped and recorded as gaps."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime
from typing import Any

from cct.core.pipeline import KEY_KEY, TYPE_KEY, BaseStage, Record, RunContext
from cct.core.provenance import Gap

# Logical field types declared by collectors.
_CHECKS: dict[str, tuple[type, ...]] = {
    "string": (str,),
    "int": (int,),
    "float": (int, float),
    "bool": (bool,),
    "timestamp": (str, datetime),
    "date": (str, date),
    "string_list": (list,),
}


def _type_ok(value: Any, logical: str) -> bool:
    if value is None:
        return True
    expected = _CHECKS[logical]
    if logical == "int" and isinstance(value, bool):
        return False
    if logical == "string_list":
        return isinstance(value, list) and all(isinstance(v, str) for v in value)
    return isinstance(value, expected)


class ValidateStage(BaseStage):
    """Checks reserved keys, key fields, and field types against the collector schema.

    Also tracks per-field null counts; fields that are always null are reported in the
    manifest as data-quality notes on finalize.
    """

    name = "validate"

    def __init__(
        self,
        platform: str,
        schemas: dict[str, dict[str, str]],
        key_fields: dict[str, list[str]],
    ) -> None:
        self.platform = platform
        self.schemas = schemas
        self.key_fields = key_fields
        self.nulls: dict[str, Counter[str]] = defaultdict(Counter)
        self.totals: Counter[str] = Counter()
        self.notes: list[str] = []

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        out: list[Record] = []
        for rec in batch:
            problem = self._problem(rec)
            if problem:
                ctx.counts["invalid"] += 1
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=str(rec.get(KEY_KEY, "?")),
                        reason="invalid_record",
                        detail=problem,
                    )
                )
                continue
            rtype = rec[TYPE_KEY]
            self.totals[rtype] += 1
            for f in self.schemas[rtype]:
                if rec.get(f) is None:
                    self.nulls[rtype][f] += 1
            out.append(rec)
        return out

    def _problem(self, rec: Record) -> str | None:
        rtype = rec.get(TYPE_KEY)
        if rtype not in self.schemas:
            return f"unknown record type {rtype!r}"
        if not rec.get(KEY_KEY):
            return "missing _key"
        for f in self.key_fields.get(rtype, []):
            if rec.get(f) is None:
                return f"missing key field {f!r}"
        for f, logical in self.schemas[rtype].items():
            if f in rec and not _type_ok(rec[f], logical):
                return f"field {f!r} expected {logical}, got {type(rec[f]).__name__}"
        return None

    async def finalize(self, ctx: RunContext) -> None:
        for rtype, total in self.totals.items():
            for f, n in self.nulls[rtype].items():
                if total and n == total:
                    self.notes.append(f"{self.platform} {rtype}.{f}: null in all {total} records")
