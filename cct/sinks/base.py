"""Sink interface, Parquet implementation over pyarrow filesystems, and the sink stage."""

from __future__ import annotations

import posixpath
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from cct.core.pipeline import KEY_KEY, PROVENANCE_KEY, TYPE_KEY, BaseStage, Record, RunContext
from cct.core.provenance import PROVENANCE_FIELDS

LOGICAL_TO_ARROW: dict[str, pa.DataType] = {
    "string": pa.string(),
    "int": pa.int64(),
    "float": pa.float64(),
    "bool": pa.bool_(),
    "timestamp": pa.timestamp("us", tz="UTC"),
    "date": pa.date32(),
    "string_list": pa.list_(pa.string()),
}

PROVENANCE_TYPE = pa.struct([(f, pa.string()) for f in PROVENANCE_FIELDS])


def arrow_schema(logical: dict[str, str], fields: list[str], pseudonymized: set[str]) -> pa.Schema:
    """Arrow schema for requested fields. Pseudonymized fields become strings (or string lists)."""
    cols = [pa.field(KEY_KEY, pa.string(), nullable=False)]
    for f in fields:
        lt = logical[f]
        if f in pseudonymized:
            typ = pa.list_(pa.string()) if lt == "string_list" else pa.string()
        else:
            typ = LOGICAL_TO_ARROW[lt]
        cols.append(pa.field(f, typ))
    cols.append(pa.field(PROVENANCE_KEY, PROVENANCE_TYPE))
    return pa.schema(cols)


def _coerce(value: Any, typ: pa.DataType) -> Any:
    if value is None:
        return None
    if pa.types.is_timestamp(typ) and isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    if pa.types.is_date32(typ) and isinstance(value, str):
        return date.fromisoformat(value)
    return value


def records_to_table(records: list[Record], schema: pa.Schema) -> pa.Table:
    columns = {f.name: [_coerce(r.get(f.name), f.type) for r in records] for f in schema}
    return pa.Table.from_pydict(columns, schema=schema)


class Sink(Protocol):
    name: str

    def uri(self, relpath: str) -> str: ...
    def write_table(self, relpath: str, table: pa.Table) -> str: ...
    def read_table(self, uri: str) -> pa.Table: ...
    def overwrite(self, uri: str, table: pa.Table) -> None: ...
    def delete(self, uri: str) -> None: ...
    def write_text(self, relpath: str, text: str) -> str: ...
    def read_text(self, uri: str) -> str: ...


class ParquetSink:
    """Writes Parquet files under `base` on any pyarrow filesystem."""

    def __init__(self, name: str, fs: pafs.FileSystem, base: str, uri_prefix: str = "") -> None:
        self.name = name
        self.fs = fs
        self.base = base.rstrip("/")
        self.uri_prefix = uri_prefix

    def _path(self, relpath: str) -> str:
        return posixpath.join(self.base, relpath)

    def _strip(self, uri: str) -> str:
        return (
            uri[len(self.uri_prefix) :]
            if self.uri_prefix and uri.startswith(self.uri_prefix)
            else uri
        )

    def uri(self, relpath: str) -> str:
        return self.uri_prefix + self._path(relpath)

    def _ensure_dir(self, path: str) -> None:
        self.fs.create_dir(posixpath.dirname(path), recursive=True)

    def write_table(self, relpath: str, table: pa.Table) -> str:
        path = self._path(relpath)
        self._ensure_dir(path)
        pq.write_table(table, path, filesystem=self.fs)
        return self.uri_prefix + path

    def read_table(self, uri: str) -> pa.Table:
        return pq.read_table(self._strip(uri), filesystem=self.fs)

    def overwrite(self, uri: str, table: pa.Table) -> None:
        pq.write_table(table, self._strip(uri), filesystem=self.fs)

    def delete(self, uri: str) -> None:
        path = self._strip(uri)
        info = self.fs.get_file_info(path)
        if info.type != pafs.FileType.NotFound:
            self.fs.delete_file(path)

    def write_text(self, relpath: str, text: str) -> str:
        path = self._path(relpath)
        self._ensure_dir(path)
        with self.fs.open_output_stream(path) as fh:
            fh.write(text.encode("utf-8"))
        return self.uri_prefix + path

    def read_text(self, uri: str) -> str:
        with self.fs.open_input_stream(self._strip(uri)) as fh:
            data: bytes = fh.read()
            return data.decode("utf-8")


class SinkStage(BaseStage):
    """Writes each batch as one Parquet part per record type and registers it for retention."""

    name = "sink"

    def __init__(
        self,
        sink: Sink,
        platform: str,
        schemas: dict[str, pa.Schema],
        delete_after_days: int | None,
        today: date | None = None,
    ) -> None:
        self.sink = sink
        self.platform = platform
        self.schemas = schemas
        self.delete_after_days = delete_after_days
        self._today = today
        self._parts: dict[str, int] = defaultdict(int)

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        by_type: dict[str, list[Record]] = defaultdict(list)
        for rec in batch:
            by_type[rec[TYPE_KEY]].append(rec)
        today = self._today or date.today()
        delete_after = (
            today + timedelta(days=self.delete_after_days) if self.delete_after_days else None
        )
        for rtype, recs in by_type.items():
            table = records_to_table(recs, self.schemas[rtype])
            n = self._parts[rtype]
            self._parts[rtype] += 1
            rel = f"{self.platform}/{rtype}/run={ctx.run_id}/part-{n:05d}.parquet"
            uri = self.sink.write_table(rel, table)
            ctx.state.register_file(uri, self.platform, rtype, ctx.run_id, delete_after, len(recs))
            ctx.outputs.append(uri)
            ctx.counts[f"written_{rtype}"] += len(recs)
        return batch
