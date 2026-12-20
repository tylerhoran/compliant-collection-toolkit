"""Collector protocol.

Collectors are side-effect free with respect to storage: they yield records (dicts with
`_type`, `_key`, `_collected_at` and raw fields) and CursorUpdates. Stages handle privacy,
provenance, and storage.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import TYPE_CHECKING, ClassVar, Protocol, runtime_checkable

from cct.core.pipeline import CursorUpdate, Record, RunContext

if TYPE_CHECKING:
    from cct.core.rules import Limits, PlatformRules
    from cct.core.state import StateStore
    from cct.stages.ratelimit import QuotaLedger


@dataclass
class CollectorEnv:
    """Everything a collector may use to construct itself. Credentials come from os.environ."""

    platform: str
    rules: PlatformRules
    limits: Limits
    state: StateStore

    def ledger(self, account: str) -> QuotaLedger:
        """Persistent quota ledger for this platform and an account fingerprint."""
        from cct.stages.ratelimit import QuotaLedger

        return QuotaLedger(self.platform, account, self.limits, self.state)


@runtime_checkable
class Collector(Protocol):
    platform: ClassVar[str]
    name: ClassVar[str]
    display_name: ClassVar[str]  # e.g. "YouTube"
    api_name: ClassVar[str]  # e.g. "YouTube Data API v3", used in generated methods text
    version: ClassVar[str]
    source_api_version: ClassVar[str]
    # record type -> field -> logical type (see stages.validate / sinks.base)
    schemas: ClassVar[dict[str, dict[str, str]]]

    @classmethod
    async def create(cls, env: CollectorEnv) -> Collector:
        """Build from environment credentials; raise CollectorUnavailable if missing."""
        ...

    def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]: ...

    async def exists(self, keys: list[str]) -> set[str]:
        """Return the subset of record keys that still exist on the platform."""
        ...

    async def aclose(self) -> None: ...


class CollectorUnavailable(RuntimeError):
    """Credentials or client libraries are missing; raised before any request is made."""


def window_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    """Inclusive UTC bounds for a date window."""
    return (
        datetime.combine(start, time.min, tzinfo=UTC),
        datetime.combine(end, time.max, tzinfo=UTC),
    )


def parse_ts(value: str | datetime | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def utcnow() -> str:
    return iso(datetime.now(UTC)) or ""
