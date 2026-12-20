"""Collector protocol.

Collectors are side-effect free with respect to storage: they yield records (dicts with
`_type`, `_key`, `_collected_at` and raw fields) and CursorUpdates. Stages handle privacy,
provenance, and storage.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import TYPE_CHECKING, ClassVar, Protocol, runtime_checkable
from urllib.parse import urlsplit, urlunsplit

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


# ---------------------------------------------------------------------------
# Links

# Query parameters that only track the click or identify the person who shared the link (e.g.
# YouTube's `si`, Instagram's `igshid`); dropped so the same link compares equal everywhere and no
# sharer identifier is kept.
_TRACKING_PARAMS = frozenset(
    {"fbclid", "gclid", "dclid", "msclkid", "igshid", "si", "mc_cid", "mc_eid", "ref_src"}
)
# On X/Twitter share links, `s` and `t` identify the sharer.
_HOST_TRACKING = {"x.com": {"s", "t"}, "twitter.com": {"s", "t"}}
_URL_IN_TEXT = re.compile(r"https?://[^\s<>\"'\[\]{}|\\^`]+", re.I)
_TRAILING = ".,;:!?)\u00bb\u201d\u2019'\""


def normalize_url(raw: str) -> str | None:
    """Canonical form of a link: scheme added if missing (http, as clients do), scheme and host
    lower-cased, default port, fragment and tracking parameters removed. None if not a web link.
    """
    text = raw.strip().rstrip(_TRAILING)
    if not text:
        return None
    if not re.match(r"^[a-z][a-z0-9+.-]*://", text, re.I):
        if text.lower().startswith(("mailto:", "tel:", "tg:")):
            return None
        text = "http://" + text
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower().rstrip(".")
    if scheme not in ("http", "https") or "." not in host:
        return None
    port = parts.port if parts.port not in (None, 80, 443) else None
    netloc = host + (f":{port}" if port else "")
    drop = _TRACKING_PARAMS | _HOST_TRACKING.get(host.removeprefix("www."), set())
    query = "&".join(
        q
        for q in parts.query.split("&")
        if q and q.split("=", 1)[0].lower() not in drop and not q.lower().startswith("utm_")
    )
    return urlunsplit((scheme, netloc, parts.path or "/", query, ""))


def unique_urls(raws: Iterable[str | None]) -> list[str] | None:
    """Normalized, de-duplicated links in first-seen order; None if there are none."""
    out = [u for u in (normalize_url(r) for r in raws if r) if u]
    return list(dict.fromkeys(out)) or None


def urls_in_text(text: str | None) -> list[str]:
    """Explicit http(s) links in free text (bare domains are not treated as links)."""
    return [m.group(0) for m in _URL_IN_TEXT.finditer(text or "")]
