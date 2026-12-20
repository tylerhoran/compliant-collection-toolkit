"""Provenance: per-record fields and a per-run manifest."""

from __future__ import annotations

import platform as _platform
import sys
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field

from cct import CATALOG_VERSION

PROVENANCE_FIELDS = (
    "spec_hash",
    "catalog_version",
    "collector",
    "collected_at",
    "source_api_version",
    "run_id",
)


def utcnow_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def record_provenance(
    *,
    spec_hash: str,
    collector: str,
    source_api_version: str,
    run_id: str,
    collected_at: str | None,
) -> dict[str, str]:
    return {
        "spec_hash": spec_hash,
        "catalog_version": CATALOG_VERSION,
        "collector": collector,
        "collected_at": collected_at or utcnow_iso(),
        "source_api_version": source_api_version,
        "run_id": run_id,
    }


class Gap(BaseModel):
    """A known hole in the collected data, recorded rather than silently dropped."""

    platform: str
    target: str
    reason: str
    detail: str = ""
    start: str | None = None
    end: str | None = None


class RulesRef(BaseModel):
    name: str
    last_reviewed: str
    file_sha256: str | None


class SourceSummary(BaseModel):
    platform: str
    collector: str
    source_api_version: str
    targets: dict[str, list[str]]
    window: dict[str, str]
    records: dict[str, int] = Field(default_factory=dict)
    duplicates_skipped: int = 0


class RunManifest(BaseModel):
    run_id: str
    status: str = "running"
    spec_hash: str
    spec_title: str
    catalog_version: str = CATALOG_VERSION
    started_at: str
    finished_at: str | None = None
    python: str = Field(default_factory=lambda: sys.version.split()[0])
    host_platform: str = Field(default_factory=_platform.platform)
    rules: list[RulesRef] = Field(default_factory=list)
    policy: RulesRef | None = None
    # Institutional accounts the spec names (kept readable instead of pseudonymized), per
    # platform as listed in privacy.named_accounts, and the stated justification.
    named_accounts: dict[str, list[str]] = Field(default_factory=dict)
    named_accounts_justification: str | None = None
    pipeline: list[str] = Field(default_factory=list)
    sources: list[SourceSummary] = Field(default_factory=list)
    gaps: list[Gap] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
    outputs: list[str] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)

    def to_json(self) -> str:
        return self.model_dump_json(indent=2)

    @classmethod
    def from_json(cls, text: str) -> RunManifest:
        return cls.model_validate_json(text)

    def summary(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "records": {s.platform: s.records for s in self.sources},
            "gaps": len(self.gaps),
            "errors": len(self.errors),
        }
