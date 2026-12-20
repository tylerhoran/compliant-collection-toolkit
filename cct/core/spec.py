"""ProjectSpec: the versioned, hashable description of a research collection project."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SPEC_VERSION: Literal[1] = 1


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class IRBStatus(StrEnum):
    NONE = "none"
    PENDING = "pending"
    APPROVED = "approved"
    EXEMPT = "exempt"


class IRB(_Strict):
    status: IRBStatus = IRBStatus.NONE
    protocol_id: str | None = None


class Project(_Strict):
    title: str = ""
    research_question: str = ""
    pi: str = ""
    institution: str = ""
    irb: IRB = Field(default_factory=IRB)
    # Declared downstream uses of the data, e.g. ["descriptive_analysis", "ml_training"].
    intended_uses: list[str] = Field(default_factory=list)


class Window(_Strict):
    start: date
    end: date

    @model_validator(mode="after")
    def _ordered(self) -> Window:
        if self.end < self.start:
            raise ValueError(f"window end {self.end} is before start {self.start}")
        return self

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1


class ExpectedVolume(_Strict):
    """Researcher's estimate, used only for quota-budget warnings."""

    items_per_target: int | None = Field(default=None, ge=0)
    children_per_item: int | None = Field(default=None, ge=0)


class Source(_Strict):
    platform: str
    targets: dict[str, list[str]]
    # Either a flat list (applies to the platform's default record type) or a mapping
    # from record type to field list, e.g. {video: [...], comment: [...]}.
    fields: list[str] | dict[str, list[str]]
    window: Window
    access_program: str | None = None
    expected_volume: ExpectedVolume | None = None

    @field_validator("platform")
    @classmethod
    def _lower(cls, v: str) -> str:
        return v.strip().lower()

    @field_validator("targets")
    @classmethod
    def _nonempty_targets(cls, v: dict[str, list[str]]) -> dict[str, list[str]]:
        if not any(v.values()):
            raise ValueError("at least one target is required")
        return v

    def fields_by_type(self, default_record_type: str) -> dict[str, list[str]]:
        if isinstance(self.fields, list):
            return {default_record_type: list(self.fields)}
        return {k: list(v) for k, v in self.fields.items()}


class Population(_Strict):
    includes_minors: bool | Literal["unknown"] = "unknown"
    regions: list[str] = Field(default_factory=list)


class NamedAccounts(_Strict):
    """Official institutional accounts kept readable instead of pseudonymized.

    `accounts` maps a platform to handles or ids (e.g. {"bluesky": ["apnews.com"]}). Only
    identifier fields the platform rules mark as `named_account_fields` are matched, exactly and
    after normalization (cct.core.named); everything else stays pseudonymized. Requires a
    justification and platform rules that permit naming institutional accounts.
    """

    justification: str | None = None
    accounts: dict[str, list[str]] = Field(default_factory=dict)

    @field_validator("accounts")
    @classmethod
    def _clean(cls, v: dict[str, list[str]]) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for platform, entries in v.items():
            vals = list(dict.fromkeys(e.strip() for e in entries if e and e.strip()))
            if vals:
                out[platform.strip().lower()] = vals
        return out

    @property
    def used(self) -> bool:
        return any(self.accounts.values())

    @property
    def is_default(self) -> bool:
        return not self.accounts and not (self.justification or "").strip()


class Privacy(_Strict):
    pseudonymize: list[str] = Field(default_factory=list)
    retain_raw_identifiers: bool = False
    raw_identifier_justification: str | None = None
    # Keep original record keys (which may embed identifiers) in a separate 0600 file beside the
    # pseudonymization key, used only to check platform deletions. Requires institution approval.
    deletion_lookup_vault: bool = False
    named_accounts: NamedAccounts = Field(default_factory=NamedAccounts)


class Retention(_Strict):
    delete_after_days: int | None = Field(default=None, ge=1)
    refresh_every_days: int | None = Field(default=None, ge=1)
    honor_platform_deletions: bool = True


class Outputs(_Strict):
    sink: str = "local_parquet"
    path: str = "./data"
    options: dict[str, Any] = Field(default_factory=dict)


class ProjectSpec(_Strict):
    spec_version: Literal[1] = SPEC_VERSION
    project: Project = Field(default_factory=Project)
    sources: list[Source] = Field(min_length=1)
    population: Population = Field(default_factory=Population)
    privacy: Privacy = Field(default_factory=Privacy)
    retention: Retention = Field(default_factory=Retention)
    outputs: Outputs = Field(default_factory=Outputs)

    def to_data(self) -> dict[str, Any]:
        """JSON-mode dump. An unused `privacy.named_accounts` is omitted, so specs that do not
        name accounts keep the hash (and YAML) they had before the option existed."""
        data = self.model_dump(mode="json")
        if self.privacy.named_accounts.is_default:
            data["privacy"].pop("named_accounts", None)
        return data

    def canonical_json(self) -> str:
        return json.dumps(self.to_data(), sort_keys=True, separators=(",", ":"))

    def spec_hash(self) -> str:
        """Stable SHA-256 over the canonical JSON form; independent of YAML formatting."""
        return hashlib.sha256(self.canonical_json().encode("utf-8")).hexdigest()


def load_spec(path: str | Path) -> ProjectSpec:
    with open(path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"{path}: spec must be a YAML mapping")
    return ProjectSpec.model_validate(data)


def dump_spec(spec: ProjectSpec, path: str | Path) -> None:
    Path(path).write_text(
        yaml.safe_dump(spec.to_data(), sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )
