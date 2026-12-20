"""Platform rules and institutional policy: compliance as versioned data."""

from __future__ import annotations

import hashlib
import os
import re
from datetime import date
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

REVIEW_WARN_DAYS = 90
REVIEW_FAIL_DAYS = 180


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CostModel(_Strict):
    """Which API methods a collection run calls, used to estimate quota consumption.

    per_target: called once per target; per_items: paged over the items of each target;
    per_children: record type -> method paged over the children of each item.
    """

    per_target: list[str] = Field(default_factory=list)
    per_items: list[str] = Field(default_factory=list)
    per_children: dict[str, str] = Field(default_factory=dict)


class Limits(_Strict):
    daily_quota_units: int | None = None
    quota_reset_timezone: str = "UTC"
    method_costs: dict[str, int] = Field(default_factory=dict)
    separate_buckets: dict[str, int] = Field(default_factory=dict)
    page_sizes: dict[str, int] = Field(default_factory=dict)
    requests_per_second: float | None = None
    # Calls (any method) per ISO week / calendar month in quota_reset_timezone, for platforms
    # whose quota is not daily (e.g. {week: 4000}). Enforced by QuotaLedger alongside daily units.
    period_quotas: dict[Literal["week", "month"], int] = Field(default_factory=dict)
    honor_flood_wait: bool = False
    cost_model: CostModel = Field(default_factory=CostModel)


class RetentionRules(_Strict):
    max_days: int | None = None
    must_refresh_or_delete_days: int | None = None
    honor_deletions_required: bool = False
    deletion_request_days: int | None = None


class RecordTypeRules(_Strict):
    key_fields: list[str]
    allowed_fields: list[str]
    identifier_fields: list[str] = Field(default_factory=list)
    free_text_fields: list[str] = Field(default_factory=list)
    # Identifier fields whose value may be kept readable when it exactly matches an account the
    # spec lists in privacy.named_accounts (and named_accounts.permitted is true). Fields that can
    # hold individuals' ids in a form indistinguishable from institutions' are never listed.
    named_account_fields: list[str] = Field(default_factory=list)

    @property
    def identifier_key_fields(self) -> list[str]:
        """Key fields that are identifiers: the record key embeds them, so it is pseudonymized
        too, and the record can then no longer be looked up for platform deletion checks."""
        return [f for f in self.key_fields if f in self.identifier_fields]

    @model_validator(mode="after")
    def _subsets(self) -> RecordTypeRules:
        allowed = set(self.allowed_fields)
        for name in ("key_fields", "identifier_fields", "free_text_fields"):
            extra = set(getattr(self, name)) - allowed
            if extra:
                raise ValueError(f"{name} not in allowed_fields: {sorted(extra)}")
        not_ids = set(self.named_account_fields) - set(self.identifier_fields)
        if not_ids:
            raise ValueError(f"named_account_fields not in identifier_fields: {sorted(not_ids)}")
        return self


class ProgramRules(_Strict):
    status: Literal["active", "needs_review"] = "needs_review"
    notes: str = ""
    retention: RetentionRules | None = None
    limits: Limits | None = None


class Review(_Strict):
    """A person's sign-off (or withdrawal) on a platform's rules and terms. Append-only."""

    decision: Literal["approved", "revoked"]
    reviewer: str = Field(min_length=2)
    date: date
    note: str = Field(min_length=10)
    # SHA-256 of the rules file content the reviewer saw, excluding the `reviews:` block
    # (see rules_content_sha256). Written by `cct rules approve`. Reviews recorded before this
    # field existed have none; they are accepted with a warning until re-approved.
    content_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class NamedAccountsRule(_Strict):
    """Whether a spec may keep listed institutional accounts' identifiers readable.

    Absent means not permitted (fail closed). `permitted: true` must be cited
    (citations["named_accounts.permitted"]) with the clause or documentation it rests on.
    """

    permitted: bool = False
    notes: str = ""


SharingMode = Literal["ids_only", "aggregates_only", "fields", "none"]
SignoffState = Literal["none", "revoked", "placeholder", "stale", "legacy", "pinned"]

PLACEHOLDER_NAMES = {"your full name", "full name", "name", "your name", "reviewer"}
_TEMPLATE = re.compile(r"<[^<>\n]{1,80}>")


def is_placeholder_review(reviewer: str, note: str) -> bool:
    """True if a sign-off still carries example text: a template name, a `<...>` slot, or a
    note that trails off. Such a sign-off shows no person actually reviewed anything."""
    note = note.strip()
    return (
        reviewer.strip().lower() in PLACEHOLDER_NAMES
        or bool(_TEMPLATE.search(note))
        or bool(_TEMPLATE.search(reviewer))
        or note.endswith(("...", "…"))
    )


class SharingRules(_Strict):
    """What a platform's terms let researchers redistribute from collected data.

    public: what may go in an openly published replication package.
      ids_only        - content IDs only, so others can rehydrate through the API
      aggregates_only - aggregate statistics (e.g. daily record counts) only
      fields          - the record-type fields listed in public_fields
      none            - nothing beyond what is printed in the paper
    controlled_access: whether full pseudonymized data may be deposited with a
      controlled-access archive (e.g. ICPSR) under a data-use agreement.
    citations: the clause URL for each value (keys: public, controlled_access, and
      public_fields when public is "fields").
    """

    public: SharingMode
    public_fields: dict[str, list[str]] = Field(default_factory=dict)
    controlled_access: bool = False
    notes: str = ""
    sources: list[str] = Field(min_length=1)
    citations: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _fields_only_for_fields_mode(self) -> SharingRules:
        if self.public == "fields" and not any(self.public_fields.values()):
            raise ValueError("sharing.public is 'fields' but public_fields is empty")
        if self.public != "fields" and self.public_fields:
            raise ValueError("sharing.public_fields is only allowed when public is 'fields'")
        return self


class PlatformRules(_Strict):
    platform: str
    status: Literal["active", "needs_review"] = "needs_review"
    last_reviewed: date
    sources: list[str] = Field(min_length=1)
    limits: Limits = Field(default_factory=Limits)
    retention: RetentionRules = Field(default_factory=RetentionRules)
    data_on_people: bool = True
    prohibited_uses: list[str] = Field(default_factory=list)
    record_types: dict[str, RecordTypeRules] = Field(min_length=1)
    default_record_type: str
    target_kinds: list[str] = Field(min_length=1)
    prohibited: list[str] = Field(default_factory=list)
    programs: dict[str, ProgramRules] = Field(default_factory=dict)
    citations: dict[str, str] = Field(default_factory=dict)
    notes: str = ""
    # Redistribution terms for replication packages (`cct export`). Absent means fail closed:
    # the platform's data is left out of public and controlled-access packages.
    sharing: SharingRules | None = None
    # May specs name listed institutional accounts instead of pseudonymizing them?
    named_accounts: NamedAccountsRule = Field(default_factory=NamedAccountsRule)
    # Sign-off history, oldest first. `status: active` requires the latest to be "approved".
    reviews: list[Review] = Field(default_factory=list)

    # Not part of the YAML; filled by the loader for provenance.
    file_sha256: str | None = Field(default=None, exclude=True)
    # Hash of the file without its `reviews:` block; compared with Review.content_sha256.
    content_sha256: str | None = Field(default=None, exclude=True)

    @model_validator(mode="after")
    def _default_type_exists(self) -> PlatformRules:
        if self.default_record_type not in self.record_types:
            raise ValueError(
                f"default_record_type {self.default_record_type!r} not in record_types"
            )
        return self

    @model_validator(mode="after")
    def _public_fields_known(self) -> PlatformRules:
        if self.sharing is None:
            return self
        for rtype, fields in self.sharing.public_fields.items():
            rt = self.record_types.get(rtype)
            if rt is None:
                raise ValueError(f"sharing.public_fields names unknown record type {rtype!r}")
            unknown = set(fields) - set(rt.allowed_fields)
            if unknown:
                raise ValueError(f"sharing.public_fields.{rtype} not allowed: {sorted(unknown)}")
            ids = set(fields) & set(rt.identifier_fields)
            if ids:
                raise ValueError(
                    f"sharing.public_fields.{rtype} lists identifier fields {sorted(ids)}; "
                    "identifiers are never published"
                )
        return self

    @property
    def signoff_state(self) -> SignoffState:
        """none: never approved; revoked: latest review withdraws; stale: the approved content
        hash differs from the file now; legacy: approved without a content hash; pinned: the
        approval covers exactly the current content."""
        if not self.reviews:
            return "none"
        last = self.reviews[-1]
        if last.decision != "approved":
            return "revoked"
        if is_placeholder_review(last.reviewer, last.note):
            return "placeholder"
        if last.content_sha256 is None:
            return "legacy"
        if self.content_sha256 is None or last.content_sha256 != self.content_sha256:
            return "stale"
        return "pinned"

    @property
    def signoff(self) -> Review | None:
        """The latest review if it approves the rules as they are now, else None.

        A sign-off pinned to different content (the file was edited after approval) does not
        count. A legacy sign-off without a content hash still counts, with a warning."""
        if self.signoff_state in ("pinned", "legacy"):
            return self.reviews[-1]
        return None

    def age_days(self, today: date) -> int:
        return (today - self.last_reviewed).days

    def effective_retention(self, program: str | None) -> RetentionRules:
        if program and program in self.programs and self.programs[program].retention:
            r = self.programs[program].retention
            assert r is not None
            return r
        return self.retention

    def effective_limits(self, program: str | None) -> Limits:
        if program and program in self.programs and self.programs[program].limits:
            lim = self.programs[program].limits
            assert lim is not None
            return lim
        return self.limits


class InstitutionPolicy(_Strict):
    institution: str
    last_reviewed: date
    sources: list[str] = Field(min_length=1)
    max_retention_days: int | None = None
    require_irb_for_human_subjects: bool = True
    require_pseudonymization: bool = True
    # May projects keep original record keys in a deletion-lookup vault outside the dataset?
    allow_deletion_lookup_vault: bool = False
    allowed_sinks: list[str] = Field(default_factory=lambda: ["local_parquet"])
    heightened_review_regions: list[str] = Field(default_factory=list)
    citations: dict[str, str] = Field(default_factory=dict)

    file_sha256: str | None = Field(default=None, exclude=True)


# ---------------------------------------------------------------------------
# Loading


def default_rules_dir() -> Path:
    """Resolve the rules directory: $CCT_RULES_DIR, repo checkout, then bundled copy."""
    env = os.environ.get("CCT_RULES_DIR")
    if env:
        return Path(env)
    pkg = Path(__file__).resolve().parent.parent
    repo = pkg.parent / "rules"
    if repo.is_dir():
        return repo
    return pkg / "_bundled_rules"


def _read_yaml(path: Path) -> tuple[dict[str, Any], str]:
    raw = path.read_bytes()
    data = yaml.safe_load(raw)
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a YAML mapping")
    return data, hashlib.sha256(raw).hexdigest()


_SIGNOFF_COMMENT = re.compile(r"^# Sign-off history\b")
_TOP_LEVEL = re.compile(r"^[A-Za-z_]")


def rules_content_sha256(text: str) -> str:
    """SHA-256 of a rules file's text with the `reviews:` block removed.

    This is what a reviewer signs: every rule value, citation and comment. The `reviews:`
    entries (indented lines from its top-level key to the next top-level key or end of file)
    and the "# Sign-off history" comment that `cct rules approve` writes are excluded, so
    appending a review does not change the hash but any other edit does. Line endings and
    trailing blank lines are normalized.
    """
    out: list[str] = []
    in_reviews = False
    for line in text.replace("\r\n", "\n").split("\n"):
        if in_reviews:
            if _TOP_LEVEL.match(line):
                in_reviews = False
            elif not (line.startswith("#") and not _SIGNOFF_COMMENT.match(line)):
                continue  # review entries (indented) are excluded; column-0 comments count
        if re.match(r"^reviews:", line):
            in_reviews = True
            continue
        if _SIGNOFF_COMMENT.match(line):
            continue
        out.append(line.rstrip())
    body = "\n".join(out).strip("\n") + "\n"
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def load_platform_rules(path: Path) -> PlatformRules:
    data, digest = _read_yaml(path)
    rules = PlatformRules.model_validate(data)
    rules.file_sha256 = digest
    rules.content_sha256 = rules_content_sha256(path.read_text(encoding="utf-8"))
    return rules


def load_all_platform_rules(rules_dir: Path | None = None) -> dict[str, PlatformRules]:
    base = (rules_dir or default_rules_dir()) / "platforms"
    out: dict[str, PlatformRules] = {}
    for path in sorted(base.glob("*.yaml")):
        rules = load_platform_rules(path)
        if rules.platform in out:
            raise ValueError(f"duplicate rules for platform {rules.platform!r}")
        out[rules.platform] = rules
    return out


def load_policy(path: Path) -> InstitutionPolicy:
    data, digest = _read_yaml(path)
    policy = InstitutionPolicy.model_validate(data)
    policy.file_sha256 = digest
    return policy


def find_policy(institution: str, rules_dir: Path | None = None) -> InstitutionPolicy | None:
    base = (rules_dir or default_rules_dir()) / "institutions"
    for path in sorted(base.glob("*.yaml")):
        policy = load_policy(path)
        if policy.institution.strip().casefold() == institution.strip().casefold():
            return policy
    return None


# ---------------------------------------------------------------------------
# Rules-file validation (used by `cct rules validate` and CI)


def _numeric_paths(prefix: str, obj: Any) -> list[str]:
    """Dotted paths of non-null numeric/bool leaves (and non-empty numeric maps)."""
    paths: list[str] = []
    if isinstance(obj, BaseModel):
        for name in type(obj).model_fields:
            paths += _numeric_paths(f"{prefix}.{name}", getattr(obj, name))
    elif isinstance(obj, dict):
        if obj and all(isinstance(v, int | float) for v in obj.values()):
            paths.append(prefix)
    elif isinstance(obj, bool):
        if obj:
            paths.append(prefix)
    elif isinstance(obj, int | float):
        paths.append(prefix)
    return paths


def validate_rules_file(rules: PlatformRules, today: date) -> list[str]:
    """Return problems: uncited numeric limits, non-https citations, stale/future reviews."""
    problems: list[str] = []
    for section in ("limits", "retention"):
        for path in _numeric_paths(section, getattr(rules, section)):
            if path not in rules.citations:
                problems.append(f"{rules.platform}: {path} has a value but no citation")
    if rules.prohibited_uses and "prohibited_uses" not in rules.citations:
        problems.append(f"{rules.platform}: prohibited_uses has no citation")
    for key, url in rules.citations.items():
        if not url.startswith("https://"):
            problems.append(f"{rules.platform}: citation for {key} is not an https URL")
    for url in rules.sources:
        if not url.startswith("https://"):
            problems.append(f"{rules.platform}: source {url} is not an https URL")
    state = rules.signoff_state
    if rules.status == "active" and state == "stale":
        last = rules.reviews[-1]
        problems.append(
            f"{rules.platform}: rules changed after {last.reviewer} signed off on {last.date}; "
            "the sign-off does not cover the current content. Re-approve with "
            f"`cct rules approve {rules.platform} --reviewer ... --note ...`"
        )
    elif rules.status == "active" and rules.signoff is None:
        problems.append(
            f"{rules.platform}: status is active but no person has signed off "
            "(run `cct rules approve`)"
        )
    problems += _sharing_problems(rules)
    if rules.named_accounts.permitted:
        if not rules.citations.get("named_accounts.permitted"):
            problems.append(f"{rules.platform}: named_accounts.permitted has no citation")
        if not any(rt.named_account_fields for rt in rules.record_types.values()):
            problems.append(
                f"{rules.platform}: named_accounts.permitted but no record type lists "
                "named_account_fields"
            )
    if rules.status == "active" and state == "placeholder":
        problems.append(
            f"{rules.platform}: the latest sign-off still has example text in its reviewer or "
            "note, so it shows no review; re-approve with your real name and conclusions"
        )
    for r in rules.reviews:
        if r.date > today:
            problems.append(f"{rules.platform}: review by {r.reviewer} is dated in the future")
    age = rules.age_days(today)
    if age < 0:
        problems.append(f"{rules.platform}: last_reviewed is in the future")
    elif age > REVIEW_FAIL_DAYS:
        problems.append(f"{rules.platform}: last_reviewed is {age} days old (> {REVIEW_FAIL_DAYS})")
    return problems


def _sharing_problems(rules: PlatformRules) -> list[str]:
    sh = rules.sharing
    if sh is None:
        return []
    p = rules.platform
    problems = [
        f"{p}: sharing source {url} is not an https URL"
        for url in sh.sources
        if not url.startswith("https://")
    ]
    needed = ["public", "controlled_access"] + (["public_fields"] if sh.public == "fields" else [])
    for key in needed:
        url = sh.citations.get(key)
        if not url:
            problems.append(f"{p}: sharing.{key} has no citation")
        elif not url.startswith("https://"):
            problems.append(f"{p}: citation for sharing.{key} is not an https URL")
    return problems


def rules_file_warnings(rules: PlatformRules) -> list[str]:
    """Non-blocking findings for `cct rules validate`."""
    warnings: list[str] = []
    if rules.signoff_state == "legacy":
        last = rules.reviews[-1]
        warnings.append(
            f"{rules.platform}: sign-off by {last.reviewer} on {last.date} has no content hash, "
            "so it cannot show which version of the file was reviewed; re-approve to pin the "
            "reviewed content"
        )
    if rules.sharing is None:
        warnings.append(
            f"{rules.platform}: no sharing rule; its data is left out of public and "
            "controlled-access replication packages"
        )
    return warnings
