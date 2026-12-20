"""Which data each package tier may contain, decided only from the rules files.

Nothing here is hard-coded per platform: the `sharing` section of each rules file decides the
public and controlled tiers, and fails closed when it is absent. The same functions are used to
build a package and to verify it later against the rules as they are then.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from cct.core.pipeline import KEY_KEY, PROVENANCE_KEY
from cct.core.rules import PlatformRules
from cct.core.spec import ProjectSpec

Tier = Literal["public", "controlled", "team"]
TIERS: tuple[Tier, ...] = ("public", "controlled", "team")

# What a platform contributes to a package.
Mode = Literal["ids_only", "aggregates_only", "fields", "full_pseudonymized", "excluded"]

AGGREGATE_COLUMNS = ["date", "record_type", "n_records"]
# Preferred event-time columns for daily counts, in order; otherwise the first timestamp/date.
_DATE_PREFERENCE = ("published_at", "created_at", "create_time", "date", "publish_date")
_NOT_EVENT_TIME = ("edit", "indexed", "updated")


@dataclass
class PlatformDecision:
    platform: str
    tier: Tier
    mode: Mode
    reason: str
    citation: str | None = None

    @property
    def included(self) -> bool:
        return self.mode != "excluded"

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["included"] = self.included
        return d


def decide(platform: str, rules: PlatformRules | None, tier: Tier) -> PlatformDecision:
    """Decide what `platform` contributes to a package of `tier`. Fails closed."""
    if rules is None:
        return PlatformDecision(platform, tier, "excluded", "no rules file for this platform")
    if tier == "team":
        return PlatformDecision(
            platform,
            tier,
            "full_pseudonymized",
            "internal team handoff: everything the spec allowed to be stored, pseudonymized",
        )
    sh = rules.sharing
    if sh is None:
        return PlatformDecision(
            platform,
            tier,
            "excluded",
            f"rules/platforms/{platform}.yaml has no `sharing` rule; without a cited "
            "redistribution clause the data is left out (fail closed)",
        )
    if rules.signoff_state != "pinned":
        return PlatformDecision(
            platform,
            tier,
            "excluded",
            f"the sharing rule is not covered by a sign-off pinned to the current "
            f"rules/platforms/{platform}.yaml (sign-off is {rules.signoff_state}); a reviewer "
            f"must run `cct rules approve {platform}` before its data can be shared",
        )
    if tier == "controlled":
        cite = sh.citations.get("controlled_access")
        if not sh.controlled_access:
            return PlatformDecision(
                platform,
                tier,
                "excluded",
                "platform terms do not permit depositing record-level data with a "
                "controlled-access archive",
                cite,
            )
        return PlatformDecision(
            platform,
            tier,
            "full_pseudonymized",
            "platform terms permit a controlled-access deposit under a data-use agreement",
            cite,
        )
    cite = sh.citations.get("public")
    if sh.public == "none":
        return PlatformDecision(
            platform, tier, "excluded", "platform terms do not permit public redistribution", cite
        )
    reasons = {
        "ids_only": "platform terms permit publishing content IDs only (others rehydrate them)",
        "aggregates_only": "platform terms do not permit redistributing records; aggregate "
        "counts only",
        "fields": "platform terms permit publishing the fields listed in sharing.public_fields",
    }
    return PlatformDecision(platform, tier, sh.public, reasons[sh.public], cite)


@dataclass
class ColumnPlan:
    """Columns of one stored record type that go into a package, and why others do not."""

    keep: list[str] = field(default_factory=list)
    dropped: dict[str, str] = field(default_factory=dict)
    excluded_reason: str | None = None  # the whole record type is left out


def raw_identifier_columns(
    spec: ProjectSpec, rules: PlatformRules, rtype: str, columns: list[str]
) -> dict[str, str]:
    """Stored columns that hold raw (not pseudonymized) identifiers. Never exported."""
    rt = rules.record_types.get(rtype)
    if rt is None:
        return {}
    pseudo = set(spec.privacy.pseudonymize)
    out = {
        c: "raw identifier (not pseudonymized); never exported"
        for c in columns
        if c in rt.identifier_fields and c not in pseudo
    }
    if KEY_KEY in columns and rt.identifier_key_fields and spec.privacy.retain_raw_identifiers:
        out[KEY_KEY] = "record key embeds a raw identifier; never exported"
    return out


def plan_columns(
    decision: PlatformDecision,
    spec: ProjectSpec,
    rules: PlatformRules,
    rtype: str,
    columns: list[str],
) -> ColumnPlan:
    """Columns of a stored table that the decision allows (record-level modes only)."""
    plan = ColumnPlan()
    if not decision.included:
        plan.excluded_reason = decision.reason
        return plan
    rt = rules.record_types.get(rtype)
    if rt is None:
        plan.excluded_reason = f"record type {rtype!r} is not in the current rules"
        return plan
    raw = raw_identifier_columns(spec, rules, rtype, columns)
    pseudo = set(spec.privacy.pseudonymize)
    if decision.mode == "full_pseudonymized":
        allowed = [c for c in columns if c not in raw]
    elif decision.mode == "fields":
        assert rules.sharing is not None
        listed = rules.sharing.public_fields.get(rtype)
        if not listed:
            plan.excluded_reason = f"sharing.public_fields lists no {rtype} fields"
            return plan
        allowed = [c for c in columns if c in listed and c not in raw and c not in pseudo]
    elif decision.mode == "ids_only":
        id_cols = [f for f in rt.key_fields if f not in rt.identifier_fields and f not in pseudo]
        allowed = [c for c in columns if c in id_cols]
        if not allowed:
            plan.excluded_reason = (
                f"{rtype} record keys embed identifiers and are pseudonymized, so there is no "
                "public ID that others could rehydrate"
            )
            return plan
    else:  # aggregates are planned by aggregate_date_column
        plan.excluded_reason = "aggregates only"
        return plan
    plan.keep = allowed
    for c in columns:
        if c in allowed:
            continue
        if c in raw:
            plan.dropped[c] = raw[c]
        elif decision.mode == "fields":
            plan.dropped[c] = "not in sharing.public_fields"
        elif c in (KEY_KEY, PROVENANCE_KEY):
            plan.dropped[c] = "internal column; provenance is in manifest.json"
        else:
            plan.dropped[c] = "IDs-only tier"
    return plan


def aggregate_date_column(schema: dict[str, str], columns: list[str]) -> str | None:
    """The event-time column used for daily counts, or None (then only a total is given)."""
    for name in _DATE_PREFERENCE:
        if name in columns and schema.get(name) in ("timestamp", "date"):
            return name
    for name in columns:
        if schema.get(name) in ("timestamp", "date") and not any(
            w in name for w in _NOT_EVENT_TIME
        ):
            return name
    return None
