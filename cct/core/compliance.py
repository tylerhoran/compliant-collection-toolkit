"""Check a ProjectSpec against platform rules and institutional policy.

The report has three categories:
- errors: block the build (fail closed)
- warnings: surfaced to the researcher; do not block
- questions: prompts fed back into intake
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import date
from enum import StrEnum

from pydantic import BaseModel, Field

from cct.core.named import bluesky_domain_handle, normalize_listed
from cct.core.rules import (
    REVIEW_FAIL_DAYS,
    REVIEW_WARN_DAYS,
    InstitutionPolicy,
    PlatformRules,
    RetentionRules,
)
from cct.core.spec import IRBStatus, ProjectSpec, Source


class Severity(StrEnum):
    ERROR = "error"
    WARNING = "warning"
    QUESTION = "question"


class Finding(BaseModel):
    code: str
    message: str
    path: str = ""


class Report(BaseModel):
    spec_hash: str
    checked_on: date
    errors: list[Finding] = Field(default_factory=list)
    warnings: list[Finding] = Field(default_factory=list)
    questions: list[Finding] = Field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    def add(self, severity: Severity, code: str, message: str, path: str = "") -> None:
        bucket = {
            Severity.ERROR: self.errors,
            Severity.WARNING: self.warnings,
            Severity.QUESTION: self.questions,
        }[severity]
        finding = Finding(code=code, message=message, path=path)
        if finding not in bucket:
            bucket.append(finding)

    def codes(self, severity: Severity) -> set[str]:
        bucket = {
            Severity.ERROR: self.errors,
            Severity.WARNING: self.warnings,
            Severity.QUESTION: self.questions,
        }[severity]
        return {f.code for f in bucket}


E, W, Q = Severity.ERROR, Severity.WARNING, Severity.QUESTION


def check(
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    today: date | None = None,
) -> Report:
    today = today or date.today()
    report = Report(spec_hash=spec.spec_hash(), checked_on=today)

    _check_project(spec, policy, rules, report)
    _check_population(spec, policy, report)
    _check_privacy_global(spec, policy, report)
    for i, source in enumerate(spec.sources):
        _check_source(spec, i, source, rules.get(source.platform), policy, report, today)
    _check_policy(spec, policy, report, today)
    _check_vault_used(spec, rules, report)
    _check_named_accounts(spec, rules, report)
    return report


# ---------------------------------------------------------------------------


def _check_project(
    spec: ProjectSpec,
    policy: InstitutionPolicy | None,
    rules: Mapping[str, PlatformRules],
    report: Report,
) -> None:
    proj = spec.project
    for name in ("title", "research_question", "pi", "institution"):
        if not getattr(proj, name).strip():
            report.add(
                Q, "project_field_missing", f"Please provide project.{name}.", f"project.{name}"
            )

    on_people = any(rules[s.platform].data_on_people for s in spec.sources if s.platform in rules)
    irb_required = policy.require_irb_for_human_subjects if policy else True
    if on_people and irb_required and proj.irb.status == IRBStatus.NONE:
        report.add(
            E,
            "irb_none",
            "IRB status is 'none' but this project collects data about people. Submit to your IRB "
            "(status 'pending') or record an exemption determination before building.",
            "project.irb.status",
        )
    if proj.irb.status == IRBStatus.PENDING:
        report.add(
            W,
            "irb_pending",
            "IRB review is pending. Do not begin collection until approval or exemption.",
            "project.irb.status",
        )
    if proj.irb.status in (IRBStatus.APPROVED, IRBStatus.EXEMPT) and not proj.irb.protocol_id:
        report.add(
            W,
            "irb_protocol_id_missing",
            f"IRB status is '{proj.irb.status}' but no protocol_id is recorded.",
            "project.irb.protocol_id",
        )
    if not proj.intended_uses:
        report.add(
            Q,
            "intended_uses_missing",
            "How will the data be used (e.g. descriptive_analysis, network_analysis, "
            "ml_training)? Some platforms prohibit certain uses.",
            "project.intended_uses",
        )


def _check_population(spec: ProjectSpec, policy: InstitutionPolicy | None, report: Report) -> None:
    pop = spec.population
    if pop.includes_minors == "unknown":
        report.add(
            W,
            "minors_unknown",
            "It is unknown whether the population includes minors.",
            "population.includes_minors",
        )
        report.add(
            Q,
            "minors_unknown",
            "Could the accounts or content you collect belong to people under 18? IRBs treat "
            "minors as a vulnerable population.",
            "population.includes_minors",
        )
    elif pop.includes_minors is True:
        report.add(
            W,
            "minors_included",
            "Population includes minors; expect additional IRB scrutiny and safeguards.",
            "population.includes_minors",
        )
    if not pop.regions:
        report.add(
            Q,
            "regions_missing",
            "Where are the people in your data likely located? Some regions (e.g. EU/UK) trigger "
            "data-protection requirements.",
            "population.regions",
        )
    if policy:
        hits = {r.upper() for r in pop.regions} & {
            r.upper() for r in policy.heightened_review_regions
        }
        if hits:
            report.add(
                W,
                "heightened_review_region",
                f"Population includes {sorted(hits)}; your institution requires heightened review "
                "(e.g. a GDPR data-protection impact assessment).",
                "population.regions",
            )


def _check_privacy_global(
    spec: ProjectSpec, policy: InstitutionPolicy | None, report: Report
) -> None:
    priv = spec.privacy
    if priv.deletion_lookup_vault and policy and not policy.allow_deletion_lookup_vault:
        report.add(
            E,
            "deletion_vault_policy",
            f"{policy.institution} policy does not allow a deletion-lookup vault (original record "
            "keys kept outside the dataset).",
            "privacy.deletion_lookup_vault",
        )
    if priv.retain_raw_identifiers:
        if not (priv.raw_identifier_justification or "").strip():
            report.add(
                E,
                "raw_identifiers_unjustified",
                "retain_raw_identifiers is true without raw_identifier_justification.",
                "privacy.retain_raw_identifiers",
            )
        if policy and policy.require_pseudonymization:
            report.add(
                E,
                "raw_identifiers_policy",
                f"{policy.institution} policy requires pseudonymization; raw identifiers may not "
                "be retained.",
                "privacy.retain_raw_identifiers",
            )


def _check_source(
    spec: ProjectSpec,
    i: int,
    source: Source,
    rules: PlatformRules | None,
    policy: InstitutionPolicy | None,
    report: Report,
    today: date,
) -> None:
    p = f"sources[{i}]"
    if rules is None:
        report.add(
            E,
            "unknown_platform",
            f"No rules file for platform {source.platform!r}. Add rules/platforms/"
            f"{source.platform}.yaml (status: needs_review) before collecting.",
            f"{p}.platform",
        )
        return
    if rules.status != "active":
        report.add(
            E,
            "platform_needs_review",
            f"Platform {rules.platform!r} rules have status {rules.status!r}; builds are blocked.",
            f"{p}.platform",
        )
    elif rules.signoff_state == "placeholder":
        last = rules.reviews[-1]
        report.add(
            E,
            "platform_review_placeholder",
            f"Platform {rules.platform!r}: the latest sign-off ({last.date}) still contains "
            "example text instead of a real reviewer and conclusion, so it does not count. "
            f"Run `cct rules approve {rules.platform} --reviewer ... --note ...` with real ones.",
            f"{p}.platform",
        )
    elif rules.signoff_state == "stale":
        last = rules.reviews[-1]
        report.add(
            E,
            "platform_review_stale",
            f"Platform {rules.platform!r} rules changed after {last.reviewer} signed them off on "
            f"{last.date}; the sign-off does not cover the current content. A reviewer must "
            f"re-read the file and run `cct rules approve {rules.platform} --reviewer ... "
            "--note ...`.",
            f"{p}.platform",
        )
    elif rules.signoff is None:
        report.add(
            E,
            "platform_review_unsigned",
            f"Platform {rules.platform!r} is marked active but no person has signed off its "
            "rules and terms. A reviewer must run `cct rules approve "
            f"{rules.platform} --reviewer ... --note ...`.",
            f"{p}.platform",
        )

    if rules.status == "active" and rules.signoff_state == "legacy":
        report.add(
            W,
            "platform_review_unpinned",
            f"{rules.platform} sign-off has no content hash, so it cannot show which version of "
            "the rules file was reviewed; re-approve to pin the reviewed content.",
            f"{p}.platform",
        )

    age = rules.age_days(today)
    if age > REVIEW_FAIL_DAYS:
        report.add(
            E,
            "rules_stale",
            f"{rules.platform} rules were last reviewed {age} days ago (limit {REVIEW_FAIL_DAYS}).",
            f"{p}.platform",
        )
    elif age > REVIEW_WARN_DAYS:
        report.add(
            W,
            "rules_review_due",
            f"{rules.platform} rules were last reviewed {age} days ago; re-verify soon.",
            f"{p}.platform",
        )
    elif age < 0:
        report.add(E, "rules_future_review", f"{rules.platform} last_reviewed is in the future.")

    program = source.access_program
    if program:
        prog = rules.programs.get(program)
        if prog is None:
            report.add(
                E,
                "unknown_access_program",
                f"{rules.platform} has no access program {program!r}.",
                f"{p}.access_program",
            )
        elif prog.status != "active":
            report.add(
                E,
                "program_needs_review",
                f"{rules.platform} program {program!r} is {prog.status!r}: {prog.notes}",
                f"{p}.access_program",
            )

    # Prohibited uses
    banned = set(spec.project.intended_uses) & set(rules.prohibited_uses)
    if banned:
        report.add(
            E,
            "prohibited_use",
            f"{rules.platform} terms prohibit these intended uses: {sorted(banned)}.",
            "project.intended_uses",
        )

    # Targets
    for kind, values in source.targets.items():
        if kind not in rules.target_kinds:
            report.add(
                E,
                "target_kind_not_allowed",
                f"{rules.platform} does not support target kind {kind!r} "
                f"(allowed: {rules.target_kinds}).",
                f"{p}.targets.{kind}",
            )
        if not values:
            report.add(W, "empty_target_list", f"targets.{kind} is empty.", f"{p}.targets.{kind}")

    # Fields
    fields = source.fields_by_type(rules.default_record_type)
    if not any(fields.values()):
        report.add(E, "no_fields", f"No fields requested for {rules.platform}.", f"{p}.fields")
    pseudo = set(spec.privacy.pseudonymize)
    all_identifiers: set[str] = set()
    for rtype, flist in fields.items():
        rt = rules.record_types.get(rtype)
        if rt is None:
            report.add(
                E,
                "record_type_unknown",
                f"{rules.platform} has no record type {rtype!r} "
                f"(known: {sorted(rules.record_types)}).",
                f"{p}.fields.{rtype}",
            )
            continue
        not_allowed = [f for f in flist if f not in rt.allowed_fields]
        for f in not_allowed:
            report.add(
                E,
                "field_not_allowed",
                f"Field {f!r} is not allowed for {rules.platform} {rtype} records.",
                f"{p}.fields.{rtype}",
            )
        ids = [f for f in flist if f in rt.identifier_fields]
        all_identifiers.update(ids)
        for f in ids:
            if f not in pseudo and not spec.privacy.retain_raw_identifiers:
                report.add(
                    E,
                    "identifier_not_protected",
                    f"Identifier field {f!r} ({rules.platform} {rtype}) is collected but neither "
                    "pseudonymized nor approved for raw retention.",
                    "privacy.pseudonymize",
                )
                report.add(
                    Q,
                    "pseudonymize_identifier",
                    f"You're collecting {rtype}s with {f!r}. Do you need the identifier itself, or "
                    "would a consistent pseudonym (add it to privacy.pseudonymize) work?",
                    "privacy.pseudonymize",
                )
        free = [f for f in flist if f in rt.free_text_fields]
        if free:
            report.add(
                W,
                "free_text_pii",
                f"Free-text fields {free} ({rules.platform} {rtype}) may contain personal "
                "information (names, handles, contact details) that pseudonymization does not "
                "remove.",
                f"{p}.fields.{rtype}",
            )

    # Retention
    ret_rules = rules.effective_retention(program)
    ret = spec.retention
    if ret_rules.max_days is not None and (
        ret.delete_after_days is None or ret.delete_after_days > ret_rules.max_days
    ):
        report.add(
            E,
            "retention_exceeds_platform",
            f"{rules.platform} permits storing data for at most {ret_rules.max_days} days; "
            f"spec delete_after_days is {ret.delete_after_days}.",
            "retention.delete_after_days",
        )
    refresh_limit = ret_rules.must_refresh_or_delete_days
    if refresh_limit is not None:
        keep = ret.delete_after_days
        if (keep is None or keep > refresh_limit) and (
            ret.refresh_every_days is None or ret.refresh_every_days > refresh_limit
        ):
            report.add(
                E,
                "refresh_obligation",
                f"{rules.platform} data must be refreshed or deleted every {refresh_limit} days. "
                f"Set retention.delete_after_days <= {refresh_limit} or "
                f"retention.refresh_every_days <= {refresh_limit}.",
                "retention",
            )
    if ret_rules.honor_deletions_required and not ret.honor_platform_deletions:
        report.add(
            E,
            "deletions_must_be_honored",
            f"{rules.platform} terms require removing content deleted on the platform.",
            "retention.honor_platform_deletions",
        )
    elif ret.honor_platform_deletions and not spec.privacy.retain_raw_identifiers:
        _check_deletion_lookup(spec, rules, fields, ret_rules, p, report)
    if not ret_rules.honor_deletions_required and not ret.honor_platform_deletions:
        report.add(
            W,
            "deletions_not_honored",
            "honor_platform_deletions is false; deleted posts will persist in your dataset.",
            "retention.honor_platform_deletions",
        )
    if ret.delete_after_days is None:
        report.add(
            Q,
            "retention_unset",
            "How long do you need to keep the data? Set retention.delete_after_days.",
            "retention.delete_after_days",
        )

    # Pseudonymize list hygiene
    if all_identifiers or pseudo:
        collected = {f for fl in fields.values() for f in fl}
        for f in sorted(pseudo - collected):
            report.add(
                W,
                "pseudonymize_unused",
                f"privacy.pseudonymize lists {f!r} but it is not collected from {rules.platform}.",
                "privacy.pseudonymize",
            )

    _check_quota(source, rules, fields, report, p)


def _check_deletion_lookup(
    spec: ProjectSpec,
    rules: PlatformRules,
    fields: dict[str, list[str]],
    ret_rules: RetentionRules,
    p: str,
    report: Report,
) -> None:
    """Record keys that embed an identifier are pseudonymized, so the stored records can no
    longer be looked up on the platform. Deletions must then be honored by expiry instead."""
    blind = sorted(
        t for t in fields if t in rules.record_types and rules.record_types[t].identifier_key_fields
    )
    if not blind:
        return
    if spec.privacy.deletion_lookup_vault:
        report.add(
            W,
            "deletion_lookup_vault",
            f"{rules.platform} {blind} record keys embed identifiers. Their original keys will be "
            "kept in the deletion-lookup vault beside the pseudonymization key (outside the "
            "dataset, mode 0600) and used only for deletion checks. Describe the vault in your "
            "data-management plan and destroy it with the key.",
            f"{p}.retention",
        )
        return
    deadline = ret_rules.deletion_request_days or ret_rules.must_refresh_or_delete_days
    keep = spec.retention.delete_after_days
    if deadline is not None and keep is not None and keep <= deadline:
        report.add(
            W,
            "deletions_by_expiry",
            f"{rules.platform} {blind} record keys embed identifiers and are pseudonymized, so "
            f"platform deletions are not looked up; all data expires within {keep} days "
            f"(platform deadline {deadline} days), which honors them.",
            f"{p}.retention",
        )
        return
    report.add(
        E,
        "deletion_check_unavailable",
        f"{rules.platform} terms require removing deleted content, but {blind} record keys embed "
        f"identifiers ({', '.join(rules.record_types[blind[0]].identifier_key_fields)}) and are "
        "pseudonymized, so deletions cannot be checked. Set retention.delete_after_days to "
        f"{deadline if deadline is not None else 'a period the platform accepts'} or less, or "
        "enable privacy.deletion_lookup_vault (original keys kept outside the dataset, used only "
        "for deletion checks).",
        f"{p}.retention",
    )


def _check_vault_used(
    spec: ProjectSpec, rules: Mapping[str, PlatformRules], report: Report
) -> None:
    if not spec.privacy.deletion_lookup_vault or spec.privacy.retain_raw_identifiers:
        return
    for src in spec.sources:
        r = rules.get(src.platform)
        if r is None:
            continue
        for t in src.fields_by_type(r.default_record_type):
            if t in r.record_types and r.record_types[t].identifier_key_fields:
                return
    report.add(
        W,
        "deletion_lookup_vault_unused",
        "privacy.deletion_lookup_vault is set, but no source has record keys that embed "
        "identifiers; no vault will be created.",
        "privacy.deletion_lookup_vault",
    )


def _check_named_accounts(
    spec: ProjectSpec, rules: Mapping[str, PlatformRules], report: Report
) -> None:
    """privacy.named_accounts: justified, permitted by the platform rules, well-formed, and
    flagged for IRB review. Fails closed: a platform whose rules do not permit naming blocks."""
    named = spec.privacy.named_accounts
    if not named.used:
        return
    path = "privacy.named_accounts"
    if not (named.justification or "").strip():
        report.add(
            E,
            "named_accounts_unjustified",
            "privacy.named_accounts lists accounts to keep readable but gives no justification. "
            "Say why naming these accounts is necessary (it goes into the IRB draft).",
            f"{path}.justification",
        )
    sources = {s.platform: s for s in spec.sources}
    total = 0
    for platform, entries in named.accounts.items():
        p = f"{path}.accounts.{platform}"
        total += len(entries)
        r = rules.get(platform)
        if r is None or not r.named_accounts.permitted:
            report.add(
                E,
                "named_accounts_not_permitted",
                f"The {platform} rules do not permit keeping named institutional accounts "
                "readable"
                + (f" ({r.named_accounts.notes.strip()})" if r and r.named_accounts.notes else "")
                + f"; remove {platform} from {path}.accounts so its identifiers stay "
                "pseudonymized.",
                p,
            )
            continue
        bad = [e for e in entries if normalize_listed(platform, e) is None]
        if bad:
            report.add(
                E,
                "named_account_invalid",
                f"{platform} named accounts {bad} are not valid handles or ids; matching is exact, "
                "so each entry must be a single account handle or id.",
                p,
            )
        src = sources.get(platform)
        if src is None:
            report.add(
                W,
                "named_accounts_unused",
                f"{path}.accounts lists {platform}, but the spec collects nothing from it.",
                p,
            )
            continue
        fields = src.fields_by_type(r.default_record_type)
        nameable = {
            f
            for t, fl in fields.items()
            if t in r.record_types
            for f in fl
            if f in r.record_types[t].named_account_fields
        } & set(spec.privacy.pseudonymize)
        if not nameable and not spec.privacy.retain_raw_identifiers:
            report.add(
                W,
                "named_accounts_no_effect",
                f"No pseudonymized {platform} field can hold a named account, so the list "
                "changes nothing for this platform.",
                p,
            )
        if platform == "bluesky":
            weak = [e for e in entries if not e.strip().startswith("did:")]
            weak = [e for e in weak if not bluesky_domain_handle(e)]
            if weak:
                report.add(
                    W,
                    "named_account_unverified",
                    f"Bluesky accounts {weak} do not use their organization's own domain as "
                    "handle, so the handle alone does not show they are institutional. Confirm "
                    "each is the organization's official account.",
                    p,
                )
    report.add(
        W,
        "named_accounts_irb_review",
        f"{total} account(s) will be stored by name instead of a pseudonym. Your IRB must review "
        "this list and the justification; individuals and unlisted accounts stay pseudonymized.",
        path,
    )
    report.add(
        Q,
        "named_accounts_confirm",
        "Is every account in privacy.named_accounts an organization's official account (not a "
        "person's, and not a personal account of a journalist or official)? Remove any that are "
        "not; they will then be pseudonymized like everyone else.",
        path,
    )


def _check_quota(
    source: Source,
    rules: PlatformRules,
    fields: dict[str, list[str]],
    report: Report,
    p: str,
) -> None:
    limits = rules.effective_limits(source.access_program)
    daily = limits.daily_quota_units
    if daily is None:
        return
    vol = source.expected_volume
    if vol is None or vol.items_per_target is None:
        report.add(
            Q,
            "volume_unknown",
            "Roughly how many items (e.g. videos) per target do you expect in the window, and how "
            "many comments per item? This lets us check the daily API quota.",
            f"{p}.expected_volume",
        )
        return
    est = estimate_quota_units(source, rules, fields)
    days_needed = est / daily if daily else math.inf
    if days_needed > 1:
        report.add(
            W,
            "quota_budget_exceeded",
            f"Estimated {est:,} {rules.platform} quota units exceed the daily quota of {daily:,}; "
            f"collection will take about {math.ceil(days_needed)} days (resumes automatically).",
            f"{p}.expected_volume",
        )


def estimate_quota_units(
    source: Source, rules: PlatformRules, fields: dict[str, list[str]] | None = None
) -> int:
    """Estimate quota units for one source using method costs and page sizes from the rules.

    The estimate follows the rules file's cost_model: per-target calls, paged item calls, and
    paged child-record calls (e.g. comments) for each requested child record type.
    """
    limits = rules.effective_limits(source.access_program)
    fields = fields or source.fields_by_type(rules.default_record_type)
    vol = source.expected_volume
    if vol is None or vol.items_per_target is None:
        return 0
    costs, pages = limits.method_costs, limits.page_sizes
    n_targets = sum(len(v) for v in source.targets.values())
    items = vol.items_per_target

    def calls(method: str, n: int) -> int:
        size = max(pages.get(method, 1), 1)
        return costs.get(method, 0) * max(math.ceil(n / size), 1 if n else 0)

    model = limits.cost_model
    per_target = sum(costs.get(m, 0) for m in model.per_target)
    per_target += sum(calls(m, items) for m in model.per_items)
    if vol.children_per_item:
        for rtype, method in model.per_children.items():
            if rtype in fields:
                per_target += calls(method, vol.children_per_item) * items
    return per_target * n_targets


def _check_policy(
    spec: ProjectSpec, policy: InstitutionPolicy | None, report: Report, today: date
) -> None:
    if policy is None:
        report.add(
            E,
            "no_institution_policy",
            f"No institution policy found for {spec.project.institution!r}. Add "
            "rules/institutions/<name>.yaml or pass --policy.",
            "project.institution",
        )
        return
    age = (today - policy.last_reviewed).days
    if age > REVIEW_FAIL_DAYS:
        report.add(
            E,
            "policy_stale",
            f"Institution policy last reviewed {age} days ago (limit {REVIEW_FAIL_DAYS}).",
        )
    elif age > REVIEW_WARN_DAYS:
        report.add(W, "policy_review_due", f"Institution policy last reviewed {age} days ago.")
    if spec.outputs.sink not in policy.allowed_sinks:
        report.add(
            E,
            "sink_not_allowed",
            f"Sink {spec.outputs.sink!r} is not allowed by {policy.institution} policy "
            f"(allowed: {policy.allowed_sinks}).",
            "outputs.sink",
        )
    if policy.max_retention_days is not None and (
        spec.retention.delete_after_days is None
        or spec.retention.delete_after_days > policy.max_retention_days
    ):
        report.add(
            E,
            "retention_exceeds_policy",
            f"{policy.institution} policy permits at most {policy.max_retention_days} days of "
            f"retention; spec has {spec.retention.delete_after_days}.",
            "retention.delete_after_days",
        )
