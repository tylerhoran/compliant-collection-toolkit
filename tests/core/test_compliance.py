"""One test per compliance rule, plus pass/fail of the example specs."""

from __future__ import annotations

from datetime import timedelta

import pytest

from cct.core.compliance import Severity, check, estimate_quota_units
from cct.core.rules import InstitutionPolicy, PlatformRules
from cct.core.spec import ProjectSpec
from tests.conftest import TODAY, mutate

E, W, Q = Severity.ERROR, Severity.WARNING, Severity.QUESTION


def run(
    spec: ProjectSpec,
    rules: dict[str, PlatformRules],
    policy: InstitutionPolicy | None,
    today=TODAY,
):
    return check(spec, rules, policy, today)


# --------------------------------------------------------------------- examples
def test_youtube_example_passes(yt_spec, rules, policy) -> None:
    report = run(yt_spec, rules, policy)
    assert report.ok, report.errors
    assert "minors_unknown" in report.codes(W)
    assert "minors_unknown" in report.codes(Q)
    assert "irb_pending" in report.codes(W)


def test_telegram_example_passes(tg_spec, rules, policy) -> None:
    assert run(tg_spec, rules, policy).ok


def test_youtube_example_fails_with_long_retention(yt_spec, rules, policy) -> None:
    bad = mutate(yt_spec, **{"retention.delete_after_days": 730})
    report = run(bad, rules, policy)
    assert not report.ok
    assert {"retention_exceeds_platform", "refresh_obligation"} <= report.codes(E)


# ----------------------------------------------------------------------- errors
def test_unknown_platform(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"sources.0.platform": "myspace"})
    assert "unknown_platform" in run(spec, rules, policy).codes(E)


def test_platform_needs_review(tg_spec, rules, policy) -> None:
    rules = dict(rules)
    rules["telegram"] = rules["telegram"].model_copy(update={"status": "needs_review"})
    assert "platform_needs_review" in run(tg_spec, rules, policy).codes(E)


def test_rules_stale_blocks(tg_spec, rules, policy) -> None:
    later = rules["telegram"].last_reviewed + timedelta(days=181)
    report = run(tg_spec, rules, policy.model_copy(update={"last_reviewed": later}), today=later)
    assert "rules_stale" in report.codes(E)


def test_rules_review_due_warns(tg_spec, rules, policy) -> None:
    later = rules["telegram"].last_reviewed + timedelta(days=100)
    report = run(tg_spec, rules, policy.model_copy(update={"last_reviewed": later}), today=later)
    assert report.ok
    assert "rules_review_due" in report.codes(W)


def test_field_not_allowed(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"sources.0.fields": ["message_id", "phone_number"]})
    report = run(spec, rules, policy)
    assert "field_not_allowed" in report.codes(E)
    assert any("phone_number" in e.message for e in report.errors)


def test_target_kind_not_allowed(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"sources.0.targets": {"private_chats": ["x"]}})
    assert "target_kind_not_allowed" in run(spec, rules, policy).codes(E)


def test_record_type_unknown(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"sources.0.fields": {"livechat": ["id"]}})
    assert "record_type_unknown" in run(spec, rules, policy).codes(E)


def test_no_fields(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"sources.0.fields": []})
    assert "no_fields" in run(spec, rules, policy).codes(E)


def test_identifier_not_protected_raises_error_and_question(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"privacy.pseudonymize": ["fwd_from_id"]})
    report = run(spec, rules, policy)
    assert "identifier_not_protected" in report.codes(E)
    assert "pseudonymize_identifier" in report.codes(Q)
    assert any("author_id" in q.message for q in report.questions)


def test_raw_identifiers_need_justification(tg_spec, rules) -> None:
    spec = mutate(tg_spec, **{"privacy.retain_raw_identifiers": True, "privacy.pseudonymize": []})
    report = run(spec, rules, None)
    assert "raw_identifiers_unjustified" in report.codes(E)


def test_raw_identifiers_blocked_by_policy(tg_spec, rules, policy) -> None:
    spec = mutate(
        tg_spec,
        **{
            "privacy.retain_raw_identifiers": True,
            "privacy.raw_identifier_justification": "need to re-contact",
        },
    )
    report = run(spec, rules, policy)
    assert "raw_identifiers_policy" in report.codes(E)
    assert "raw_identifiers_unjustified" not in report.codes(E)


def test_raw_identifiers_allowed_when_policy_permits(tg_spec, rules, policy) -> None:
    lenient = policy.model_copy(update={"require_pseudonymization": False})
    spec = mutate(
        tg_spec,
        **{
            "privacy.retain_raw_identifiers": True,
            "privacy.raw_identifier_justification": "linking to a consented panel",
            "privacy.pseudonymize": [],
        },
    )
    assert run(spec, rules, lenient).ok


def test_retention_exceeds_platform(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"retention.delete_after_days": 31})
    assert "retention_exceeds_platform" in run(spec, rules, policy).codes(E)


def test_refresh_obligation_satisfied_by_refresh(yt_spec, rules, policy) -> None:
    # Refreshing satisfies the 30-day refresh rule, but not the 30-day storage cap.
    spec = mutate(
        yt_spec, **{"retention.delete_after_days": 60, "retention.refresh_every_days": 30}
    )
    report = run(spec, rules, policy)
    assert "refresh_obligation" not in report.codes(E)
    assert "retention_exceeds_platform" in report.codes(E)


def test_deletions_must_be_honored(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"retention.honor_platform_deletions": False})
    assert "deletions_must_be_honored" in run(spec, rules, policy).codes(E)


def test_deletions_not_honored_is_warning_on_telegram(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"retention.honor_platform_deletions": False})
    report = run(spec, rules, policy)
    assert report.ok
    assert "deletions_not_honored" in report.codes(W)


def test_irb_none_blocks(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"project.irb.status": "none"})
    assert "irb_none" in run(spec, rules, policy).codes(E)


def test_irb_approved_without_protocol_warns(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"project.irb": {"status": "approved", "protocol_id": None}})
    report = run(spec, rules, policy)
    assert report.ok
    assert "irb_protocol_id_missing" in report.codes(W)
    assert "irb_pending" not in report.codes(W)


def test_prohibited_use(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"project.intended_uses": ["ml_training"]})
    report = run(spec, rules, policy)
    assert "prohibited_use" in report.codes(E)


def test_program_needs_review(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"sources.0.access_program": "researcher_program"})
    assert "program_needs_review" in run(spec, rules, policy).codes(E)


def test_unknown_program(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"sources.0.access_program": "vip"})
    assert "unknown_access_program" in run(spec, rules, policy).codes(E)


def test_no_institution_policy(tg_spec, rules) -> None:
    assert "no_institution_policy" in run(tg_spec, rules, None).codes(E)


def test_sink_not_allowed(tg_spec, rules, policy) -> None:
    strict = policy.model_copy(update={"allowed_sinks": ["s3_parquet"]})
    assert "sink_not_allowed" in run(tg_spec, rules, strict).codes(E)


def test_retention_exceeds_policy(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"retention.delete_after_days": 5000})
    assert "retention_exceeds_policy" in run(spec, rules, policy).codes(E)


def test_policy_stale(tg_spec, rules, policy) -> None:
    old = policy.model_copy(update={"last_reviewed": TODAY - timedelta(days=200)})
    assert "policy_stale" in run(tg_spec, rules, old).codes(E)


# --------------------------------------------------------------------- warnings
def test_free_text_pii_warning(tg_spec, rules, policy) -> None:
    assert "free_text_pii" in run(tg_spec, rules, policy).codes(W)


def test_minors_true_warns(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"population.includes_minors": True})
    report = run(spec, rules, policy)
    assert "minors_included" in report.codes(W)
    assert "minors_unknown" not in report.codes(Q)


def test_heightened_review_region(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"population.regions": ["eu", "US"]})
    assert "heightened_review_region" in run(spec, rules, policy).codes(W)


def test_quota_budget_exceeded(yt_spec, rules, policy) -> None:
    spec = mutate(
        yt_spec,
        **{"sources.0.expected_volume": {"items_per_target": 2000, "children_per_item": 5000}},
    )
    report = run(spec, rules, policy)
    assert report.ok
    assert "quota_budget_exceeded" in report.codes(W)


def test_quota_within_budget(yt_spec, rules, policy) -> None:
    assert "quota_budget_exceeded" not in run(yt_spec, rules, policy).codes(W)


def test_volume_unknown_question(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"sources.0.expected_volume": None})
    assert "volume_unknown" in run(spec, rules, policy).codes(Q)


def test_pseudonymize_unused(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"privacy.pseudonymize": ["author_id", "fwd_from_id", "user_handle"]})
    assert "pseudonymize_unused" in run(spec, rules, policy).codes(W)


# -------------------------------------------------------------------- questions
@pytest.mark.parametrize(
    ("path", "value", "code"),
    [
        ("project.title", "", "project_field_missing"),
        ("project.intended_uses", [], "intended_uses_missing"),
        ("population.regions", [], "regions_missing"),
        ("retention.delete_after_days", None, "retention_unset"),
    ],
)
def test_questions(tg_spec, rules, policy, path, value, code) -> None:
    spec = mutate(tg_spec, **{path: value})
    assert code in run(spec, rules, policy).codes(Q)


# ------------------------------------------------------------------------ quota
def test_estimate_quota_units(yt_spec, rules) -> None:
    # 1 channels.list + ceil(120/50)=3 playlistItems + 3 videos + 120 * ceil(200/100)=240 comments
    assert estimate_quota_units(yt_spec.sources[0], rules["youtube"]) == 247


def test_estimate_skips_comments_if_not_requested(yt_spec, rules) -> None:
    spec = mutate(yt_spec, **{"sources.0.fields": {"video": ["video_id"]}})
    assert estimate_quota_units(spec.sources[0], rules["youtube"]) == 7


# -------------------------------------------------- identifier-bearing record keys
def _bluesky_spec(vault: bool = False) -> ProjectSpec:
    from cct.core.spec import load_spec
    from tests.conftest import EXAMPLES

    spec = load_spec(EXAMPLES / "bluesky_pilot.yaml")
    return mutate(spec, **{"privacy.deletion_lookup_vault": vault})


def test_deletions_required_but_key_pseudonymized_blocks(rules, policy) -> None:
    rep = check(_bluesky_spec(), rules, policy, today=TODAY)
    assert "deletion_check_unavailable" in rep.codes(Severity.ERROR)


def test_deletion_lookup_vault_satisfies_deletion_duty(rules, policy) -> None:
    rep = check(_bluesky_spec(vault=True), rules, policy, today=TODAY)
    assert not rep.errors
    assert "deletion_lookup_vault" in rep.codes(Severity.WARNING)


def test_deletion_lookup_vault_needs_policy_approval(rules, policy) -> None:
    strict = policy.model_copy(update={"allow_deletion_lookup_vault": False})
    rep = check(_bluesky_spec(vault=True), rules, strict, today=TODAY)
    assert "deletion_vault_policy" in rep.codes(Severity.ERROR)


def test_deletion_lookup_vault_unused_warns(yt_spec, rules, policy) -> None:
    spec = mutate(yt_spec, **{"privacy.deletion_lookup_vault": True})
    rep = check(spec, rules, policy, TODAY)
    assert "deletion_lookup_vault_unused" in rep.codes(Severity.WARNING)


def test_short_retention_honors_deletions_by_expiry(rules, policy) -> None:
    r = rules["bluesky"].model_copy(deep=True)
    r.retention.deletion_request_days = 30
    spec = mutate(_bluesky_spec(), **{"retention.delete_after_days": 30})
    rep = check(spec, {**rules, "bluesky": r}, policy, today=TODAY)
    assert "deletion_check_unavailable" not in rep.codes(Severity.ERROR)
    assert "deletions_by_expiry" in rep.codes(Severity.WARNING)
