"""Sign-offs are pinned to the rules content they cover; sharing rules are cited data."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from pydantic import ValidationError

from cct.core.compliance import check
from cct.core.review import record_review
from cct.core.rules import (
    PlatformRules,
    load_platform_rules,
    rules_content_sha256,
    rules_file_warnings,
    validate_rules_file,
)
from cct.core.spec import load_spec
from tests.conftest import EXAMPLES, RULES_DIR, TODAY


@pytest.fixture
def yt(tmp_path: Path) -> Path:
    """A copy of youtube.yaml with its reviews removed (unsigned, needs_review)."""
    path = tmp_path / "youtube.yaml"
    text = (RULES_DIR / "platforms" / "youtube.yaml").read_text()
    text = text[: text.index("\n# Sign-off history")] + "\n"
    path.write_text(text.replace("status: active", "status: needs_review"))
    return path


def _approve(path: Path) -> PlatformRules:
    record_review(path, "approved", "Ada Reviewer", "Read the YouTube terms and policies.", TODAY)
    return load_platform_rules(path)


def test_content_hash_ignores_reviews_but_not_other_edits(yt: Path) -> None:
    before = rules_content_sha256(yt.read_text())
    _approve(yt)
    after = yt.read_text()
    # Appending the review block (and its comment) does not change the hash...
    without_reviews = after[: after.index("\n# Sign-off history")] + "\n"
    assert rules_content_sha256(after) == rules_content_sha256(without_reviews)
    record_review(yt, "approved", "Bo Reviewer", "Second reader, same conclusions.", TODAY)
    assert rules_content_sha256(yt.read_text()) == rules_content_sha256(after)
    assert "content_sha256" in after
    # ...but changing a rule value or a comment does.
    assert rules_content_sha256(after.replace("max_days: 30", "max_days: 31")) != (
        rules_content_sha256(after)
    )
    assert rules_content_sha256(after + "# new comment\n") != rules_content_sha256(after)
    assert before != rules_content_sha256(after)  # status/last_reviewed were rewritten


def test_approve_pins_the_reviewed_content(yt: Path) -> None:
    r = _approve(yt)
    assert r.signoff_state == "pinned"
    assert r.reviews[-1].content_sha256 == r.content_sha256
    assert r.signoff is not None
    assert validate_rules_file(r, TODAY) == []
    assert not any("re-approve" in w for w in rules_file_warnings(r))


def test_edit_after_signoff_is_stale_and_blocks(yt: Path, rules, policy) -> None:
    _approve(yt)
    yt.write_text(yt.read_text().replace("max_days: 30", "max_days: 29"))
    r = load_platform_rules(yt)
    assert r.signoff_state == "stale" and r.signoff is None
    problems = validate_rules_file(r, TODAY)
    assert any("changed after Ada Reviewer signed off" in p for p in problems)
    spec = load_spec(EXAMPLES / "youtube_comments_pilot.yaml")
    report = check(spec, {**rules, "youtube": r}, policy, TODAY)
    codes = [f.code for f in report.errors]
    assert "platform_review_stale" in codes
    assert "platform_review_unsigned" not in codes
    # Re-approving pins the new content and unblocks.
    record_review(yt, "approved", "Ada Reviewer", "Re-read after the max_days change.", TODAY)
    r = load_platform_rules(yt)
    assert r.signoff_state == "pinned"
    assert "platform_review_stale" not in check(spec, {**rules, "youtube": r}, policy, TODAY).codes(
        "error"  # type: ignore[arg-type]
    )


def test_legacy_signoff_is_accepted_with_a_warning(yt: Path, rules, policy) -> None:
    _approve(yt)
    text = "\n".join(line for line in yt.read_text().splitlines() if "content_sha256" not in line)
    yt.write_text(text + "\n")
    r = load_platform_rules(yt)
    assert r.signoff_state == "legacy" and r.signoff is not None
    assert validate_rules_file(r, TODAY) == []
    assert any("re-approve to pin the reviewed content" in w for w in rules_file_warnings(r))
    spec = load_spec(EXAMPLES / "youtube_comments_pilot.yaml")
    report = check(spec, {**rules, "youtube": r}, policy, TODAY)
    assert report.ok
    assert "platform_review_unpinned" in [f.code for f in report.warnings]


def test_revoked_and_unsigned_states(yt: Path) -> None:
    assert load_platform_rules(yt).signoff_state == "none"
    _approve(yt)
    record_review(yt, "revoked", "Ada Reviewer", "Terms changed on 2026-12-20.", TODAY)
    r = load_platform_rules(yt)
    assert r.signoff_state == "revoked" and r.signoff is None


def test_rules_built_in_code_without_content_hash_are_stale(rules) -> None:
    yt = rules["youtube"]
    pinned = yt.reviews[-1].model_copy(update={"content_sha256": "0" * 64})
    r = yt.model_copy(update={"reviews": [pinned]})
    assert r.signoff_state == "stale"
    r = r.model_copy(update={"content_sha256": None})
    assert r.signoff_state == "stale"


# --------------------------------------------------------------------------- sharing schema


def _with_sharing(rules: dict[str, PlatformRules], platform: str, sharing: dict) -> PlatformRules:
    data = rules[platform].model_dump(mode="json")
    data["sharing"] = sharing
    return PlatformRules.model_validate(data)


SRC = "https://example.org/terms"


def test_sharing_schema_rejects_bad_values(rules) -> None:
    base = {"sources": [SRC], "citations": {"public": SRC, "controlled_access": SRC}}
    with pytest.raises(ValidationError):
        _with_sharing(rules, "mediacloud", {**base, "public": "fields"})  # no fields listed
    with pytest.raises(ValidationError):
        _with_sharing(
            rules, "mediacloud", {**base, "public": "ids_only", "public_fields": {"story": ["url"]}}
        )
    with pytest.raises(ValidationError):  # identifiers are never public
        _with_sharing(
            rules, "x", {**base, "public": "fields", "public_fields": {"post": ["author_id"]}}
        )
    with pytest.raises(ValidationError):
        _with_sharing(rules, "x", {**base, "public": "fields", "public_fields": {"tweet": ["x"]}})
    with pytest.raises(ValidationError):
        _with_sharing(rules, "x", {"public": "ids_only", "sources": []})


def test_every_sharing_value_needs_an_https_citation(rules) -> None:
    r = _with_sharing(rules, "x", {"public": "ids_only", "sources": ["http://insecure.example"]})
    problems = validate_rules_file(r, TODAY)
    assert any("sharing.public has no citation" in p for p in problems)
    assert any("sharing.controlled_access has no citation" in p for p in problems)
    assert any("not an https URL" in p for p in problems)


def test_shipped_sharing_rules_are_valid_and_cited(rules) -> None:
    api = [
        "youtube", "x", "reddit", "telegram", "tumblr", "vk", "mediacloud",
        "wikimedia_pageviews", "tiktok_research",
    ]  # fmt: skip
    for p in api:
        assert rules[p].sharing is not None, p
        assert not [x for x in validate_rules_file(rules[p], TODAY) if "sharing" in x]
    # Bluesky's terms have no redistribution clause: left absent, so it fails closed.
    assert rules["bluesky"].sharing is None
    for p, r in rules.items():
        if p.endswith("_import"):
            assert r.sharing is not None and r.sharing.public == "none", p
            assert not r.sharing.controlled_access


def test_shipped_signoffs_never_claim_unseen_content(tmp_path: Path) -> None:
    """Every shipped sign-off is either pinned to the current content or legacy (no hash)."""
    for path in sorted((RULES_DIR / "platforms").glob("*.yaml")):
        shutil.copy(path, tmp_path / path.name)
        r = load_platform_rules(tmp_path / path.name)
        assert r.signoff_state != "stale", path.name
