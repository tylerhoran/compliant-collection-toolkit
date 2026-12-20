from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from cct.core.compliance import check
from cct.core.review import ReviewError, record_review
from cct.core.rules import load_platform_rules, validate_rules_file
from tests.conftest import RULES_DIR, TODAY


@pytest.fixture
def yt(tmp_path: Path) -> Path:
    path = tmp_path / "youtube.yaml"
    shutil.copy(RULES_DIR / "platforms" / "youtube.yaml", path)
    text = path.read_text()
    # Start from an unsigned, blocked file regardless of the repo's current sign-off state.
    if "\nreviews:" in text:
        text = text[: text.index("\n# Sign-off history")] + "\n"
    path.write_text(text.replace("status: active", "status: needs_review"))
    return path


def test_approve_then_revoke_is_append_only_and_keeps_comments(yt: Path) -> None:
    comments = [line for line in yt.read_text().splitlines() if line.lstrip().startswith("#")]
    record_review(yt, "approved", "Ada Reviewer", "Read the YouTube API ToS and policies.", TODAY)
    r = load_platform_rules(yt)
    assert r.status == "active" and r.last_reviewed == TODAY
    assert r.signoff is not None and r.signoff.reviewer == "Ada Reviewer"
    assert validate_rules_file(r, TODAY) == []
    record_review(yt, "revoked", "Ada Reviewer", "Terms changed on 2026-12-20.", TODAY)
    r = load_platform_rules(yt)
    assert r.status == "needs_review" and r.signoff is None
    assert [x.decision for x in r.reviews] == ["approved", "revoked"]
    assert all(c in yt.read_text() for c in comments)


def test_review_needs_a_name_and_a_reason(yt: Path) -> None:
    before = yt.read_text()
    with pytest.raises(ReviewError):
        record_review(yt, "approved", "", "Read the terms carefully.", TODAY)
    with pytest.raises(ReviewError):
        record_review(yt, "approved", "Ada Reviewer", "ok", TODAY)
    assert yt.read_text() == before


def test_active_without_signoff_fails_closed(yt: Path, rules, policy) -> None:
    unsigned = load_platform_rules(yt).model_copy(update={"status": "active", "reviews": []})
    assert any("no person has signed off" in p for p in validate_rules_file(unsigned, TODAY))
    from cct.core.spec import load_spec
    from tests.conftest import EXAMPLES

    spec = load_spec(EXAMPLES / "youtube_comments_pilot.yaml")
    report = check(spec, {**rules, "youtube": unsigned}, policy, TODAY)
    assert "platform_review_unsigned" in [f.code for f in report.errors]


def test_placeholders_are_rejected(yt: Path) -> None:
    with pytest.raises(ReviewError):
        record_review(yt, "approved", "Your Full Name", "Reviewed the terms carefully.", TODAY)
    with pytest.raises(ReviewError):
        record_review(yt, "approved", "Ada Reviewer", "Reviewed terms on 2026-12-20; ...", TODAY)


def test_template_slot_notes_are_rejected_and_do_not_count(tmp_path: Path) -> None:
    import shutil

    from cct.core.rules import is_placeholder_review, load_platform_rules

    assert is_placeholder_review("Jane Doe", "<what you re-read and concluded>")
    assert is_placeholder_review("<your full name>", "Read the developer terms carefully.")
    assert not is_placeholder_review("Jane Doe", "Read the developer terms; collection is fine.")
    src = Path(__file__).resolve().parents[2] / "rules" / "platforms" / "wikimedia_pageviews.yaml"
    dst = tmp_path / "wikimedia_pageviews.yaml"
    shutil.copy(src, dst)
    with pytest.raises(ReviewError):
        record_review(dst, "approved", "Jane Doe", "<what you concluded>", TODAY)
    dst.write_text(
        dst.read_text() + "  - decision: approved\n    reviewer: Jane Doe\n    date: 2026-12-20\n"
        "    note: <what you re-read and concluded>\n"
    )
    assert load_platform_rules(dst).signoff_state == "placeholder"
