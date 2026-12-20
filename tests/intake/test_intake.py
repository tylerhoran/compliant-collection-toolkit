from __future__ import annotations

from typing import Any

import pytest

from cct.core.compliance import Severity, check
from cct.core.rules import find_policy
from cct.intake.cli import answers_asker
from cct.intake.engine import IntakeError, IntakeSession, Prompt, load_question_bank, parse_answer
from tests.conftest import RULES_DIR, TODAY

YT_ANSWERS: dict[str, Any] = {
    "title": "Comment study",
    "research_question": "What do viewers say?",
    "pi": "Dr. PI",
    "institution": "Example University",
    "irb_status": "pending",
    "irb_protocol_id": "IRB-1",
    "intended_uses": "content_analysis",
    "includes_minors": "no",
    "regions": "US, CA",
    "platforms": "youtube",
    "youtube.channels.targets": "@examplenews",
    "youtube.videos.targets": "",
    "youtube.window_start": "2026-01-01",
    "youtube.window_end": "2026-03-31",
    "youtube.access_program": "none",
    "youtube.video.collect_type": "yes",
    "youtube.video.fields": "video_id, title, published_at",
    "youtube.comment.collect_type": "yes",
    "youtube.comment.fields": "comment_id, video_id, text, published_at",
    "youtube.comment.need_identifiers": "yes",
    "youtube.expected_items": "50",
    "youtube.expected_children": "100",
    "retain_raw": "no",
    "delete_after_days": "",  # take the default
    "honor_deletions": "yes",
    "sink": "local_parquet",
    "output_path": "./data",
}


def session(answers: dict[str, Any], rules) -> IntakeSession:
    asked: list[str] = []

    def strict(p: Prompt) -> Any:
        asked.append(p.key)
        raise AssertionError(f"unexpected question {p.key}")

    s = IntakeSession(
        rules=rules,
        bank=load_question_bank(),
        asker=answers_asker(answers, fallback=strict),
        policy_lookup=lambda n: find_policy(n, RULES_DIR),
    )
    return s


def test_youtube_intake_produces_passing_spec(rules, policy) -> None:
    spec = session(YT_ANSWERS, rules).run()
    src = spec.sources[0]
    assert src.platform == "youtube"
    assert src.targets == {"channels": ["@examplenews"]}
    assert src.access_program is None
    # Identifiers added and automatically pseudonymized.
    assert {"author_channel_id", "author_display_name"} <= set(src.fields["comment"])
    assert set(spec.privacy.pseudonymize) == {"author_channel_id", "author_display_name"}
    # Default retention honors the YouTube 30-day cap.
    assert spec.retention.delete_after_days == 30
    assert spec.population.includes_minors is False
    report = check(spec, rules, policy, TODAY)
    assert report.ok, report.errors


def test_skipped_record_type_not_in_fields(rules) -> None:
    answers = {**YT_ANSWERS, "youtube.comment.collect_type": "no"}
    for k in ("youtube.comment.fields", "youtube.comment.need_identifiers", "retain_raw"):
        answers.pop(k)
    spec = session(answers, rules).run()
    assert set(spec.sources[0].fields) == {"video"}
    assert spec.privacy.pseudonymize == []


def test_telegram_ml_training_is_flagged(rules, policy) -> None:
    answers = {
        **{k: v for k, v in YT_ANSWERS.items() if not k.startswith("youtube.")},
        "platforms": "telegram",
        "intended_uses": "ml_training",
        "telegram.channels.targets": "@example",
        "telegram.window_start": "2026-01-01",
        "telegram.window_end": "2026-01-31",
        "telegram.message.collect_type": "",  # default yes (default record type)
        "telegram.message.fields": "",  # default: all non-identifier fields
        "telegram.message.need_identifiers": "no",
        "delete_after_days": "365",
    }
    answers.pop("retain_raw")
    spec = session(answers, rules).run()
    assert "author_id" not in spec.sources[0].fields_by_type("message")["message"]
    assert "text" in spec.sources[0].fields_by_type("message")["message"]
    report = check(spec, rules, policy, TODAY)
    assert "prohibited_use" in report.codes(Severity.ERROR)


def test_invalid_answer_is_reasked(rules) -> None:
    replies = iter(["maybe", "yes"])
    prompts: list[Prompt] = []

    def asker(p: Prompt) -> Any:
        if p.key == "youtube.video.collect_type":
            prompts.append(p)
            return next(replies)
        return YT_ANSWERS.get(p.key)

    s = IntakeSession(rules=rules, bank=load_question_bank(), asker=asker)
    s.run()
    assert len(prompts) == 2
    assert prompts[1].help and "yes or no" in prompts[1].help


def test_gives_up_after_repeated_invalid_answers(rules) -> None:
    def asker(p: Prompt) -> Any:
        return "not-a-date" if p.key == "youtube.window_start" else YT_ANSWERS.get(p.key)

    with pytest.raises(IntakeError):
        IntakeSession(rules=rules, bank=load_question_bank(), asker=asker).run()


def test_prompts_render_platform_context(rules) -> None:
    seen: dict[str, Prompt] = {}

    def asker(p: Prompt) -> Any:
        seen[p.key] = p
        return YT_ANSWERS.get(p.key)

    IntakeSession(rules=rules, bank=load_question_bank(), asker=asker).run()
    p = seen["youtube.comment.need_identifiers"]
    assert "author_channel_id" in p.text and "{" not in p.text
    choices = seen["platforms"].choices or []
    assert {"telegram", "youtube"} <= set(choices) and choices == sorted(choices)
    assert seen["youtube.access_program"].choices == ["none", "researcher_program"]
    assert "author_channel_id" not in (seen["youtube.comment.fields"].choices or [])


@pytest.mark.parametrize(
    ("qtype", "raw", "default", "choices", "expected"),
    [
        ("bool", "", True, None, True),
        ("bool", "No", None, None, False),
        ("int", " 7 ", None, None, 7),
        ("list", "a, b,,c", None, None, ["a", "b", "c"]),
        ("multi", "", ["x"], ["x", "y"], ["x"]),
        ("date", "2026-01-02", None, None, "2026-01-02"),
        ("text", "", None, None, None),
        ("choice", "b", None, ["a", "b"], "b"),
    ],
)
def test_parse_answer(qtype, raw, default, choices, expected) -> None:
    assert parse_answer(qtype, raw, default, choices) == expected


def test_parse_answer_rejects_bad_choice() -> None:
    with pytest.raises(ValueError):
        parse_answer("multi", "z", None, ["x"])


BS_ANSWERS: dict[str, Any] = {
    **{k: v for k, v in YT_ANSWERS.items() if not k.startswith("youtube.")},
    "platforms": "bluesky",
    "bluesky.queries.targets": "",
    "bluesky.actors.targets": "apnews.com",
    "bluesky.window_start": "2026-01-01",
    "bluesky.window_end": "2026-03-31",
    "bluesky.post.collect_type": "yes",
    "bluesky.post.fields": "text, created_at",
    "bluesky.post.need_identifiers": "yes",
    "bluesky.named_accounts": "apnews.com",
    "named_accounts_justification": "The AP's official account; the unit is the outlet.",
    "delete_after_days": "30",
}


def test_intake_asks_for_named_accounts_where_permitted(rules, policy) -> None:
    spec = session(BS_ANSWERS, rules).run()
    assert spec.privacy.named_accounts.accounts == {"bluesky": ["apnews.com"]}
    assert spec.privacy.named_accounts.justification
    report = check(spec, rules, policy, TODAY)
    assert "named_accounts_irb_review" in report.codes(Severity.WARNING)
    # Blank answer: nothing named, and the justification question is not asked.
    blank = {**BS_ANSWERS, "bluesky.named_accounts": ""}
    blank.pop("named_accounts_justification")
    assert not session(blank, rules).run().privacy.named_accounts.used


def test_intake_never_asks_named_accounts_for_youtube(rules) -> None:
    # YouTube rules do not permit naming: the strict asker fails on any unexpected question.
    assert not session(YT_ANSWERS, rules).run().privacy.named_accounts.used
