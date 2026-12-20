from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient

from cct.core.rules import find_policy, load_all_platform_rules
from cct.intake.engine import Prompt
from cct.web.app import CHAT_COOKIE, app
from cct.web.intake_chat import IntakeChat
from tests.conftest import RULES_DIR
from tests.intake.test_intake import YT_ANSWERS


def make_chat(proposer: Any = None) -> IntakeChat:
    rules = load_all_platform_rules(RULES_DIR)
    return IntakeChat(lambda: rules, lambda n: find_policy(n, RULES_DIR), proposer=proposer)


def drive(chat: IntakeChat, state: Any, answers: dict[str, Any]) -> None:
    for _ in range(200):
        prompt = chat.current(state)
        if prompt is None:
            return
        chat.reply(state, str(answers.get(prompt.key, "")), exact=True)
    raise AssertionError("intake did not finish")


def test_chat_produces_same_spec_as_cli_intake() -> None:
    chat = make_chat()
    state = chat.get(None)
    assert state.messages[-1].text == "Project title?"
    drive(chat, state, YT_ANSWERS)
    assert state.spec is not None
    assert state.spec.project.title == "Comment study"
    assert "author_channel_id" in state.spec.privacy.pseudonymize
    assert state.messages[-1].role == "bot" and "draft spec" in state.messages[-1].text


def test_invalid_answer_is_asked_again() -> None:
    chat = make_chat()
    state = chat.get(None)
    for key in ("title", "research_question", "pi", "institution"):
        chat.reply(state, YT_ANSWERS[key])
    chat.reply(state, "maybe")  # irb_status is a choice
    assert "didn't fit" in state.messages[-1].text
    assert chat.current(state).key == "irb_status"  # type: ignore[union-attr]
    chat.reply(state, "pending")
    assert chat.current(state).key == "irb_protocol_id"  # type: ignore[union-attr]


def test_undo_reasks_previous_question() -> None:
    chat = make_chat()
    state = chat.get(None)
    chat.reply(state, "A")
    chat.reply(state, "B")
    chat.undo(state)
    assert chat.current(state).key == "research_question"  # type: ignore[union-attr]
    assert "research_question" not in state.answers


def proposal(answer: str = "", follow_up: str = "") -> SimpleNamespace:
    return SimpleNamespace(
        answer=answer, needs_clarification=bool(follow_up), follow_up=follow_up, rationale=""
    )


def test_assistant_proposals_need_confirmation() -> None:
    calls: list[tuple[str, list[tuple[str, str]]]] = []
    replies = iter([proposal(follow_up="Which status exactly?"), proposal("pending")])

    def fake(p: Prompt, transcript: list[tuple[str, str]]) -> Any:
        calls.append((p.key, list(transcript)))
        if p.key == "irb_status":
            return next(replies)
        return proposal(transcript[-1][1])

    chat = make_chat(fake)
    state = chat.get(None)
    chat.set_assist(state, True)
    chat.reply(state, "A study of comments")
    assert state.pending is not None and "title" not in state.answers
    chat.confirm(state, True)
    assert state.answers["title"] == "A study of comments"
    for key in ("research_question", "pi", "institution"):
        chat.reply(state, YT_ANSWERS[key])
        chat.confirm(state, True)
    chat.reply(state, "we submitted it last week")
    assert state.messages[-1].text == "Which status exactly?"
    chat.reply(state, "still under review")
    assert state.pending is not None and state.pending.value == "pending"
    chat.confirm(state, False)  # rejected: next reply is recorded as typed, no LLM
    n = len(calls)
    chat.reply(state, "exempt")
    assert len(calls) == n and state.answers["irb_status"] == "exempt"


def test_assistant_skipped_for_exact_answers_and_rejected_suggestions_parsed() -> None:
    seen: list[str] = []

    def fake(p: Prompt, transcript: list[tuple[str, str]]) -> Any:
        seen.append(p.key)
        return proposal("not-a-choice")

    chat = make_chat(fake)
    state = chat.get(None)
    chat.set_assist(state, True)
    for key in ("title", "research_question", "pi", "institution"):
        chat.reply(state, YT_ANSWERS[key], exact=True)
    chat.reply(state, "approved")  # valid choice: recorded without the assistant
    assert state.answers["irb_status"] == "approved" and seen == []
    chat.reply(state, "IRB-9", exact=True)
    chat.reply(state, "we'll do some content stuff")
    assert seen == ["intended_uses"] and state.pending is None
    assert "didn't fit" in state.messages[-1].text


def test_assistant_failure_falls_back_to_direct_entry() -> None:
    def boom(p: Prompt, transcript: list[tuple[str, str]]) -> Any:
        raise RuntimeError("network down")

    chat = make_chat(boom)
    state = chat.get(None)
    chat.set_assist(state, True)
    chat.reply(state, "My project")
    assert "failed" in state.messages[-1].text and "title" not in state.answers
    chat.reply(state, "My project")
    assert state.answers["title"] == "My project"


def test_http_flow() -> None:
    client = TestClient(app)
    page = client.get("/intake")
    assert page.status_code == 200 and "Project title?" in page.text
    assert CHAT_COOKIE in client.cookies
    r = client.post("/intake/reply", data={"text": "Comment study"}, follow_redirects=True)
    assert "Recorded title = Comment study" in r.text
    r = client.post("/intake/undo", follow_redirects=True)
    assert "Went back" in r.text
    assert client.get("/intake/spec.yaml").status_code == 404
    from cct.web.app import CHAT

    state = CHAT.sessions[client.cookies[CHAT_COOKIE]]
    for _ in range(200):
        prompt = CHAT.current(state)
        if prompt is None:
            break
        value = YT_ANSWERS.get(prompt.key, "")
        if prompt.type == "multi" and value:
            data: dict[str, Any] = {"pick": [v.strip() for v in str(value).split(",")]}
        else:
            data = {"text": str(value), "exact": "1"}
        client.post("/intake/reply", data=data)
    page = client.get("/intake")
    assert "Draft spec" in page.text and "PASS" in page.text and "DRAFT" in page.text
    assert "Intake complete" in page.text and "Download spec.yaml" in page.text
    assert 'aria-current="step"' in page.text and "Review &amp; check" in page.text
    spec = client.get("/intake/spec.yaml")
    assert spec.status_code == 200 and "Comment study" in spec.text
    r = client.post("/intake/reset", follow_redirects=True)
    assert "Project title?" in r.text and "Draft spec" not in r.text


def test_http_revise_reasks_and_clears_later_answers() -> None:
    client = TestClient(app)
    page = client.get("/intake")
    assert 'aria-current="step"' in page.text and "Project &amp; IRB" in page.text
    for answer in ("Comment study", "What do viewers say?", "Dr. PI"):
        client.post("/intake/reply", data={"text": answer, "exact": "1"})
    from cct.web.app import CHAT

    state = CHAT.sessions[client.cookies[CHAT_COOKIE]]
    assert state.order == ["title", "research_question", "pi"]
    r = client.post("/intake/revise", data={"key": "title"}, follow_redirects=True)
    assert "Cleared 2 later answers" in r.text
    assert state.order == [] and CHAT.current(state).key == "title"  # type: ignore[union-attr]
    client.post("/intake/revise", data={"key": "not-an-answer"})  # unknown key: no-op
    assert CHAT.current(state).key == "title"  # type: ignore[union-attr]


def _to(chat: IntakeChat, state: Any, key: str) -> None:
    for _ in range(200):
        prompt = chat.current(state)
        assert prompt is not None
        if prompt.key == key:
            return
        chat.reply(state, str(YT_ANSWERS.get(prompt.key, "")), exact=True)
    raise AssertionError(key)


def test_window_dates_are_required_and_ordered() -> None:
    chat = make_chat()
    state = chat.get(None)
    _to(chat, state, "youtube.window_start")
    chat.reply(state, "", exact=True)  # skip
    assert "required" in state.messages[-1].text
    chat.reply(state, "2026-03-01", exact=True)
    chat.reply(state, "2026-02-01", exact=True)  # end before start
    assert "before the start date" in state.messages[-1].text
    assert chat.current(state).key == "youtube.window_end"  # type: ignore[union-attr]


def test_last_target_kind_is_required_when_none_given() -> None:
    chat = make_chat()
    state = chat.get(None)
    _to(chat, state, "youtube.channels.targets")
    chat.reply(state, "", exact=True)  # no channels: fine, videos still to come
    prompt = chat.current(state)
    assert prompt is not None and prompt.key == "youtube.videos.targets" and prompt.required
    chat.reply(state, "", exact=True)
    assert "required" in state.messages[-1].text
    chat.reply(state, "dQw4w9WgXcQ", exact=True)
    assert chat.current(state).key == "youtube.window_start"  # type: ignore[union-attr]


def test_skipping_everything_still_reaches_a_valid_spec_or_reasks() -> None:
    chat = make_chat()
    state = chat.get(None)
    for _ in range(300):
        prompt = chat.current(state)
        if prompt is None:
            break
        answer = (
            YT_ANSWERS.get(prompt.key, "")
            if prompt.required
            or prompt.key
            in (
                "platforms",
                "institution",
            )
            else ""
        )
        if prompt.required and not answer:
            answer = "x" if prompt.type in ("list", "text") else "2026-01-01"
        chat.reply(state, str(answer), exact=True)
    assert state.error is None and state.spec is not None


def test_stale_invalid_answers_are_reasked_not_dumped() -> None:
    chat = make_chat()
    state = chat.get(None)
    drive(chat, state, YT_ANSWERS)
    assert state.spec is not None
    # Simulate an answer set from before the required checks existed.
    state.answers["youtube.channels.targets"] = []
    state.spec = None
    prompt = chat.current(state)
    assert prompt is not None and prompt.key == "youtube.videos.targets"
