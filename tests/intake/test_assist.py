"""LLM-assisted intake with a fake client: no network, and every answer still goes through
the deterministic parser."""

from __future__ import annotations

from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

from cct.core.compliance import check
from cct.intake.assist import MODEL, Proposal, llm_asker
from cct.intake.engine import IntakeSession, Prompt, load_question_bank
from tests.conftest import TODAY
from tests.intake.test_intake import YT_ANSWERS


class FakeMessages:
    def __init__(self, script: Iterator[Any]) -> None:
        self.script = script
        self.calls: list[dict[str, Any]] = []

    def parse(self, **kw: Any) -> Any:
        self.calls.append(kw)
        return next(self.script)


def fake_client(*responses: Any) -> Any:
    return SimpleNamespace(beta=SimpleNamespace(messages=FakeMessages(iter(responses))))


def ok(answer: str) -> Any:
    return SimpleNamespace(
        stop_reason="end_turn",
        parsed_output=Proposal(
            answer=answer, needs_clarification=False, follow_up="", rationale=""
        ),
    )


PROMPT = Prompt(
    key="includes_minors",
    id="includes_minors",
    type="choice",
    text="Could the people be under 18?",
    choices=["yes", "no", "unknown"],
    default="unknown",
    help=None,
)


def test_proposal_confirmed() -> None:
    client = fake_client(ok("no"))
    ask = llm_asker(
        {},
        client=client,
        read=lambda q: "adults only, it's a news channel",
        confirm=lambda q: True,
        echo=lambda s: None,
    )
    assert ask(PROMPT) == "no"
    call = client.beta.messages.calls[0]
    assert call["model"] == MODEL
    assert call["output_format"] is Proposal
    assert "adults only" in call["messages"][0]["content"]
    assert "yes, no, unknown" in call["messages"][0]["content"]


def test_follow_up_then_answer() -> None:
    clarify = SimpleNamespace(
        stop_reason="end_turn",
        parsed_output=Proposal(
            answer="", needs_clarification=True, follow_up="Do viewers include teens?", rationale=""
        ),
    )
    client = fake_client(clarify, ok("unknown"))
    replies = iter(["hmm, depends", "not sure"])
    ask = llm_asker(
        {}, client=client, read=lambda q: next(replies), confirm=lambda q: True, echo=lambda s: None
    )
    assert ask(PROMPT) == "unknown"
    second = client.beta.messages.calls[1]["messages"][0]["content"]
    assert "Do viewers include teens?" in second and "not sure" in second


def test_rejected_proposal_falls_back_to_direct_answer() -> None:
    replies = iter(["teens maybe", "yes"])
    ask = llm_asker(
        {},
        client=fake_client(ok("no")),
        read=lambda q: next(replies),
        confirm=lambda q: False,
        echo=lambda s: None,
    )
    assert ask(PROMPT) == "yes"


def test_refusal_falls_back_to_direct_answer() -> None:
    replies = iter(["...", "unknown"])
    refused = SimpleNamespace(stop_reason="refusal", parsed_output=None)
    ask = llm_asker(
        {},
        client=fake_client(refused),
        read=lambda q: next(replies),
        confirm=lambda q: True,
        echo=lambda s: None,
    )
    assert ask(PROMPT) == "unknown"


def test_full_session_output_is_still_validated_and_checked(rules, policy) -> None:
    """The fake LLM 'proposes' the scripted answers; the engine parses and check() runs."""

    class Echo:
        def __init__(self) -> None:
            self.beta = SimpleNamespace(messages=self)
            self.current: Prompt | None = None

        def parse(self, **kw: Any) -> Any:
            assert self.current is not None
            value = YT_ANSWERS.get(self.current.key, "")
            return ok(str(value))

    client = Echo()
    asker = llm_asker(
        rules,
        client=client,
        read=lambda q: "see answer",
        confirm=lambda q: True,
        echo=lambda s: None,
    )

    def tracking(p: Prompt) -> Any:
        client.current = p
        return asker(p)

    spec = IntakeSession(rules=rules, bank=load_question_bank(), asker=tracking).run()
    assert check(spec, rules, policy, TODAY).ok
