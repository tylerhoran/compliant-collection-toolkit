"""Chat-style intake for the web UI.

The conversation drives the same deterministic `IntakeSession` and question bank as
`cct intake`. The engine is replayed from the answers recorded so far until it reaches the
first unanswered question, so the web layer holds no questionnaire logic of its own.

Every answer is validated by `engine.check_answer` before it is recorded. With the
optional assistant on, Claude may turn a free-text reply into a *proposed* answer or ask a
clarifying question (see `cct.intake.assist`); the researcher confirms each proposal, and
the finished spec is still checked by the compliance engine. The assistant never touches
collection logic, rules files or compliance results.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import ValidationError

from cct.core.rules import InstitutionPolicy, PlatformRules
from cct.core.spec import ProjectSpec
from cct.intake.engine import (
    IntakeError,
    IntakeSession,
    Prompt,
    check_answer,
    load_question_bank,
)

Role = Literal["bot", "you", "note"]


@dataclass
class Message:
    role: Role
    text: str
    help: str | None = None


@dataclass
class Pending:
    """An assistant proposal waiting for the researcher's confirmation."""

    key: str
    value: Any
    shown: str


@dataclass
class ChatState:
    id: str
    assist: bool = False
    answers: dict[str, Any] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)
    messages: list[Message] = field(default_factory=list)
    asked: str | None = None  # key of the question most recently shown
    pending: Pending | None = None
    clarify: list[tuple[str, str]] = field(default_factory=list)
    follow_ups: int = 0
    direct_only: bool = False  # assistant bypassed for the current question
    spec: ProjectSpec | None = None
    error: str | None = None


class _NeedAnswer(Exception):
    def __init__(self, prompt: Prompt) -> None:
        self.prompt = prompt


def advance(
    answers: Mapping[str, Any],
    rules: Mapping[str, PlatformRules],
    policy_lookup: Callable[[str], InstitutionPolicy | None],
) -> Prompt | ProjectSpec:
    """Replay the engine over recorded answers; return the next question or the spec."""

    def ask(p: Prompt) -> Any:
        if p.key in answers:
            try:  # an earlier answer can become invalid (e.g. a start date moved later)
                check_answer(p, answers[p.key])
            except ValueError:
                raise _NeedAnswer(p) from None
            return answers[p.key]
        raise _NeedAnswer(p)

    session = IntakeSession(
        rules=rules, bank=load_question_bank(), asker=ask, policy_lookup=policy_lookup
    )
    try:
        return session.run()
    except _NeedAnswer as need:
        return need.prompt


def display(value: Any) -> str:
    if value is None or value == "" or value == []:
        return "(none)"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, list):
        return ", ".join(map(str, value))
    return str(value)


# ------------------------------------------------------------------- assistant client
_client: Any = None


def assistant_status() -> tuple[bool, str]:
    """Whether the optional assistant can be used here, with a reason if not."""
    try:
        import anthropic  # noqa: F401
    except ImportError:
        return False, "Install the 'llm' extra (uv sync --extra llm) to enable the assistant."
    if not (os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN")):
        return False, "Set ANTHROPIC_API_KEY before `cct web` to enable the assistant."
    return True, ""


def _get_client() -> Any:
    global _client
    if _client is None:
        import anthropic

        _client = anthropic.Anthropic()
    return _client


# -------------------------------------------------------------------------- the chat
class IntakeChat:
    """In-memory chat sessions for a single local user (cct web binds 127.0.0.1)."""

    def __init__(
        self,
        rules_loader: Callable[[], Mapping[str, PlatformRules]],
        policy_lookup: Callable[[str], InstitutionPolicy | None],
        proposer: Callable[[Prompt, list[tuple[str, str]]], Any] | None = None,
    ) -> None:
        self._rules_loader = rules_loader
        self._policy_lookup = policy_lookup
        self._proposer = proposer
        self.sessions: dict[str, ChatState] = {}

    # ---------------------------------------------------------------- sessions
    def get(self, sid: str | None) -> ChatState:
        if sid and sid in self.sessions:
            return self.sessions[sid]
        state = ChatState(id=secrets.token_urlsafe(16))
        self.sessions[state.id] = state
        state.messages.append(
            Message(
                "bot",
                "Hi! I'll ask what a data engineer and an IRB reviewer would ask about your "
                "project, then draft a project spec and check it against the platform rules. "
                "Nothing is collected here.",
            )
        )
        self._step(state)
        return state

    def reset(self, sid: str | None) -> ChatState:
        old = self.sessions.pop(sid or "", None)
        state = self.get(None)
        if old is not None and old.assist:
            self.set_assist(state, True)
        return state

    # ----------------------------------------------------------------- queries
    def current(self, state: ChatState) -> Prompt | None:
        if state.spec is not None or state.error:
            return None
        nxt = advance(state.answers, self._rules_loader(), self._policy_lookup)
        return nxt if isinstance(nxt, Prompt) else None

    def progress(self, state: ChatState) -> int:
        return len(state.order)

    # ----------------------------------------------------------------- actions
    def set_assist(self, state: ChatState, on: bool) -> None:
        ok, why = assistant_status() if self._proposer is None else (True, "")
        if on and not ok:
            state.messages.append(Message("note", f"Assistant unavailable. {why}"))
            return
        if on != state.assist:
            state.assist = on
            state.messages.append(
                Message(
                    "note",
                    "Assistant on: free-text replies are sent to the Anthropic API so Claude "
                    "can suggest an answer. You confirm every suggestion. Don't type anything "
                    "you may not share."
                    if on
                    else "Assistant off: replies are recorded exactly as typed.",
                )
            )

    def reply(self, state: ChatState, text: str, *, exact: bool = False) -> None:
        prompt = self.current(state)
        if prompt is None:
            return
        state.pending = None
        state.messages.append(Message("you", text if text.strip() else "(use the default)"))
        use_assistant = state.assist and not state.direct_only and not exact and text.strip()
        if use_assistant and prompt.type != "text":
            # An exact, valid answer needs no interpretation.
            try:
                value = check_answer(prompt, text)
            except ValueError:
                pass
            else:
                self._record(state, prompt, value)
                return
        if use_assistant:
            self._assist(state, prompt, text)
            return
        try:
            value = check_answer(prompt, text)
        except ValueError as exc:
            state.messages.append(Message("bot", f"That didn't fit: {exc}. Try again?"))
            return
        self._record(state, prompt, value)

    def confirm(self, state: ChatState, accept: bool) -> None:
        pending, state.pending = state.pending, None
        prompt = self.current(state)
        if pending is None or prompt is None or pending.key != prompt.key:
            return
        if accept:
            state.messages.append(Message("you", f"Yes, use {pending.shown}"))
            self._record(state, prompt, pending.value)
        else:
            state.direct_only = True
            state.messages.append(Message("you", "No"))
            state.messages.append(
                Message("bot", "OK. Type the answer exactly as you want it recorded.")
            )

    def undo(self, state: ChatState) -> None:
        if not state.order:
            return
        key = state.order.pop()
        state.answers.pop(key, None)
        state.spec = None
        state.error = None
        state.pending = None
        state.messages.append(Message("note", "Went back one question."))
        state.asked = None
        self._step(state)

    # ---------------------------------------------------------------- internal
    def _record(self, state: ChatState, prompt: Prompt, value: Any) -> None:
        state.answers[prompt.key] = value
        if prompt.key in state.order:
            state.order.remove(prompt.key)
        state.order.append(prompt.key)
        state.messages.append(Message("note", f"Recorded {prompt.key} = {display(value)}"))
        self._step(state)

    def _offending(self, state: ChatState, exc: ValidationError) -> tuple[list[str], list[str]]:
        """Map spec validation errors to the answers that caused them, in plain words."""
        platforms = list(state.answers.get("platforms") or [])
        paths = {q.path: q.id for q in load_question_bank().questions if q.scope == "project"}
        keys: list[str] = []
        reasons: list[str] = []
        for err in exc.errors():
            loc = [str(x) for x in err["loc"]]
            if loc[:1] == ["sources"] and len(loc) >= 3 and loc[1].isdigit():
                idx = int(loc[1])
                p = platforms[idx] if idx < len(platforms) else "?"
                if loc[2] == "targets":
                    found = [
                        k for k in state.answers if k.startswith(f"{p}.") and k.endswith(".targets")
                    ]
                    keys += found
                    reasons.append(f"{p} has no targets (accounts, channels or queries)")
                    continue
                if loc[2] == "window" and len(loc) > 3:
                    keys.append(f"{p}.window_{loc[3]}")
                    reasons.append(f"{p} is missing its {loc[3]} date")
                    continue
            qid = paths.get(".".join(loc))
            if qid:
                keys.append(qid)
            reasons.append(f"{'.'.join(loc) or 'spec'}: {err['msg']}")
        return list(dict.fromkeys(k for k in keys if k in state.answers)), reasons

    def _step(self, state: ChatState, repairing: bool = False) -> None:
        state.clarify, state.follow_ups, state.direct_only = [], 0, False
        try:
            nxt = advance(state.answers, self._rules_loader(), self._policy_lookup)
        except ValidationError as exc:
            keys, reasons = self._offending(state, exc)
            if keys and not repairing:
                for k in keys:
                    state.answers.pop(k, None)
                state.order = [k for k in state.order if k not in keys]
                state.asked = None
                state.messages.append(
                    Message(
                        "bot",
                        "Almost done, but the spec isn't complete: "
                        + "; ".join(reasons)
                        + ". I'll ask those again.",
                    )
                )
                self._step(state, repairing=True)
                return
            state.error = "; ".join(reasons) or "The answers don't form a valid spec."
            state.messages.append(Message("bot", f"{state.error}. Use Change to fix an answer."))
            return
        except IntakeError as exc:
            state.error = str(exc)
            state.messages.append(Message("bot", f"{exc}. Use Change to fix an answer."))
            return
        if isinstance(nxt, ProjectSpec):
            state.spec = nxt
            state.asked = None
            state.messages.append(
                Message("bot", "That's everything. Here's the draft spec and its compliance check.")
            )
            return
        if state.asked != nxt.key:
            state.asked = nxt.key
            state.messages.append(Message("bot", nxt.text, help=nxt.help))

    def _assist(self, state: ChatState, prompt: Prompt, text: str) -> None:
        from cct.intake.assist import MAX_FOLLOW_UPS

        state.clarify.append(("Researcher", text))
        try:
            if self._proposer is not None:
                proposal = self._proposer(prompt, state.clarify)
            else:
                from cct.intake.assist import propose

                proposal = propose(_get_client(), prompt, state.clarify)
        except Exception as exc:  # network, auth, rate limit: fall back to direct entry
            state.direct_only = True
            state.messages.append(
                Message(
                    "note",
                    f"Assistant request failed ({type(exc).__name__}). "
                    "Type the answer exactly; it will be recorded as typed.",
                )
            )
            return
        if proposal is None:
            state.direct_only = True
            state.messages.append(
                Message("bot", "I couldn't map that to an answer. Please type it exactly.")
            )
            return
        if (
            proposal.needs_clarification
            and proposal.follow_up
            and state.follow_ups < MAX_FOLLOW_UPS
        ):
            state.follow_ups += 1
            state.clarify.append(("Assistant", proposal.follow_up))
            state.messages.append(Message("bot", proposal.follow_up))
            return
        try:
            value = check_answer(prompt, proposal.answer)
        except ValueError as exc:
            state.direct_only = True
            state.messages.append(
                Message("bot", f"My suggestion didn't fit ({exc}). Please type it exactly.")
            )
            return
        shown = display(value)
        state.pending = Pending(key=prompt.key, value=value, shown=shown)
        note = f" {proposal.rationale}" if proposal.rationale else ""
        state.messages.append(Message("bot", f"I'd record: {shown}.{note} Use that?"))
