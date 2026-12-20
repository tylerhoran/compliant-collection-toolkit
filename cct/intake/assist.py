"""LLM-assisted intake (optional; `cct intake --assist`).

The LLM's only job is to turn a researcher's free-text reply into a proposed answer to the
*current* structured question, or to ask a clarifying follow-up. It never sees or changes
collection logic, rules files, or compliance results. Every proposal is shown to the
researcher for confirmation, then validated by the same deterministic parser as manual
intake (`engine.parse_answer`), and the finished spec still has to pass `cct check`.

Researcher replies are sent to the Anthropic API. Do not enter data you may not share.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

import typer
from pydantic import BaseModel, Field

from cct.core.rules import PlatformRules
from cct.intake.engine import Asker, Prompt

MODEL = "claude-opus-5-5"
MAX_FOLLOW_UPS = 2

SYSTEM = """\
You help a social-science researcher fill in a structured project questionnaire for a
research data-collection tool. For each turn you get ONE question (with its answer type,
allowed choices, and default) and the researcher's free-text reply.

Rules:
- Propose an answer to that question only, in the exact format the type requires:
  text: plain string; bool: "yes" or "no"; int: digits; date: YYYY-MM-DD;
  list/multi: comma-separated values; choice/multi: values copied exactly from the choices.
- Use only what the researcher said. Never invent facts, names, dates, numbers, or IRB details.
- If the reply is ambiguous, off-topic, or missing what the question needs, set
  needs_clarification and write one short, plain follow-up question.
- An empty answer means "use the default"; propose "" if the researcher wants the default.
- You do not decide compliance or approve anything; the tool's checks do that.
"""


class Proposal(BaseModel):
    answer: str = Field(description="Proposed answer in the format required by the question type")
    needs_clarification: bool = Field(description="True if a follow-up question is needed")
    follow_up: str = Field(description="One short clarifying question, or empty")
    rationale: str = Field(description="One sentence on how the reply maps to the answer")


def _question_block(p: Prompt, transcript: list[tuple[str, str]]) -> str:
    lines = [f"Question: {p.text}", f"Answer type: {p.type}"]
    if p.choices:
        lines.append(f"Allowed choices: {', '.join(p.choices)}")
    if p.default not in (None, "", []):
        lines.append(f"Default: {p.default}")
    if p.help:
        lines.append(f"Guidance: {p.help}")
    lines.append("")
    for who, text in transcript:
        lines.append(f"{who}: {text}")
    return "\n".join(lines)


def propose(client: Any, p: Prompt, transcript: list[tuple[str, str]]) -> Proposal | None:
    """One structured call. Returns None if the model declined or produced no parse."""
    response = client.beta.messages.parse(
        model=MODEL,
        max_tokens=2000,
        system=SYSTEM,
        thinking={"type": "adaptive"},
        output_config={"effort": "low"},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        messages=[{"role": "user", "content": _question_block(p, transcript)}],
        output_format=Proposal,
    )
    if getattr(response, "stop_reason", None) == "refusal":
        return None
    parsed: Proposal | None = getattr(response, "parsed_output", None)
    return parsed


def llm_asker(
    rules: Mapping[str, PlatformRules],
    *,
    client: Any = None,
    read: Callable[[str], str] | None = None,
    confirm: Callable[[str], bool] | None = None,
    echo: Callable[[str], None] | None = None,
) -> Asker:
    """Build an Asker that routes each question through Claude, with human confirmation."""
    if client is None:
        try:
            import anthropic
        except ImportError as exc:  # pragma: no cover - depends on installed extras
            raise typer.BadParameter("install the 'llm' extra: uv sync --extra llm") from exc
        client = anthropic.Anthropic()
    read = read or (lambda q: typer.prompt(q, default="", show_default=False))
    confirm = confirm or (lambda q: typer.confirm(q, default=True))
    echo = echo or typer.echo
    echo("Assisted intake: your replies are sent to the Anthropic API to suggest answers.")

    def ask(p: Prompt) -> Any:
        header = p.text + (f" [{' / '.join(p.choices)}]" if p.choices else "")
        transcript = [("Researcher", read(header))]
        for _ in range(MAX_FOLLOW_UPS + 1):
            proposal = propose(client, p, transcript)
            if proposal is None:
                break
            if proposal.needs_clarification and proposal.follow_up:
                transcript.append(("Assistant", proposal.follow_up))
                transcript.append(("Researcher", read(f"  {proposal.follow_up}")))
                continue
            shown = proposal.answer or f"(default: {p.default})"
            if confirm(f"  Use: {shown}?"):
                return proposal.answer
            break
        # Fall back to a direct answer typed by the researcher.
        return read(f"  Enter the answer directly for: {p.text}")

    return ask
