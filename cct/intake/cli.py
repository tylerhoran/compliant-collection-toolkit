"""Interactive and file-driven askers for the intake engine."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import typer

from cct.intake.engine import Asker, Prompt


def _default_display(p: Prompt) -> str | None:
    if p.default is None:
        return None
    if isinstance(p.default, list):
        return ", ".join(map(str, p.default))
    if isinstance(p.default, bool):
        return "yes" if p.default else "no"
    return str(p.default)


def interactive_asker() -> Asker:
    def ask(p: Prompt) -> Any:
        if p.help:
            typer.secho(f"  {p.help}", fg=typer.colors.BRIGHT_BLACK)
        text = p.text
        if p.choices:
            text += f" [{' / '.join(p.choices)}]"
        default = _default_display(p)
        return typer.prompt(
            text, default=default if default is not None else "", show_default=bool(default)
        )

    return ask


def answers_asker(answers: Mapping[str, Any], fallback: Asker | None = None) -> Asker:
    """Answer from a mapping keyed by prompt key (e.g. 'youtube.channels.targets').

    Unanswered prompts go to `fallback`, or take their default.
    """

    def ask(p: Prompt) -> Any:
        if p.key in answers:
            return answers[p.key]
        if fallback is not None:
            return fallback(p)
        return None

    return ask
