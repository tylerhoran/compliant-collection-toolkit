"""Shared test helpers."""

from __future__ import annotations

from pathlib import Path

from cct.core.pipeline import RunContext
from cct.core.rules import PlatformRules
from cct.core.spec import ProjectSpec
from cct.core.state import StateStore


def make_ctx(
    spec: ProjectSpec,
    rules: dict[str, PlatformRules],
    state: StateStore | None = None,
    tmp: Path | None = None,
    run_id: str = "run-test",
    index: int = 0,
) -> RunContext:
    if state is None:
        state = StateStore(tmp / "state.sqlite") if tmp else StateStore(":memory:")
    src = spec.sources[index]
    return RunContext(
        run_id=run_id,
        spec=spec,
        spec_hash=spec.spec_hash(),
        source=src,
        rules=rules[src.platform],
        state=state,
    )
