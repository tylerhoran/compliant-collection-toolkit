"""Run one collector briefly against the live platform and report whether it works.

Each run:
- uses the platform's demo spec (already shaped to pass compliance) with real public targets
  and a short window ending yesterday;
- builds and runs the real pipeline (pseudonymization, provenance, Parquet sink) in a
  temporary directory that is deleted afterwards unless `keep=True`;
- stops the collector after `max_records` records, to bound quota use;
- reports record counts, gaps, errors and per-field coverage. A requested field that is empty
  in every record usually means the platform's response format changed.

Platforms whose rules are `needs_review` are skipped unless `include_needs_review=True`: the
operator then confirms they hold credentials issued under that platform's developer terms.
This is a verification run, not research collection; nothing here relaxes real builds.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq

from cct.assembler.build import build
from cct.assembler.runtime import default_collector_factory, run
from cct.catalog import COLLECTORS
from cct.core.compliance import check
from cct.core.pipeline import RESERVED, CursorUpdate, Record, RunContext
from cct.core.rules import PlatformRules, load_all_platform_rules
from cct.core.spec import ProjectSpec
from cct.demo.runner import _replay_rules, demo_policy
from cct.demo.scenarios import load_scenarios
from cct.live.targets import API_TARGETS, import_env_var

Status = Literal["works", "no_records", "failed", "missing_credentials", "skipped"]


@dataclass
class LiveResult:
    platform: str
    status: Status
    detail: str = ""
    record_counts: dict[str, int] = field(default_factory=dict)
    empty_fields: dict[str, list[str]] = field(default_factory=dict)
    coverage: dict[str, dict[str, float]] = field(default_factory=dict)
    gaps: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    seconds: float = 0.0
    workdir: str = ""
    sample: dict[str, dict[str, Any]] = field(default_factory=dict)


def live_platforms() -> list[str]:
    return sorted(COLLECTORS)


def requirements(platform: str) -> tuple[list[str], str]:
    """Missing env vars and a setup note for a platform."""
    if platform in API_TARGETS:
        t = API_TARGETS[platform]
        return [v for v in t.required_env if not os.environ.get(v)], t.note
    var = import_env_var(platform)
    note = (
        f"Export a capture with the Zeeschuimer browser extension and set {var} to the "
        ".ndjson file."
    )
    return ([] if os.environ.get(var) else [var]), note


def _spec(
    platform: str,
    workdir: Path,
    today: date,
    rules: PlatformRules | None = None,
    all_fields: bool = False,
) -> ProjectSpec:
    scenario = load_scenarios()[platform]
    raw: dict[str, Any] = dict(scenario.spec)
    src = dict(raw["sources"][0])
    if all_fields and rules is not None:
        # Request every allowed field of each requested record type, so the coverage report
        # shows whether each one is filled; identifiers are pseudonymized as always.
        requested = (
            ProjectSpec.model_validate(raw).sources[0].fields_by_type(rules.default_record_type)
        )
        src["fields"] = {t: list(rules.record_types[t].allowed_fields) for t in requested}
        ids = {f for t in requested for f in rules.record_types[t].identifier_fields}
        privacy = dict(raw.get("privacy") or {})
        privacy["pseudonymize"] = sorted(set(privacy.get("pseudonymize") or []) | ids)
        raw["privacy"] = privacy
    end = today - timedelta(days=1)
    if platform in API_TARGETS:
        t = API_TARGETS[platform]
        src["targets"] = t.targets
        start = end - timedelta(days=t.days - 1)
    else:
        src["targets"] = {"files": [os.environ[import_env_var(platform)]]}
        start = date(2006, 1, 1)
    src["window"] = {"start": start.isoformat(), "end": end.isoformat()}
    raw["sources"] = [src]
    raw["outputs"] = {"sink": "local_parquet", "path": str(workdir / "data")}
    return ProjectSpec.model_validate(raw)


class _Capped:
    """Wraps a collector and stops it after `limit` records."""

    def __init__(self, inner: Any, limit: int) -> None:
        self._inner = inner
        self._limit = limit

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        n = 0
        gen = self._inner.collect(ctx)
        try:
            async for item in gen:
                yield item
                if not isinstance(item, CursorUpdate):
                    n += 1
                    if n >= self._limit:
                        return
        finally:
            await gen.aclose()


async def run_live(
    platform: str,
    *,
    include_needs_review: bool = False,
    max_records: int = 50,
    keep: bool = False,
    today: date | None = None,
    rules_dir: Path | None = None,
    all_fields: bool = False,
) -> LiveResult:
    today = today or date.today()
    missing, note = requirements(platform)
    if missing:
        return LiveResult(platform, "missing_credentials", f"set {', '.join(missing)}. {note}")
    rules = load_all_platform_rules(rules_dir)
    if rules[platform].status != "active" and not include_needs_review:
        return LiveResult(
            platform,
            "skipped",
            "rules are needs_review; pass --include-needs-review to verify anyway",
        )
    workdir = Path(tempfile.mkdtemp(prefix=f"cct-live-{platform}-"))
    result = LiveResult(platform, "failed", workdir=str(workdir))
    started = time.monotonic()
    try:
        policy = demo_policy()
        spec = _spec(platform, workdir, today, rules[platform], all_fields)
        run_rules, _ = _replay_rules(rules, platform)
        report = check(spec, run_rules, policy, today)
        if not report.ok:
            result.detail = "spec fails compliance: " + "; ".join(f.code for f in report.errors)
            return result
        config = build(
            spec,
            run_rules,
            policy,
            today,
            state_dir="state",
            key_path=str(workdir / "keys" / "live.key"),
        )

        async def factory(sc: Any, prules: Any, s: ProjectSpec, state: Any) -> Any:
            return _Capped(await default_collector_factory(sc, prules, s, state), max_records)

        manifest = await run(
            spec,
            config,
            run_rules,
            policy,
            base_dir=workdir,
            today=today,
            collector_factory=factory,
            allow_pending_irb=True,
        )
        result.errors = [str(e) for e in manifest.errors]
        result.gaps = [f"{g.target}: {g.reason} ({g.detail})" for g in manifest.gaps]
        requested = spec.sources[0].fields_by_type(run_rules[platform].default_record_type)
        rows: dict[str, list[dict[str, Any]]] = {}
        for out in manifest.outputs:
            path = Path(out)
            if path.exists():
                rows.setdefault(path.parent.parent.name, []).extend(pq.read_table(path).to_pylist())
        for rtype, recs in rows.items():
            result.record_counts[rtype] = len(recs)
            fields = [f for f in requested.get(rtype, []) if f not in RESERVED]
            cov = {f: sum(r.get(f) not in (None, "", []) for r in recs) / len(recs) for f in fields}
            result.coverage[rtype] = cov
            result.empty_fields[rtype] = [f for f, c in cov.items() if c == 0]
            result.sample[rtype] = {f: recs[0].get(f) for f in fields}
        if result.errors:
            result.status, result.detail = "failed", result.errors[0]
        elif sum(result.record_counts.values()):
            result.status = "works"
        else:
            result.status = "no_records"
            result.detail = "no records in the window" + (
                f"; first gap: {result.gaps[0]}" if result.gaps else ""
            )
    except Exception as exc:  # report, don't crash the whole sweep
        result.status, result.detail = "failed", f"{type(exc).__name__}: {exc}"
    finally:
        result.seconds = time.monotonic() - started
        if not keep:
            shutil.rmtree(workdir, ignore_errors=True)
            result.workdir = ""
    return result
