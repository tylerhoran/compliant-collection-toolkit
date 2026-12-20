"""Run a live cross-platform study: preset -> spec -> compliance -> build -> run -> analysis.

The study uses the normal path end to end:
- the preset becomes an ordinary `ProjectSpec`, checked against the platform rules and the
  institution policy with the real compliance engine (no overrides). If the check fails the
  study stops and reports why; nothing is built and nothing is collected;
- the assembler builds the pipeline from catalog components only, and the runtime runs it with
  the catalog collectors (validate -> project_fields -> pseudonymize -> dedupe -> provenance ->
  Parquet), exactly as `cct build` / `cct run` would;
- the spec's IRB status is "pending", so the run uses the runtime's `allow_pending_irb` gate and
  every result is labelled a pilot run under a pending IRB submission.

The only addition is a per-target record cap around each collector (like `cct live`'s cap), so a
study stays small and well inside every quota: either a preset's per-day budget times the window
length for each target, or a platform total split evenly across targets. The cap only stops a
collector early; it never changes what or how it collects.

Analysis reads the pseudonymized Parquet output only. Text is never logged.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from cct.assembler.build import PipelineConfig, build, write_build
from cct.assembler.runtime import CollectorFactory, default_collector_factory, run
from cct.core.compliance import Report, check
from cct.core.pipeline import CursorUpdate, Record, RunContext
from cct.core.provenance import RunManifest
from cct.core.rules import (
    InstitutionPolicy,
    PlatformRules,
    find_policy,
    load_all_platform_rules,
)
from cct.core.spec import IRBStatus, ProjectSpec, dump_spec
from cct.docs_gen.render import render_documents, write_documents
from cct.study.analysis import StudyAnalysis, analyze
from cct.study.presets import StudyPreset, preset_spec

log = logging.getLogger("cct.study")

PILOT_LABEL = "Pilot run under a pending IRB submission"

# Target kinds that are independent of each other, per platform. Each such target gets its own
# share of the record cap. Other kinds (e.g. Media Cloud collections) qualify every target and
# stay attached to each one.
INDEPENDENT_KINDS: dict[str, tuple[str, ...]] = {
    "youtube": ("channels", "videos"),
    "telegram": ("channels",),
    "bluesky": ("actors", "queries"),
    "mediacloud": ("queries",),
    "wikimedia_pageviews": ("articles",),
    "tumblr": ("blogs", "tags"),
    "vk": ("groups",),
}


def default_studies_dir() -> Path:
    return Path.home() / ".cct" / "studies"


@dataclass
class TargetStat:
    platform: str
    target: str
    records: int = 0
    cap: int = 0
    cap_hit: bool = False
    skipped: bool = False


@dataclass
class Signoff:
    platform: str
    reviewer: str | None
    date: str | None
    note: str | None
    rules_last_reviewed: str
    rules_sha256: str | None


@dataclass
class StudyPlan:
    """Everything shown before a run: the spec, its verdict and the draft paperwork."""

    preset: StudyPreset
    spec: ProjectSpec
    report: Report
    policy: InstitutionPolicy | None
    rules: dict[str, PlatformRules]
    docs: dict[str, str]
    signoffs: list[Signoff]
    today: date

    @property
    def ok(self) -> bool:
        return self.report.ok


@dataclass
class StudyResult:
    plan: StudyPlan
    workdir: str
    started_at: str
    seconds: float = 0.0
    status: str = "blocked"  # blocked | completed | completed_with_gaps | failed | error
    config: PipelineConfig | None = None
    manifest: RunManifest | None = None
    analysis: StudyAnalysis | None = None
    targets: list[TargetStat] = field(default_factory=list)
    quota: dict[str, dict[str, int]] = field(default_factory=dict)
    error: str | None = None
    paths: dict[str, str] = field(default_factory=dict)

    @property
    def id(self) -> str:
        return Path(self.workdir).name

    @property
    def collected(self) -> bool:
        return self.manifest is not None

    def record_counts(self) -> dict[str, int]:
        if self.analysis is None:
            return {}
        return {p.platform: p.records for p in self.analysis.platforms}


# ---------------------------------------------------------------------------- planning
def _signoffs(spec: ProjectSpec, rules: Mapping[str, PlatformRules]) -> list[Signoff]:
    out = []
    for platform in dict.fromkeys(s.platform for s in spec.sources):
        r = rules.get(platform)
        if r is None:
            continue
        so = r.signoff
        out.append(
            Signoff(
                platform=platform,
                reviewer=so.reviewer if so else None,
                date=so.date.isoformat() if so else None,
                note=so.note if so else None,
                rules_last_reviewed=r.last_reviewed.isoformat(),
                rules_sha256=r.file_sha256,
            )
        )
    return out


def plan_study(
    preset: StudyPreset,
    *,
    rules_dir: Path | None = None,
    today: date | None = None,
    data_path: str | Path = "./data",
) -> StudyPlan:
    """Build the spec for a preset and run the real compliance check (no collection)."""
    today = today or datetime.now(UTC).date()
    spec = preset_spec(preset, today, data_path)
    rules = load_all_platform_rules(rules_dir)
    policy = find_policy(spec.project.institution, rules_dir)
    report = check(spec, rules, policy, today)
    unknown = [s.platform for s in spec.sources if s.platform not in rules]
    docs = {} if unknown else render_documents(spec, rules, policy, report, today)
    return StudyPlan(
        preset=preset,
        spec=spec,
        report=report,
        policy=policy,
        rules=rules,
        docs=docs,
        signoffs=_signoffs(spec, rules),
        today=today,
    )


# ------------------------------------------------------------------------------ cap
def split_targets(
    platform: str, targets: Mapping[str, list[str]]
) -> list[tuple[str, dict[str, list[str]]]]:
    """[(label, targets)] with one entry per independent target (shared kinds kept on each)."""
    kinds = INDEPENDENT_KINDS.get(platform, ())
    shared = {k: list(v) for k, v in targets.items() if k not in kinds}
    groups = [
        (value, {kind: [value], **shared}) for kind in kinds for value in targets.get(kind, [])
    ]
    if not groups:
        label = ", ".join(v for vs in targets.values() for v in vs)
        return [(label, {k: list(v) for k, v in targets.items()})]
    return groups


class PerTargetCap:
    """Wraps a catalog collector; runs it one target at a time, each capped at a record count.

    The inner collector sees the same RunContext with `source.targets` narrowed to one target
    from the spec, so it collects exactly what the spec asks for, only less of it.
    """

    def __init__(
        self,
        inner: Any,
        platform: str,
        cap: int,
        stats: list[TargetStat],
        per_target: int | None = None,
    ) -> None:
        self._inner = inner
        self._platform = platform
        self._cap = cap
        self._stats = stats
        # A fixed cap per target (a preset's per-day budget x window days) instead of cap split.
        self._per_target = per_target

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        source = ctx.source
        groups = split_targets(self._platform, source.targets)
        per_target = self._per_target or max(1, self._cap // len(groups))
        try:
            for label, targets in groups:
                stat = TargetStat(self._platform, label, cap=per_target)
                self._stats.append(stat)
                ctx.source = source.model_copy(update={"targets": targets})
                gen = self._inner.collect(ctx)
                try:
                    async for item in gen:
                        yield item
                        if not isinstance(item, CursorUpdate):
                            stat.records += 1
                            if stat.records >= per_target:
                                stat.cap_hit = True
                                break
                finally:
                    await gen.aclose()
        finally:
            ctx.source = source


# ------------------------------------------------------------------------------ run
def _new_workdir(base: Path, key: str) -> Path:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = base / f"{stamp}-{key}"
    n = 1
    while path.exists():
        n += 1
        path = base / f"{stamp}-{key}-{n}"
    path.mkdir(parents=True)
    return path


def read_outputs(manifest: RunManifest) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """platform -> record type -> rows, from the run's Parquet parts."""
    rows: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for out in manifest.outputs:
        path = Path(out)
        if not path.exists():
            continue
        rtype = path.parent.parent.name
        platform = path.parent.parent.parent.name
        rows.setdefault(platform, {}).setdefault(rtype, []).extend(pq.read_table(path).to_pylist())
    return rows


def _quota_used(state_path: Path) -> dict[str, dict[str, int]]:
    """Units charged to each platform's quota ledger by this study (account ids omitted)."""
    if not state_path.exists():
        return {}
    out: dict[str, dict[str, int]] = {}
    con = sqlite3.connect(state_path)
    try:
        for platform, bucket, used in con.execute(
            "SELECT platform, bucket, SUM(used) FROM quota GROUP BY platform, bucket"
        ):
            out.setdefault(platform, {})[bucket] = int(used)
    finally:
        con.close()
    return out


def _summary_json(result: StudyResult) -> str:
    """Counts and provenance only; no record text."""
    plan = result.plan
    a = result.analysis
    return json.dumps(
        {
            "label": PILOT_LABEL,
            "preset": plan.preset.key,
            "research_question": plan.preset.research_question,
            "spec_hash": plan.spec.spec_hash(),
            "status": result.status,
            "started_at": result.started_at,
            "seconds": round(result.seconds, 1),
            # Full report and error so results pages can be reloaded from disk (study/persist).
            "report": plan.report.model_dump(mode="json"),
            "error": result.error,
            "compliance": {
                "ok": plan.report.ok,
                "errors": [f.code for f in plan.report.errors],
                "warnings": [f.code for f in plan.report.warnings],
            },
            "signoffs": [s.__dict__ for s in plan.signoffs],
            "targets": [t.__dict__ for t in result.targets],
            "quota": result.quota,
            "gaps": [g.model_dump(mode="json") for g in result.manifest.gaps]
            if result.manifest
            else [],
            "analysis": a.summary_dict() if a else None,
        },
        indent=2,
        default=str,
    )


async def run_study(
    preset: StudyPreset,
    *,
    rules_dir: Path | None = None,
    today: date | None = None,
    studies_dir: Path | None = None,
    collector_factory: CollectorFactory | None = None,
    cap: int | None = None,
) -> StudyResult:
    """Plan, check and (only if the check passes) build and run a study.

    `collector_factory` defaults to the catalog's real collectors; tests pass a replay factory.
    """
    started = time.monotonic()
    workdir = _new_workdir(studies_dir or default_studies_dir(), preset.key)
    plan = plan_study(preset, rules_dir=rules_dir, today=today, data_path=workdir / "data")
    result = StudyResult(
        plan=plan, workdir=str(workdir), started_at=datetime.now(UTC).isoformat(timespec="seconds")
    )
    spec_path = workdir / "spec.yaml"
    dump_spec(plan.spec, spec_path)
    result.paths["spec"] = str(spec_path)
    if plan.docs:
        write_documents(plan.docs, workdir / "docs")
        result.paths["docs"] = str(workdir / "docs")
    if not plan.report.ok:
        result.status = "blocked"
        result.error = "compliance check failed: " + "; ".join(f.code for f in plan.report.errors)
        result.seconds = time.monotonic() - started
        (workdir / "study.json").write_text(_summary_json(result), encoding="utf-8")
        return result

    try:
        config = build(plan.spec, plan.rules, plan.policy, plan.today, state_dir="state")
        result.config = config
        cfg_path, _ = write_build(config, spec_path, workdir / "build")
        result.paths["pipeline"] = str(cfg_path)
        inner_factory = collector_factory or default_collector_factory

        async def factory(sc: Any, prules: Any, spec: ProjectSpec, state: Any) -> Any:
            inner = await inner_factory(sc, prules, spec, state)
            limit = cap or preset.cap_for(sc.platform)
            # An explicit `cap` (CLI --cap, tests) overrides the preset's per-day budget.
            per_target = None if cap else preset.per_target_cap(sc.platform)
            return PerTargetCap(inner, sc.platform, limit, result.targets, per_target)

        manifest = await run(
            plan.spec,
            config,
            plan.rules,
            plan.policy,
            base_dir=workdir,
            today=plan.today,
            collector_factory=factory,
            allow_pending_irb=plan.spec.project.irb.status == IRBStatus.PENDING,
        )
        result.manifest = manifest
        result.status = manifest.status
        local = workdir / "manifest.json"
        local.write_text(manifest.to_json(), encoding="utf-8")
        result.paths["manifest"] = str(local)
        result.quota = _quota_used(workdir / config.state_dir / "state.sqlite")
        window = plan.preset.window(plan.today)
        result.analysis = analyze(read_outputs(manifest), preset.topic_keywords, window)
        if manifest.errors:
            result.error = "; ".join(str(e) for e in manifest.errors)
    except Exception as exc:  # report, don't crash the page or the CLI
        log.exception("study run failed")
        result.status = "error"
        result.error = f"{type(exc).__name__}: {str(exc)[:300]}"
    finally:
        result.seconds = time.monotonic() - started
        (workdir / "study.json").write_text(_summary_json(result), encoding="utf-8")
        result.paths["summary"] = str(workdir / "study.json")
    return result
