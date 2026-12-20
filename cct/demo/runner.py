"""Run a demo scenario end to end: compliance check, build, run, outputs and paperwork.

The real compliance verdict (with the shipped rules) is always reported. Platforms whose rules
are `needs_review` are blocked for real use; for the offline replay only, the runner treats that
platform as active so the collector and pipeline can be shown. This override exists only here,
applies only to synthetic replayed data with no network, and is labeled in every result.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from cct.assembler.build import PipelineConfig, build
from cct.assembler.runtime import run
from cct.core.compliance import Report, check
from cct.core.provenance import RunManifest
from cct.core.rules import (
    InstitutionPolicy,
    PlatformRules,
    default_rules_dir,
    load_all_platform_rules,
    load_policy,
)
from cct.core.spec import ProjectSpec
from cct.demo.base import DemoScenario, Replay
from cct.docs_gen.render import render_documents

DEMO_POLICY = "example.yaml"


@dataclass
class DemoResult:
    platform: str
    title: str
    summary: str
    highlights: list[str]
    spec: ProjectSpec
    real_report: Report  # verdict with the shipped rules (what a researcher would get)
    replay_report: Report  # verdict used for the replay (needs_review treated as active)
    status_overridden: bool
    config: PipelineConfig | None = None
    manifest: RunManifest | None = None
    records: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    record_counts: dict[str, int] = field(default_factory=dict)
    calls: list[dict[str, Any]] = field(default_factory=list)
    docs: dict[str, str] = field(default_factory=dict)
    workdir: str = ""
    error: str | None = None

    @property
    def stages(self) -> list[str]:
        if not self.config or not self.config.sources:
            return []
        return [s.name for s in self.config.sources[0].stages]


def demo_policy() -> InstitutionPolicy:
    return load_policy(default_rules_dir() / "institutions" / DEMO_POLICY)


def demo_spec(scenario: DemoScenario, workdir: Path) -> ProjectSpec:
    raw = dict(scenario.spec)
    raw["outputs"] = {"sink": "local_parquet", "path": str(workdir / "data")}
    return ProjectSpec.model_validate(raw)


def _replay_rules(
    rules: dict[str, PlatformRules], platform: str
) -> tuple[dict[str, PlatformRules], bool]:
    r = rules.get(platform)
    if r is None or r.status == "active":
        return rules, False
    return {**rules, platform: r.model_copy(update={"status": "active"})}, True


async def run_demo(
    scenario: DemoScenario,
    workdir: Path | None = None,
    today: date | None = None,
    sample_rows: int = 25,
) -> DemoResult:
    today = today or date.today()
    workdir = Path(workdir or tempfile.mkdtemp(prefix=f"cct-demo-{scenario.platform}-"))
    workdir.mkdir(parents=True, exist_ok=True)
    rules = load_all_platform_rules()
    policy = demo_policy()
    spec = demo_spec(scenario, workdir)
    real = check(spec, rules, policy, today)
    replay_rules, overridden = _replay_rules(rules, scenario.platform)
    replay_report = check(spec, replay_rules, policy, today)
    result = DemoResult(
        platform=scenario.platform,
        title=scenario.title,
        summary=scenario.summary,
        highlights=scenario.highlights,
        spec=spec,
        real_report=real,
        replay_report=replay_report,
        status_overridden=overridden,
        workdir=str(workdir),
    )
    result.docs = render_documents(spec, rules, policy, real, today)
    if not replay_report.ok:
        result.error = "the demo spec does not pass compliance: " + "; ".join(
            f.code for f in replay_report.errors
        )
        return result

    replay = Replay(scenario.platform)
    scenario.replay_routes(replay)
    config = build(
        spec,
        replay_rules,
        policy,
        today,
        state_dir="state",
        key_path=str(workdir / "keys" / "demo-pseudonym.key"),
    )
    result.config = config

    async def factory(sc: Any, prules: PlatformRules, s: ProjectSpec, state: Any) -> Any:
        return await scenario.make_collector(prules, state, replay)

    manifest = await run(
        spec,
        config,
        replay_rules,
        policy,
        base_dir=workdir,
        today=today,
        collector_factory=factory,
        allow_pending_irb=True,  # demo specs are IRB "pending"; replay of synthetic data only
    )
    result.manifest = manifest
    result.calls = [
        {"method": c.method, "url": c.url, "status": c.status, "body": c.body} for c in replay.calls
    ]
    for out in manifest.outputs:
        path = Path(out)
        if not path.exists():
            continue
        rtype = path.parent.parent.name
        table = pq.read_table(path)
        result.record_counts[rtype] = result.record_counts.get(rtype, 0) + table.num_rows
        rows = result.records.setdefault(rtype, [])
        if len(rows) < sample_rows:
            rows += table.slice(0, sample_rows - len(rows)).to_pylist()
    if manifest.errors:
        result.error = "; ".join(str(e) for e in manifest.errors)
    return result
