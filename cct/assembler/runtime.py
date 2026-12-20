"""Runtime: instantiate catalog components from a PipelineConfig and run them.

Fails closed: compliance is re-checked, and the run is refused if the spec, rules files, or
catalog version changed since the build.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from cct import CATALOG_VERSION
from cct.assembler.build import BuildBlocked, PipelineConfig, SourceConfig
from cct.collectors.base import Collector, CollectorEnv
from cct.core.compliance import check
from cct.core.pipeline import Pipeline, RunContext, Stage
from cct.core.provenance import RulesRef, RunManifest, SourceSummary, utcnow_iso
from cct.core.rules import (
    InstitutionPolicy,
    PlatformRules,
    find_policy,
    load_all_platform_rules,
)
from cct.core.spec import IRBStatus, ProjectSpec, load_spec
from cct.core.state import StateStore
from cct.sinks.base import ParquetSink, Sink, SinkStage, arrow_schema
from cct.sinks.factory import make_sink
from cct.stages.dedupe import DedupeStage
from cct.stages.project import ProjectFieldsStage
from cct.stages.provenance import ProvenanceStage
from cct.stages.pseudonymize import PseudonymizeStage, load_or_create_key
from cct.stages.retention import SweepResult, honor_platform_deletions, sweep_expired
from cct.stages.validate import ValidateStage
from cct.stages.vault import LookupVault

log = logging.getLogger("cct.runtime")

CollectorFactory = Callable[[SourceConfig, PlatformRules, ProjectSpec, StateStore], Awaitable[Any]]


class StaleBuild(Exception):
    pass


class IRBNotCleared(Exception):
    pass


async def default_collector_factory(
    sc: SourceConfig, rules: PlatformRules, spec: ProjectSpec, state: StateStore
) -> Any:
    from cct.catalog import COLLECTORS

    cls = COLLECTORS.get(sc.collector)
    if cls is None:
        raise ValueError(f"collector {sc.collector!r} is not in the catalog")
    program = spec.sources[sc.index].access_program
    env = CollectorEnv(
        platform=sc.platform, rules=rules, limits=rules.effective_limits(program), state=state
    )
    return await cls.create(env)


def _verify_build(
    spec: ProjectSpec,
    config: PipelineConfig,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    today: date | None,
    allow_pending_irb: bool = False,
) -> None:
    report = check(spec, rules, policy, today)
    if not report.ok:
        raise BuildBlocked(report)
    if spec.project.irb.status == IRBStatus.PENDING and not allow_pending_irb:
        raise IRBNotCleared(
            "IRB review is pending; collection may not begin until approval or an exemption "
            "determination is recorded in the spec (or pass allow_pending_irb for test runs)."
        )
    if config.spec_hash != spec.spec_hash():
        raise StaleBuild("spec changed since `cct build`; rebuild before running")
    if config.catalog_version != CATALOG_VERSION:
        raise StaleBuild(
            f"pipeline built with catalog {config.catalog_version}, runtime is {CATALOG_VERSION}"
        )
    for platform, ref in config.rules.items():
        if platform not in rules or ref.get("sha256") != rules[platform].file_sha256:
            raise StaleBuild(f"{platform} rules changed since `cct build`; rebuild")


def _stages(
    sc: SourceConfig,
    collector_cls: Any,
    sink: Sink,
    key: bytes | None,
    vault: LookupVault | None = None,
) -> tuple[list[Stage], ValidateStage]:
    params = {s.name: s.params for s in sc.stages}
    pseudo = set(params.get("pseudonymize", {}).get("fields", []))
    schemas = {t: collector_cls.schemas[t] for t in sc.fields}
    validate = ValidateStage(sc.platform, schemas, params["validate"]["key_fields"])
    built: list[Stage] = []
    for s in sc.stages:
        if s.name == "validate":
            built.append(validate)
        elif s.name == "dedupe":
            built.append(DedupeStage())
        elif s.name == "project_fields":
            built.append(ProjectFieldsStage(s.params["fields"]))
        elif s.name == "pseudonymize":
            if key is None:
                raise RuntimeError("pseudonymize stage requires a key")
            built.append(
                PseudonymizeStage(
                    key,
                    sc.platform,
                    s.params["fields"],
                    s.params.get("key_types", []),
                    vault=vault if s.params.get("vault") else None,
                    named=s.params.get("named", []),
                    named_fields=s.params.get("named_fields", []),
                )
            )
        elif s.name == "provenance":
            built.append(ProvenanceStage(s.params["collector"], s.params["source_api_version"]))
        elif s.name == "sink":
            arrow = {
                t: arrow_schema(collector_cls.schemas[t], flds, pseudo)
                for t, flds in sc.fields.items()
            }
            built.append(SinkStage(sink, sc.platform, arrow, s.params["delete_after_days"]))
        else:
            raise ValueError(f"stage {s.name!r} is not in the catalog")
    return built, validate


def _output_dir(sink: Sink) -> Path | None:
    if isinstance(sink, ParquetSink) and sink.name == "local_parquet":
        return Path(sink.base)
    return None


def _open_vault(config: PipelineConfig, sink: Sink) -> LookupVault | None:
    if not config.vault_path:
        return None
    return LookupVault(config.vault_path, forbidden_parent=_output_dir(sink))


def new_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)


async def run(
    spec: ProjectSpec,
    config: PipelineConfig,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    *,
    base_dir: Path,
    today: date | None = None,
    collector_factory: CollectorFactory | None = None,
    sink: Sink | None = None,
    allow_pending_irb: bool = False,
) -> RunManifest:
    from cct.catalog import COLLECTORS

    _verify_build(spec, config, rules, policy, today, allow_pending_irb)
    factory = collector_factory or default_collector_factory
    state = StateStore(base_dir / config.state_dir / "state.sqlite")
    sink = sink or make_sink(spec.outputs, base_dir)

    key: bytes | None = None
    if any(s.name == "pseudonymize" for sc in config.sources for s in sc.stages):
        forbidden = (
            Path(sink.base)
            if isinstance(sink, ParquetSink) and sink.name == "local_parquet"
            else None
        )
        key = load_or_create_key(Path(config.key_path), forbidden_parent=forbidden)
    vault = _open_vault(config, sink)

    run_id = new_run_id()
    manifest = RunManifest(
        run_id=run_id,
        spec_hash=config.spec_hash,
        spec_title=spec.project.title,
        started_at=utcnow_iso(),
        rules=[
            RulesRef(name=p, last_reviewed=r["last_reviewed"] or "", file_sha256=r.get("sha256"))
            for p, r in config.rules.items()
        ],
        policy=RulesRef(
            name=policy.institution,
            last_reviewed=policy.last_reviewed.isoformat(),
            file_sha256=policy.file_sha256,
        )
        if policy
        else None,
        named_accounts={
            p: list(v) for p, v in sorted(spec.privacy.named_accounts.accounts.items())
        },
        named_accounts_justification=spec.privacy.named_accounts.justification
        if spec.privacy.named_accounts.used
        else None,
    )
    state.start_run(run_id, config.spec_hash, manifest.started_at)

    try:
        for sc in config.sources:
            source = spec.sources[sc.index]
            prules = rules[sc.platform]
            collector_cls = COLLECTORS[sc.collector]
            ctx = RunContext(
                run_id=run_id,
                spec=spec,
                spec_hash=config.spec_hash,
                source=source,
                rules=prules,
                state=state,
            )
            stages, validate = _stages(sc, collector_cls, sink, key, vault)
            pipeline = Pipeline(stages, batch_size=sc.batch_size)
            manifest.pipeline.append(
                f"{sc.platform}: {sc.collector}@{sc.collector_version} -> "
                + " -> ".join(pipeline.stage_names)
            )
            try:
                collector: Collector = await factory(sc, prules, spec, state)
            except Exception as exc:
                manifest.errors.append(f"{sc.platform}: cannot start collector: {exc}")
                continue
            try:
                await pipeline.run(collector.collect(ctx), ctx)
            except Exception as exc:
                log.exception("source %s failed", sc.platform)
                manifest.errors.append(f"{sc.platform}: {type(exc).__name__}: {str(exc)[:300]}")
            finally:
                await collector.aclose()
            manifest.sources.append(
                SourceSummary(
                    platform=sc.platform,
                    collector=f"{sc.collector}@{sc.collector_version}",
                    source_api_version=sc.source_api_version,
                    targets=source.targets,
                    window={
                        "start": source.window.start.isoformat(),
                        "end": source.window.end.isoformat(),
                    },
                    records={
                        k.removeprefix("written_"): v
                        for k, v in ctx.counts.items()
                        if k.startswith("written_")
                    },
                    duplicates_skipped=ctx.counts.get("duplicates", 0),
                )
            )
            manifest.gaps += ctx.gaps
            manifest.outputs += ctx.outputs
            manifest.notes += validate.notes
    finally:
        manifest.finished_at = utcnow_iso()
        if manifest.errors:
            manifest.status = "failed"
        elif manifest.gaps:
            manifest.status = "completed_with_gaps"
        else:
            manifest.status = "completed"
        text = manifest.to_json()
        local = base_dir / config.state_dir / "manifests" / f"{run_id}.json"
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_text(text, encoding="utf-8")
        uri = sink.write_text(f"_manifests/{run_id}.json", text)
        state.finish_run(run_id, manifest.status, manifest.finished_at, uri)
        state.close()
        if vault is not None:
            vault.close()
    return manifest


def load_context(
    spec_path: Path, policy_path: Path | None = None, rules_dir: Path | None = None
) -> tuple[ProjectSpec, dict[str, PlatformRules], InstitutionPolicy | None]:
    from cct.core.rules import load_policy

    spec = load_spec(spec_path)
    rules = load_all_platform_rules(rules_dir)
    policy = (
        load_policy(policy_path)
        if policy_path
        else find_policy(spec.project.institution, rules_dir)
    )
    return spec, rules, policy


def run_from_files(spec_path: str, config_path: str) -> int:
    """Entry point for generated run scripts. Never bypasses the IRB gate."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    spec, rules, policy = load_context(Path(spec_path))
    config = PipelineConfig.model_validate_json(Path(config_path).read_text(encoding="utf-8"))
    manifest = asyncio.run(run(spec, config, rules, policy, base_dir=Path(spec_path).parent))
    print(manifest.to_json())
    return 0 if manifest.status != "failed" else 1


async def retention_maintenance(
    spec: ProjectSpec,
    config: PipelineConfig,
    rules: Mapping[str, PlatformRules],
    *,
    base_dir: Path,
    check_deletions: bool,
    today: date | None = None,
    collector_factory: CollectorFactory | None = None,
    sink: Sink | None = None,
) -> dict[str, SweepResult]:
    """Delete expired files; optionally remove records deleted on the platform."""
    state = StateStore(base_dir / config.state_dir / "state.sqlite")
    sink = sink or make_sink(spec.outputs, base_dir)
    vault = _open_vault(config, sink)
    results: dict[str, SweepResult] = {"expired": sweep_expired(state, sink, today, vault)}
    if check_deletions and spec.retention.honor_platform_deletions:
        factory = collector_factory or default_collector_factory
        for sc in config.sources:
            collector = await factory(sc, rules[sc.platform], spec, state)
            try:
                res = await honor_platform_deletions(
                    state, sink, sc.platform, collector.exists, vault=vault
                )
                results[f"deleted:{sc.platform}"] = res
                # `cct export` uses this to confirm pending deletions were honored.
                state.record_deletion_check(
                    sc.platform, res.removed_records, res.unverifiable_records
                )
            finally:
                await collector.aclose()
    if vault is not None:
        vault.close()
    state.close()
    return results
