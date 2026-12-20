"""Assemble a pipeline configuration from a compliant spec, using catalog components only.

The assembler selects and parameterizes registered components; it never generates
collection code. The output is a JSON config plus a tiny run script that calls the runtime.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

from jinja2 import Environment, PackageLoader, StrictUndefined
from pydantic import BaseModel, Field

from cct import CATALOG_VERSION
from cct.catalog import COLLECTORS, SINKS, STAGE_ORDER
from cct.core.compliance import Report, check
from cct.core.named import named_set
from cct.core.provenance import utcnow_iso
from cct.core.rules import InstitutionPolicy, PlatformRules
from cct.core.spec import ProjectSpec
from cct.stages.pseudonymize import default_key_path
from cct.stages.vault import default_vault_path


class BuildBlocked(Exception):
    def __init__(self, report: Report) -> None:
        msgs = "; ".join(f"[{e.code}] {e.message}" for e in report.errors)
        super().__init__(f"compliance check failed: {msgs}")
        self.report = report


class StageConfig(BaseModel):
    name: str
    params: dict[str, Any] = Field(default_factory=dict)


class SourceConfig(BaseModel):
    index: int
    platform: str
    collector: str
    collector_version: str
    source_api_version: str
    fields: dict[str, list[str]]
    stages: list[StageConfig]
    batch_size: int = 500


class PipelineConfig(BaseModel):
    config_version: int = 1
    spec_hash: str
    catalog_version: str = CATALOG_VERSION
    built_at: str
    project_slug: str
    state_dir: str
    key_path: str
    # Deletion-lookup vault (spec opt-in); None when no pseudonymized record keys need one.
    vault_path: str | None = None
    sink: str
    output_path: str
    compliance_warnings: list[str] = Field(default_factory=list)
    rules: dict[str, dict[str, str | None]] = Field(default_factory=dict)
    sources: list[SourceConfig]


def project_slug(spec: ProjectSpec) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", spec.project.title.lower()).strip("-")[:48]
    return slug or f"project-{spec.spec_hash()[:12]}"


def build(
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    today: date | None = None,
    state_dir: str | None = None,
    key_path: str | None = None,
    batch_size: int = 500,
) -> PipelineConfig:
    report = check(spec, rules, policy, today)
    if not report.ok:
        raise BuildBlocked(report)
    if spec.outputs.sink not in SINKS:
        raise ValueError(f"sink {spec.outputs.sink!r} is not in the catalog")

    slug = project_slug(spec)
    sources: list[SourceConfig] = []
    for i, src in enumerate(spec.sources):
        r = rules[src.platform]
        collector = COLLECTORS.get(src.platform)
        if collector is None:
            raise ValueError(f"no catalog collector for platform {src.platform!r}")
        fields = src.fields_by_type(r.default_record_type)
        for rtype, flist in fields.items():
            missing = set(flist) - set(collector.schemas.get(rtype, {}))
            if missing:
                raise ValueError(
                    f"collector {collector.name} cannot produce {rtype} fields {missing}"
                )
        collected = {f for fl in fields.values() for f in fl}
        pseudo = sorted(f for f in spec.privacy.pseudonymize if f in collected)
        key_types = sorted(
            t
            for t in fields
            if r.record_types[t].identifier_key_fields and not spec.privacy.retain_raw_identifiers
        )
        # Named institutional accounts: only where the rules permit it, only in the rules'
        # named_account_fields, and only for fields that are being pseudonymized.
        named: list[str] = []
        named_fields: list[str] = []
        listed = spec.privacy.named_accounts.accounts.get(src.platform, [])
        if listed and r.named_accounts.permitted:
            named = sorted(named_set(src.platform, listed))
            named_fields = sorted(
                {f for t in fields for f in r.record_types[t].named_account_fields} & set(pseudo)
            )
        stage_params: dict[str, dict[str, Any]] = {
            "validate": {"key_fields": {t: r.record_types[t].key_fields for t in fields}},
            "dedupe": {},
            "project_fields": {"fields": fields},
            "pseudonymize": {
                "fields": pseudo,
                "key_types": key_types,
                "vault": bool(key_types) and spec.privacy.deletion_lookup_vault,
                "named": named if named_fields else [],
                "named_fields": named_fields if named else [],
            },
            "provenance": {
                "collector": f"{collector.name}@{collector.version}",
                "source_api_version": collector.source_api_version,
            },
            "sink": {"delete_after_days": spec.retention.delete_after_days},
        }
        stages = [StageConfig(name=n, params=stage_params[n]) for n in STAGE_ORDER]
        if not pseudo and not key_types:
            stages = [s for s in stages if s.name != "pseudonymize"]
        sources.append(
            SourceConfig(
                index=i,
                platform=src.platform,
                collector=collector.name,
                collector_version=collector.version,
                source_api_version=collector.source_api_version,
                fields=fields,
                stages=stages,
                batch_size=batch_size,
            )
        )

    resolved_key_path = key_path or str(default_key_path(slug))
    needs_vault = any(
        s.params.get("vault") for sc in sources for s in sc.stages if s.name == "pseudonymize"
    )
    return PipelineConfig(
        spec_hash=spec.spec_hash(),
        built_at=utcnow_iso(),
        project_slug=slug,
        state_dir=state_dir or str(Path(".cct") / "state" / slug),
        key_path=resolved_key_path,
        vault_path=str(default_vault_path(resolved_key_path)) if needs_vault else None,
        sink=spec.outputs.sink,
        output_path=spec.outputs.path,
        compliance_warnings=[w.code for w in report.warnings],
        rules={
            p: {"last_reviewed": rules[p].last_reviewed.isoformat(), "sha256": rules[p].file_sha256}
            for p in sorted({s.platform for s in spec.sources})
        },
        sources=sources,
    )


def write_build(config: PipelineConfig, spec_path: Path, out_dir: Path) -> tuple[Path, Path]:
    """Write pipeline.json and run_pipeline.py into out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    cfg_path = out_dir / "pipeline.json"
    cfg_path.write_text(config.model_dump_json(indent=2), encoding="utf-8")
    env = Environment(
        loader=PackageLoader("cct.assembler", "templates"),
        undefined=StrictUndefined,
        keep_trailing_newline=True,
    )
    script = env.get_template("run_pipeline.py.j2").render(
        spec_path=str(spec_path.resolve()),
        config_path=str(cfg_path.resolve()),
        spec_hash=config.spec_hash,
        catalog_version=config.catalog_version,
        built_at=config.built_at,
    )
    script_path = out_dir / "run_pipeline.py"
    script_path.write_text(script, encoding="utf-8")
    return cfg_path, script_path
