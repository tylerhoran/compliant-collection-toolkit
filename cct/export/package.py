"""Build a replication package from a finished run (`cct export`).

The package lets another team rebuild the same pipeline from catalog components, and lets a
journal or archive check what was shared. What goes in depends on the tier and on each
platform's `sharing` rule. It fails closed: no package is written if compliance fails now, if
retention deadlines have passed, or if platform deletions may not have been honored.

Pseudonymization keys, the deletion-lookup vault and raw identifiers never go in a package.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import shutil
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import yaml

from cct import CATALOG_VERSION
from cct.assembler.build import PipelineConfig, build, project_slug
from cct.core.compliance import Report, check
from cct.core.pipeline import KEY_KEY, PROVENANCE_KEY
from cct.core.provenance import RunManifest, utcnow_iso
from cct.core.rules import (
    InstitutionPolicy,
    PlatformRules,
    default_rules_dir,
    find_policy,
    load_all_platform_rules,
    load_policy,
)
from cct.core.spec import ProjectSpec, dump_spec, load_spec
from cct.core.state import StateStore
from cct.docs_gen.render import DRAFT_HEADER, render_documents
from cct.export.tiers import (
    AGGREGATE_COLUMNS,
    PlatformDecision,
    Tier,
    aggregate_date_column,
    decide,
    plan_columns,
)
from cct.sinks.factory import make_sink
from cct.stages.pseudonymize import KEY_ENV
from cct.stages.retention import sweep_expired
from cct.stages.vault import LookupVault

PACKAGE_FORMAT = 1
CHECKSUMS = "CHECKSUMS.sha256"
EXPORT_META = "export.json"
# Never copied into a package; also what verify_package looks for.
FORBIDDEN_SUFFIXES = (".key", ".pem", ".sqlite", ".sqlite3", ".db", ".env")
FORBIDDEN_TEXT = ("-----BEGIN", f"{KEY_ENV}=")


class ExportRefused(Exception):
    """The run cannot be exported now. `reasons` says why and what to do."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("export refused:\n" + "\n".join(f"- {r}" for r in reasons))
        self.reasons = reasons


@dataclass
class RunInputs:
    spec_path: Path
    spec: ProjectSpec
    base_dir: Path
    config: PipelineConfig | None
    state_db: Path


@dataclass
class ExportResult:
    path: Path
    tier: Tier
    decisions: list[PlatformDecision]
    files: list[dict[str, Any]]
    n_files: int
    size_bytes: int
    zip_path: Path | None = None
    notes: list[str] = field(default_factory=list)


# --------------------------------------------------------------------------- inputs


def resolve_run(target: Path, config_path: Path | None = None) -> RunInputs:
    """Find the spec, pipeline config and run state for a run directory or spec file.

    A run directory holds `spec.yaml` (and optionally `pipeline.json` or `build/pipeline.json`);
    a spec file's directory is the run's base directory, as for `cct run`.
    """
    target = target.resolve()
    if target.is_dir():
        spec_path = target / "spec.yaml"
        if not spec_path.exists():
            raise ExportRefused([f"{target} has no spec.yaml; pass the spec file instead"])
    else:
        spec_path = target
    base_dir = spec_path.parent
    spec = load_spec(spec_path)
    candidates = (
        [config_path]
        if config_path
        else [base_dir / "pipeline.json", base_dir / "build" / "pipeline.json"]
    )
    config: PipelineConfig | None = None
    for c in candidates:
        if c is not None and c.exists():
            config = PipelineConfig.model_validate_json(c.read_text(encoding="utf-8"))
            break
    if config_path and config is None:
        raise ExportRefused([f"pipeline config {config_path} not found"])
    state_dir = config.state_dir if config else str(Path(".cct") / "state" / project_slug(spec))
    state_db = base_dir / state_dir / "state.sqlite"
    if not state_db.exists():
        raise ExportRefused([f"no run state at {state_db}; run `cct run` first"])
    return RunInputs(spec_path, spec, base_dir, config, state_db)


# --------------------------------------------------------------------------- gates


def _parse_dt(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def deletion_gate(
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    state: StateStore,
    files: list[dict[str, Any]],
    today: date,
) -> list[str]:
    """Reasons the stored data may still hold content the platform requires to be removed.

    For each platform whose terms (or the spec) require honoring deletions and that set a
    deadline, every file must have been collected or checked against the platform within that
    deadline. Checks that could not verify every record do not count.
    """
    reasons: list[str] = []
    for platform in sorted({f["platform"] for f in files}):
        r = rules.get(platform)
        if r is None:
            continue
        program = next((s.access_program for s in spec.sources if s.platform == platform), None)
        ret = r.effective_retention(program)
        if not (ret.honor_deletions_required or spec.retention.honor_platform_deletions):
            continue
        deadline = ret.deletion_request_days or ret.must_refresh_or_delete_days
        if deadline is None:
            continue
        last = state.last_deletion_check(platform)
        checked = _parse_dt(last["checked_at"]).date() if last else None
        oldest = min(
            max(_parse_dt(f["written_at"]).date(), checked or date.min)
            for f in files
            if f["platform"] == platform
        )
        age = (today - oldest).days
        if age > deadline:
            reasons.append(
                f"{platform}: stored data was last verified against the platform {age} days ago; "
                f"its terms require removing deleted content within {deadline} days. Run "
                "`cct retention <spec.yaml> --check-deletions` (every record must be "
                "verifiable), then export again"
            )
    return reasons


def _gates(
    inputs: RunInputs,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    state: StateStore,
    today: date,
    sweep: bool,
    sink: Any,
) -> tuple[Report, list[dict[str, Any]], list[str]]:
    spec = inputs.spec
    notes: list[str] = []
    reasons: list[str] = []
    report = check(spec, rules, policy, today)
    for e in report.errors:
        reasons.append(f"compliance check fails now: [{e.code}] {e.message}")

    expired = state.expired_files(today)
    if expired and sweep:
        vault = (
            LookupVault(inputs.config.vault_path)
            if inputs.config and inputs.config.vault_path
            else None
        )
        res = sweep_expired(state, sink, today, vault)
        if vault is not None:
            vault.close()
        notes.append(f"retention sweep deleted {len(res.deleted_files)} expired files first")
    elif expired:
        reasons.append(
            f"{len(expired)} stored files are past their retention deadline and must be deleted "
            "first: run `cct retention <spec.yaml>` (or `cct export --sweep`)"
        )

    runs = {r["run_id"]: r for r in state.runs()}
    files = [
        f for f in state.files() if runs.get(f["run_id"], {}).get("spec_hash") == spec.spec_hash()
    ]
    other = [f for f in state.files() if f not in files]
    if other:
        notes.append(
            f"{len(other)} stored files from runs of other spec versions were not exported"
        )
    if not files:
        reasons.append("no stored data from a run of this spec version; run `cct run` first")
    missing = [f["uri"] for f in files if not _exists(sink, f["uri"])]
    if missing:
        reasons.append(f"{len(missing)} registered data files are missing (e.g. {missing[0]})")
    if not expired or sweep:
        reasons += deletion_gate(spec, rules, state, files, today)
    if reasons:
        raise ExportRefused(reasons)
    return report, files, notes


def _exists(sink: Any, uri: str) -> bool:
    try:
        sink.read_table(uri).schema  # noqa: B018
    except Exception:
        return False
    return True


# --------------------------------------------------------------------------- build


def build_package(
    target: Path,
    dest: Path,
    tier: Tier,
    *,
    config_path: Path | None = None,
    rules_dir: Path | None = None,
    policy_path: Path | None = None,
    today: date | None = None,
    sweep: bool = False,
    make_zip: bool = False,
) -> ExportResult:
    """Build a replication package of `tier` for the run at `target` into `dest`."""
    today = today or date.today()
    inputs = resolve_run(target, config_path)
    spec = inputs.spec
    rules_base = rules_dir or default_rules_dir()
    rules = load_all_platform_rules(rules_base)
    policy = (
        load_policy(policy_path)
        if policy_path
        else find_policy(spec.project.institution, rules_base)
    )
    if dest.exists() and any(dest.iterdir()):
        raise ExportRefused([f"destination {dest} is not empty"])

    state = StateStore(inputs.state_db)
    try:
        sink = make_sink(spec.outputs, inputs.base_dir)
        report, files, notes = _gates(inputs, rules, policy, state, today, sweep, sink)
        platforms = sorted({s.platform for s in spec.sources})
        decisions = [decide(p, rules.get(p), tier) for p in platforms]
        final = dest
        dest = dest.parent / f".{dest.name}.partial"
        if dest.exists():
            shutil.rmtree(dest)
        dest.mkdir(parents=True)
        written = _write_data(dest, spec, rules, decisions, files, sink, tier)
        manifests = _manifests(inputs, state, spec)
        retention_rows = [
            {
                "platform": f["platform"],
                "record_type": f["record_type"],
                "delete_after": f["delete_after"],
            }
            for f in files
        ]
        null_rates = _null_rates(sink, files)
    except BaseException:
        if dest.name.endswith(".partial") and dest.exists():
            shutil.rmtree(dest)
        raise
    finally:
        state.close()
    try:
        _finish(
            dest,
            inputs,
            spec,
            rules,
            rules_base,
            policy,
            report,
            today,
            tier,
            decisions,
            written,
            manifests,
            files,
            retention_rows,
            null_rates,
            notes,
            platforms,
        )
    except BaseException:
        shutil.rmtree(dest, ignore_errors=True)
        raise
    if final.exists():
        final.rmdir()  # verified empty above
    dest.rename(final)
    dest = final

    all_files = [p for p in dest.rglob("*") if p.is_file()]
    result = ExportResult(
        path=dest,
        tier=tier,
        decisions=decisions,
        files=written,
        n_files=len(all_files),
        size_bytes=sum(p.stat().st_size for p in all_files),
        notes=notes,
    )
    if make_zip:
        archive = shutil.make_archive(str(dest), "zip", root_dir=dest)
        result.zip_path = Path(archive)
    return result


def _finish(
    dest: Path,
    inputs: RunInputs,
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    rules_base: Path,
    policy: InstitutionPolicy | None,
    report: Report,
    today: date,
    tier: Tier,
    decisions: list[PlatformDecision],
    written: list[dict[str, Any]],
    manifests: list[RunManifest],
    files: list[dict[str, Any]],
    retention_rows: list[dict[str, Any]],
    null_rates: dict[tuple[str, str], dict[str, float]],
    notes: list[str],
    platforms: list[str],
) -> None:
    snapshot = _snapshot_date(manifests, files)
    meta: dict[str, Any] = {
        "package_format": PACKAGE_FORMAT,
        "tier": tier,
        "created_at": utcnow_iso(),
        "created_on": today.isoformat(),
        "spec_hash": spec.spec_hash(),
        "catalog_version": CATALOG_VERSION,
        "data_snapshot_date": snapshot,
        "runs": [m.run_id for m in manifests],
        "decisions": [d.to_dict() for d in decisions],
        "files": written,
        "rules": {
            p: {
                "file_sha256": rules[p].file_sha256,
                "content_sha256": rules[p].content_sha256,
                "signoff": rules[p].signoff_state,
                "sharing": _sharing_json(rules[p]),
            }
            for p in platforms
            if p in rules
        },
        "compliance": {
            "ok": report.ok,
            "checked_on": today.isoformat(),
            "warnings": [w.code for w in report.warnings],
        },
        "notes": notes,
    }
    if tier != "public":
        meta["retention_obligations"] = {
            "delete_after_days": spec.retention.delete_after_days,
            "honor_platform_deletions": spec.retention.honor_platform_deletions,
            "files": retention_rows,
        }
    _write_spec(dest, spec)
    _write_rules(dest, rules_base, rules, platforms, policy)
    _write_manifests(dest, manifests, rules)
    _write_environment(dest)
    _write_replicate(dest, spec, rules, policy, today)
    _write_docs(dest, spec, rules, policy, report, today, tier, decisions)
    _write_codebook(dest, spec, rules, decisions, written, tier, null_rates)
    (dest / EXPORT_META).write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    (dest / "CITATION.cff").write_text(_citation(spec, today, tier), encoding="utf-8")
    (dest / "README.md").write_text(
        _readme(spec, tier, decisions, written, snapshot, today, notes), encoding="utf-8"
    )
    _guard_key_material(dest, inputs)
    write_checksums(dest)


def _sharing_json(rules: PlatformRules) -> dict[str, Any] | None:
    return rules.sharing.model_dump(mode="json") if rules.sharing is not None else None


def _write_data(
    dest: Path,
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    decisions: list[PlatformDecision],
    files: list[dict[str, Any]],
    sink: Any,
    tier: Tier,
) -> list[dict[str, Any]]:
    from cct.catalog import COLLECTORS

    written: list[dict[str, Any]] = []
    for d in decisions:
        if not d.included:
            continue
        r = rules[d.platform]
        by_type: dict[str, list[pa.Table]] = {}
        for f in files:
            if f["platform"] == d.platform:
                by_type.setdefault(f["record_type"], []).append(sink.read_table(f["uri"]))
        for rtype, tables in sorted(by_type.items()):
            table = pa.concat_tables(tables, promote_options="default")
            out_dir = dest / "data" / d.platform
            out_dir.mkdir(parents=True, exist_ok=True)
            entry: dict[str, Any] = {"platform": d.platform, "record_type": rtype, "mode": d.mode}
            if d.mode == "aggregates_only":
                schema = COLLECTORS[d.platform].schemas.get(rtype, {})
                agg = _daily_counts(table, rtype, aggregate_date_column(schema, table.column_names))
                rel = f"data/{d.platform}/{rtype}_daily_counts.csv"
                pacsv.write_csv(agg, dest / rel)
                entry.update(path=rel, columns=list(agg.column_names), rows=agg.num_rows)
                written.append(entry)
                continue
            plan = plan_columns(d, spec, r, rtype, table.column_names)
            if plan.excluded_reason:
                entry.update(path=None, excluded=plan.excluded_reason)
                written.append(entry)
                continue
            out = table.select(plan.keep)
            if tier == "public":
                rel = f"data/{d.platform}/{rtype}.csv"
                pacsv.write_csv(out, dest / rel)
            else:
                rel = f"data/{d.platform}/{rtype}.parquet"
                pq.write_table(out, dest / rel)
            entry.update(path=rel, columns=plan.keep, dropped=plan.dropped, rows=out.num_rows)
            written.append(entry)
    return written


def _daily_counts(table: pa.Table, rtype: str, date_col: str | None) -> pa.Table:
    if date_col is None or table.num_rows == 0:
        return pa.table(
            {"date": pa.array(["all"]), "record_type": [rtype], "n_records": [table.num_rows]}
        )
    col = table[date_col]
    if pa.types.is_timestamp(col.type):
        col = pc.cast(col, pa.date32())
    days = pc.strftime(col, format="%Y-%m-%d") if not pa.types.is_string(col.type) else col
    counts = pa.table({"date": days}).group_by("date").aggregate([("date", "count")])
    counts = counts.rename_columns(["date", "n_records"]).sort_by("date")
    n = counts.num_rows
    return pa.table(
        {
            "date": pc.fill_null(counts["date"], "unknown"),
            "record_type": [rtype] * n,
            "n_records": counts["n_records"],
        }
    ).select(AGGREGATE_COLUMNS)


def _manifests(inputs: RunInputs, state: StateStore, spec: ProjectSpec) -> list[RunManifest]:
    out: list[RunManifest] = []
    state_dir = inputs.state_db.parent
    for run in state.runs():
        if run["spec_hash"] != spec.spec_hash():
            continue
        local = state_dir / "manifests" / f"{run['run_id']}.json"
        if local.exists():
            out.append(RunManifest.from_json(local.read_text(encoding="utf-8")))
    return out


def _snapshot_date(manifests: list[RunManifest], files: list[dict[str, Any]]) -> str:
    stamps = [m.finished_at for m in manifests if m.finished_at] or [f["written_at"] for f in files]
    return max(_parse_dt(s) for s in stamps).date().isoformat() if stamps else ""


# --------------------------------------------------------------------------- metadata files


def _write_spec(dest: Path, spec: ProjectSpec) -> None:
    dump_spec(spec, dest / "spec.yaml")
    if load_spec(dest / "spec.yaml").spec_hash() != spec.spec_hash():
        raise RuntimeError("spec.yaml does not round-trip to the same spec hash")
    (dest / "spec.sha256").write_text(spec.spec_hash() + "\n", encoding="utf-8")


def _write_rules(
    dest: Path,
    rules_base: Path,
    rules: Mapping[str, PlatformRules],
    platforms: list[str],
    policy: InstitutionPolicy | None,
) -> None:
    (dest / "rules" / "platforms").mkdir(parents=True, exist_ok=True)
    for p in platforms:
        src = rules_base / "platforms" / f"{p}.yaml"
        if p in rules and src.exists():
            if hashlib.sha256(src.read_bytes()).hexdigest() != rules[p].file_sha256:
                raise RuntimeError(f"{src} changed during export")
            shutil.copyfile(src, dest / "rules" / "platforms" / f"{p}.yaml")
    if policy is not None:
        for path in sorted((rules_base / "institutions").glob("*.yaml")):
            if hashlib.sha256(path.read_bytes()).hexdigest() == policy.file_sha256:
                (dest / "rules" / "institutions").mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, dest / "rules" / "institutions" / path.name)


def _write_manifests(
    dest: Path, manifests: list[RunManifest], rules: Mapping[str, PlatformRules]
) -> None:
    changed = sorted(
        {
            ref.name
            for m in manifests
            for ref in m.rules
            if ref.name in rules and ref.file_sha256 != rules[ref.name].file_sha256
        }
    )
    doc = {
        "runs": [json.loads(m.to_json()) for m in manifests],
        "rules_changed_since_run": changed,
        "note": (
            "rules/ holds the rules files as they are at export time. For the platforms in "
            "rules_changed_since_run the file changed after the run; the run used the version "
            "whose sha256 is recorded in that run's `rules` entry."
        ),
    }
    (dest / "manifest.json").write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent.parent


def _write_environment(dest: Path) -> None:
    import platform as _platform

    env_dir = dest / "environment"
    env_dir.mkdir(parents=True, exist_ok=True)
    root = _repo_root()
    copied = []
    for name in ("uv.lock", "pyproject.toml"):
        if (root / name).exists():
            shutil.copyfile(root / name, env_dir / name)
            copied.append(name)
    info = {
        "catalog_version": CATALOG_VERSION,
        "python": sys.version.split()[0],
        "implementation": _platform.python_implementation(),
        "os": _platform.system(),
        "files": copied,
    }
    (env_dir / "environment.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")


def _write_replicate(
    dest: Path,
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    today: date,
) -> None:
    slug = project_slug(spec)
    config = build(
        spec,
        rules,
        policy,
        today,
        state_dir=f".cct/state/{slug}",
        key_path=f"~/.cct/keys/{slug}.key",
    )
    (dest / "build").mkdir(exist_ok=True)
    (dest / "build" / "pipeline.json").write_text(config.model_dump_json(indent=2) + "\n")
    script = f"""#!/usr/bin/env bash
# Rebuild and re-run this study's pipeline from cct catalog components only.
# Requires cct {CATALOG_VERSION} (see environment/) and your own platform credentials
# (environment variables; see the cct README). Nothing here contains keys or credentials.
set -euo pipefail
cd "$(dirname "$0")"

# 1. Confirm the spec hash matches the one this package was built from.
expected="$(cat spec.sha256)"
actual="$(uv run python - <<'PY'
from cct.core.spec import load_spec
print(load_spec("spec.yaml").spec_hash())
PY
)"
[ "$expected" = "$actual" ] || {{ echo "spec hash mismatch: $actual != $expected" >&2; exit 1; }}

# 2. Re-check compliance against the rules files shipped in rules/ (fails closed).
uv run cct check spec.yaml --rules-dir rules

# 3. Assemble the pipeline from catalog components (same stages as build/pipeline.json).
uv run cct build spec.yaml --rules-dir rules -o build-replication

# 4. Collect. Edit outputs.path in spec.yaml first if needed (this changes the spec hash).
#    Uncomment when your IRB status and credentials are in place:
# uv run cct run spec.yaml --config build-replication/pipeline.json --rules-dir rules
"""
    path = dest / "replicate.sh"
    path.write_text(script, encoding="utf-8")
    path.chmod(0o755)


DUA_NOTE = """# Data-use agreement note (draft)

{header}

This package is the **controlled-access** tier. It may be deposited only with an archive that
releases it under a data-use agreement (DUA), for example ICPSR's restricted-use data service.
A DUA for this package should at least require recipients to:

- use the data only for the research described in `spec.yaml` and for validating it;
- make no attempt to re-identify people or reverse the pseudonyms (no key is included);
- not redistribute the data or any record-level extract;
- delete records the platform requires to be removed, and delete everything by the dates in
  `export.json` (`retention_obligations`), unless the platform's terms say otherwise;
- follow the platform terms cited in `rules/platforms/*.yaml` (`sharing.citations`).

Platforms included: {included}.
Platforms left out: {excluded}.
"""


def _write_docs(
    dest: Path,
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    policy: InstitutionPolicy | None,
    report: Report,
    today: date,
    tier: Tier,
    decisions: list[PlatformDecision],
) -> None:
    docs_dir = dest / "docs"
    docs_dir.mkdir(exist_ok=True)
    for name, text in render_documents(spec, rules, policy, report, today).items():
        (docs_dir / f"{name}_DRAFT.md").write_text(text, encoding="utf-8")
    if tier == "controlled":
        inc = ", ".join(d.platform for d in decisions if d.included) or "none"
        exc = ", ".join(f"{d.platform} ({d.reason})" for d in decisions if not d.included) or "none"
        (docs_dir / "data_use_agreement_note_DRAFT.md").write_text(
            DUA_NOTE.format(header=DRAFT_HEADER, included=inc, excluded=exc), encoding="utf-8"
        )


def _write_codebook(
    dest: Path,
    spec: ProjectSpec,
    rules: Mapping[str, PlatformRules],
    decisions: list[PlatformDecision],
    written: list[dict[str, Any]],
    tier: Tier,
    null_rates: dict[tuple[str, str], dict[str, float]],
) -> None:
    from cct.catalog import COLLECTORS

    by_entry = {(w["platform"], w["record_type"]): w for w in written}
    pseudo = set(spec.privacy.pseudonymize)
    rows: list[dict[str, Any]] = []
    for d in decisions:
        r = rules.get(d.platform)
        coll = COLLECTORS.get(d.platform)
        if r is None or coll is None:
            continue
        src = next(s for s in spec.sources if s.platform == d.platform)
        for rtype, fields in src.fields_by_type(r.default_record_type).items():
            rt = r.record_types.get(rtype)
            schema = coll.schemas.get(rtype, {})
            entry = by_entry.get((d.platform, rtype))
            for f in fields:
                included, why = _field_inclusion(d, entry, f)
                rows.append(
                    {
                        "platform": d.platform,
                        "record_type": rtype,
                        "field": f,
                        "type": "string (pseudonym)" if f in pseudo else schema.get(f, "unknown"),
                        "source": f"{coll.api_name}, normalized by {coll.name}@{coll.version} "
                        f"({coll.source_api_version})",
                        "identifier": bool(rt and f in rt.identifier_fields),
                        "free_text": bool(rt and f in rt.free_text_fields),
                        "pseudonymized": f in pseudo,
                        "included_in_tier": included,
                        "reason": why,
                        "null_rate": null_rates.get((d.platform, rtype), {}).get(f),
                    }
                )
    doc = {"tier": tier, "spec_hash": spec.spec_hash(), "fields": rows}
    (dest / "codebook.json").write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    lines = [
        f"# Codebook ({tier} tier)",
        "",
        "Null rates are computed over all stored records, before tier filtering. Pseudonyms are "
        "keyed HMAC-SHA256 values; the key is not in this package. Daily-count files "
        "(`*_daily_counts.csv`) have the columns date, record_type and n_records.",
        "",
        "| platform | record type | field | type | identifier | free text | pseudonymized | "
        "in this tier | null rate | note |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        nr = "" if row["null_rate"] is None else f"{row['null_rate']:.0%}"
        lines.append(
            f"| {row['platform']} | {row['record_type']} | `{row['field']}` | {row['type']} | "
            f"{_yn(row['identifier'])} | {_yn(row['free_text'])} | {_yn(row['pseudonymized'])} | "
            f"{_yn(row['included_in_tier'])} | {nr} | {row['reason']} |"
        )
    lines += ["", "Source of every field: " + "; ".join(sorted({r["source"] for r in rows})), ""]
    (dest / "codebook.md").write_text("\n".join(lines), encoding="utf-8")


def _yn(v: bool) -> str:
    return "yes" if v else "no"


def _field_inclusion(d: PlatformDecision, entry: dict[str, Any] | None, f: str) -> tuple[bool, str]:
    if not d.included:
        return False, d.reason
    if d.mode == "aggregates_only":
        return False, "counted in daily aggregates only"
    if entry is None:
        return False, "no records stored"
    if entry.get("excluded"):
        return False, str(entry["excluded"])
    if f in entry.get("columns", []):
        return True, d.mode.replace("_", " ")
    return False, str(entry.get("dropped", {}).get(f, "not stored"))


def _null_rates(sink: Any, files: list[dict[str, Any]]) -> dict[tuple[str, str], dict[str, float]]:
    grouped: dict[tuple[str, str], list[pa.Table]] = {}
    for f in files:
        grouped.setdefault((f["platform"], f["record_type"]), []).append(sink.read_table(f["uri"]))
    out: dict[tuple[str, str], dict[str, float]] = {}
    for k, tables in grouped.items():
        t = pa.concat_tables(tables, promote_options="default")
        out[k] = {
            c: (t[c].null_count / t.num_rows if t.num_rows else 0.0)
            for c in t.column_names
            if c not in (KEY_KEY, PROVENANCE_KEY)
        }
    return out


def _citation(spec: ProjectSpec, today: date, tier: Tier) -> str:
    title = spec.project.title or "cct replication package"
    data = {
        "cff-version": "1.2.0",
        "message": "If you use this replication package, please cite it as below.",
        "type": "dataset",
        "title": f"Replication package ({tier} tier): {title}",
        "authors": [{"name": spec.project.pi or "Unknown"}],
        "date-released": today.isoformat(),
        "version": spec.spec_hash()[:12],
        "abstract": spec.project.research_question or "",
        "keywords": [*sorted({s.platform for s in spec.sources}), "replication", "cct"],
        "references": [
            {
                "type": "software",
                "title": "cct: Compliant Collection Toolkit",
                "version": CATALOG_VERSION,
                "authors": [{"name": "cct contributors"}],
            }
        ],
    }
    if spec.project.institution:
        data["authors"][0]["affiliation"] = spec.project.institution  # type: ignore[index]
    return yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


def _readme(
    spec: ProjectSpec,
    tier: Tier,
    decisions: list[PlatformDecision],
    written: list[dict[str, Any]],
    snapshot: str,
    today: date,
    notes: list[str],
) -> str:
    tier_text = {
        "public": "the **public** tier: only what each platform's terms let anyone redistribute",
        "controlled": "the **controlled-access** tier: full pseudonymized data for platforms "
        "whose terms allow a deposit under a data-use agreement",
        "team": "the **team** tier: everything the spec allowed to be stored, for internal "
        "handoff. Do not publish or deposit it",
    }[tier]
    lines = [
        f"# Replication package: {spec.project.title or '(untitled project)'}",
        "",
        f"This is {tier_text}. It was built by cct {CATALOG_VERSION} on {today.isoformat()} from "
        f"spec `{spec.spec_hash()}`.",
        "",
        f"- **Data snapshot date:** {snapshot or 'unknown'}. Records deleted on a platform after "
        "this date may still appear in record-level files here.",
        "- **Sharing decisions** come only from each platform's `sharing` rule, and only when a "
        "person's sign-off is pinned to that exact rules file; otherwise the platform is left out.",
        "- **No pseudonymization key, deletion-lookup vault, credentials or raw identifiers** "
        "are included. Pseudonyms cannot be reversed or recomputed without the key.",
        "- The documents in `docs/` are **drafts for IRB review**. Nothing here states or implies "
        "IRB or institutional approval.",
        "",
        "## What is included, per platform",
        "",
        "| platform | included | what | why | terms |",
        "|---|---|---|---|---|",
    ]
    for d in decisions:
        lines.append(
            f"| {d.platform} | {_yn(d.included)} | {d.mode.replace('_', ' ')} | {d.reason} | "
            f"{d.citation or '-'} |"
        )
    lines += ["", "Files:", ""]
    for w in written:
        if w.get("path"):
            lines.append(f"- `{w['path']}`: {w['rows']} rows ({w['mode'].replace('_', ' ')})")
        else:
            lines.append(f"- {w['platform']} {w['record_type']}: left out ({w.get('excluded')})")
    ids = [d.platform for d in decisions if d.mode == "ids_only"]
    if ids:
        lines += [
            "",
            "## Rehydrating IDs",
            "",
            f"For {', '.join(ids)}, only content IDs are published. Rehydrate them through the "
            "platform's API with your own credentials. Content deleted or made private since the "
            "snapshot will not come back, which honors the platform's deletion rules "
            "automatically. Expect the rehydrated set to be smaller than the original.",
        ]
    lines += [
        "",
        "## How to replicate",
        "",
        "1. Install cct at the catalog version in `environment/environment.json` (the exact "
        "dependency lock is `environment/uv.lock`).",
        "2. Check integrity: `cct export verify <this directory>`. It re-checks every checksum, "
        "the spec hash, that no key material or raw identifiers are present, and that each file "
        "still obeys the platform terms in the current rules files.",
        "3. Run `./replicate.sh`. It re-checks compliance against the rules shipped in `rules/` "
        "and rebuilds the pipeline from catalog components only (`build/pipeline.json` shows the "
        "pipeline as assembled for this package). Collection needs your own credentials and "
        "IRB status.",
        "",
        "## Contents",
        "",
        "| path | what |",
        "|---|---|",
        "| `spec.yaml`, `spec.sha256` | the project spec and its hash |",
        "| `rules/` | the platform rules files (with sign-offs) and institution policy used |",
        "| `manifest.json` | run manifests: provenance, versions, gaps, errors |",
        "| `environment/` | catalog version, Python version, `uv.lock` |",
        "| `replicate.sh`, `build/` | rebuild the pipeline from catalog components |",
        "| `docs/` | draft methods, data-management plan and IRB protocol text |",
        "| `codebook.md`, `codebook.json` | every field, its type, privacy status and tier |",
        "| `data/` | the data this tier permits |",
        "| `export.json` | machine-readable record of tier decisions and files |",
        f"| `{CHECKSUMS}` | SHA-256 of every file |",
    ]
    if tier != "public":
        days = spec.retention.delete_after_days
        lines += [
            "",
            "## Obligations that travel with this data",
            "",
            "Record-level data stays subject to the platform terms and the spec. Recipients must:",
            "",
            f"- delete every file by its `delete_after` date in `export.json` "
            f"(`retention_obligations`; the spec keeps data {days or 'without a fixed'} days);",
            "- remove content the platform requires to be removed (deleted or made private), "
            "as the rules files in `rules/` describe;",
            "- not pass the data on further than this tier allows.",
        ]
    if notes:
        lines += ["", "## Notes", ""] + [f"- {n}" for n in notes]
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------- integrity


def write_checksums(dest: Path) -> None:
    lines = []
    for p in sorted(dest.rglob("*")):
        if p.is_file() and p.name != CHECKSUMS:
            rel = p.relative_to(dest).as_posix()
            lines.append(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {rel}")
    (dest / CHECKSUMS).write_text("\n".join(lines) + "\n", encoding="utf-8")


def _known_keys(inputs: RunInputs) -> list[bytes]:
    """Key material that must never appear in the package (hex text and raw bytes)."""
    import os

    hexes: list[str] = []
    env = os.environ.get(KEY_ENV)
    if env:
        hexes.append(env.strip().lower())
    if inputs.config:
        path = Path(inputs.config.key_path).expanduser()
        if not path.is_absolute():
            path = inputs.base_dir / path
        if path.exists():
            hexes.append(path.read_text().strip().lower())
    out: list[bytes] = []
    for h in hexes:
        out.append(h.encode())
        with contextlib.suppress(ValueError):
            out.append(bytes.fromhex(h))
    return [k for k in out if len(k) >= 16]


def _guard_key_material(dest: Path, inputs: RunInputs) -> None:
    keys = _known_keys(inputs)
    for p in dest.rglob("*"):
        if not p.is_file():
            continue
        if p.suffix.lower() in FORBIDDEN_SUFFIXES or "vault" in p.name.lower():
            raise RuntimeError(f"refusing to package {p.name}: looks like key or state material")
        data = p.read_bytes()
        if any(k in data or k.upper() in data for k in keys):
            raise RuntimeError(f"pseudonymization key material found in {p}; package not written")
