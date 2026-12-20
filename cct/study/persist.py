"""Reload a finished study from its directory (`~/.cct/studies/<run>/`).

A study run writes `study.json` (counts, verdict, sign-offs), `spec.yaml`, `manifest.json`,
the draft docs and pseudonymized Parquet. This module rebuilds a `StudyResult` from those
files so results pages survive a web-server restart. Nothing is invented: the spec, the
sign-offs, the targets, the quota use and the manifest come from disk as written, and the
analysis is recomputed from the run's own Parquet output with the same `analyze` call as the
run. If a required file is missing or unreadable, loading fails (returns None) instead of
showing partial results.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

from cct.core.compliance import Finding, Report, check
from cct.core.provenance import RunManifest
from cct.core.rules import find_policy, load_all_platform_rules
from cct.core.spec import load_spec
from cct.docs_gen.render import TEMPLATES
from cct.study.analysis import analyze
from cct.study.presets import PRESETS
from cct.study.runner import (
    Signoff,
    StudyPlan,
    StudyResult,
    TargetStat,
    read_outputs,
)

log = logging.getLogger("cct.study")

# Study directory names are written by the runner as <UTC stamp>-<preset key>[-n].
STUDY_ID = re.compile(r"^[0-9]{8}T[0-9]{6}Z-[a-z0-9_]+(?:-[0-9]+)?$")


def valid_study_id(study_id: str) -> bool:
    return bool(STUDY_ID.match(study_id))


def _relocate(manifest: RunManifest, workdir: Path) -> RunManifest:
    """Point output paths at this directory if the study folder was moved or copied."""
    outs = []
    for out in manifest.outputs:
        p = Path(out)
        if not p.exists() and "/data/" in out:
            alt = workdir / "data" / out.split("/data/", 1)[1]
            if alt.exists():
                p = alt
        outs.append(str(p))
    return manifest.model_copy(update={"outputs": outs})


def _docs(workdir: Path) -> dict[str, str]:
    d = workdir / "docs"
    if not d.is_dir():
        return {}
    found = {p.stem: p.read_text(encoding="utf-8") for p in d.glob("*.md")}
    ordered = {k: found.pop(k) for k in TEMPLATES if k in found}
    return {**ordered, **dict(sorted(found.items()))}


def _report(
    summary: dict[str, Any],
    spec: Any,
    rules: dict[str, Any],
    policy: Any,
    run_day: date,
    manifest: RunManifest | None,
) -> Report:
    """The verdict the run was made under.

    Newer study.json files store the full report. For older ones, the check is re-run only if
    the rules files on disk are byte-identical to the ones the run used (per the manifest);
    otherwise the recorded finding codes are shown, never a verdict from different rules."""
    if summary.get("report"):
        return Report.model_validate(summary["report"])
    used = {r.name: r.file_sha256 for r in (manifest.rules if manifest else [])}
    same = bool(used) and all(
        name in rules and rules[name].file_sha256 == sha for name, sha in used.items()
    )
    if same:
        return check(spec, rules, policy, run_day)
    comp = summary.get("compliance") or {}
    note = "Recorded at run time (this study predates saved finding messages)."
    return Report(
        spec_hash=str(summary.get("spec_hash") or spec.spec_hash()),
        checked_on=run_day,
        errors=[Finding(code=c, message=note) for c in comp.get("errors", [])],
        warnings=[Finding(code=c, message=note) for c in comp.get("warnings", [])],
    )


def load_study(workdir: Path, rules_dir: Path | None = None) -> StudyResult | None:
    """Rebuild a StudyResult from a study directory, or None if it can't be read."""
    try:
        return _load(workdir, rules_dir)
    except Exception:
        log.warning("could not load study %s", workdir.name, exc_info=True)
        return None


def _load(workdir: Path, rules_dir: Path | None) -> StudyResult | None:
    summary_path = workdir / "study.json"
    spec_path = workdir / "spec.yaml"
    if not (summary_path.is_file() and spec_path.is_file()):
        return None
    summary: dict[str, Any] = json.loads(summary_path.read_text(encoding="utf-8"))
    preset = PRESETS.get(str(summary.get("preset")))
    if preset is None:
        return None
    spec = load_spec(spec_path)
    if summary.get("spec_hash") and summary["spec_hash"] != spec.spec_hash():
        log.warning("study %s: spec.yaml does not match study.json's spec hash", workdir.name)
        return None
    started_at = str(summary.get("started_at", ""))
    run_day = datetime.fromisoformat(started_at).date() if started_at else date.today()
    rules = load_all_platform_rules(rules_dir)
    policy = find_policy(spec.project.institution, rules_dir)
    manifest_path = workdir / "manifest.json"
    manifest = (
        _relocate(RunManifest.from_json(manifest_path.read_text(encoding="utf-8")), workdir)
        if manifest_path.is_file()
        else None
    )
    report = _report(summary, spec, rules, policy, run_day, manifest)
    plan = StudyPlan(
        preset=preset,
        spec=spec,
        report=report,
        policy=policy,
        rules=rules,
        docs=_docs(workdir),
        signoffs=[Signoff(**s) for s in summary.get("signoffs", [])],
        today=run_day,
    )
    result = StudyResult(
        plan=plan,
        workdir=str(workdir),
        started_at=started_at,
        seconds=float(summary.get("seconds", 0.0)),
        status=str(summary.get("status", "blocked")),
        targets=[TargetStat(**t) for t in summary.get("targets", [])],
        quota={p: dict(b) for p, b in (summary.get("quota") or {}).items()},
        error=summary.get("error"),
    )
    result.paths["spec"] = str(spec_path)
    result.paths["summary"] = str(summary_path)
    if (workdir / "docs").is_dir():
        result.paths["docs"] = str(workdir / "docs")
    if manifest is not None:
        result.manifest = manifest
        result.paths["manifest"] = str(manifest_path)
        if result.error is None and manifest.errors:
            result.error = "; ".join(str(e) for e in manifest.errors)
        starts = [s.window.start for s in spec.sources]
        ends = [s.window.end for s in spec.sources]
        window = (min(starts), max(ends)) if starts else preset.window(run_day)
        result.analysis = analyze(read_outputs(manifest), preset.topic_keywords, window)
    return result


def list_studies(studies_dir: Path) -> list[dict[str, Any]]:
    """Light listing of study directories (newest first) from their study.json only."""
    if not studies_dir.is_dir():
        return []
    out = []
    for d in sorted(studies_dir.iterdir(), reverse=True):
        if not (d.is_dir() and valid_study_id(d.name) and (d / "study.json").is_file()):
            continue
        try:
            s = json.loads((d / "study.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        preset = PRESETS.get(str(s.get("preset")))
        records = ((s.get("analysis") or {}).get("records")) or {}
        out.append(
            {
                "id": d.name,
                "title": preset.title if preset else s.get("preset"),
                "started_at": s.get("started_at", ""),
                "status": str(s.get("status", "")),
                "records": sum(int(v) for v in records.values()),
                "collected": (d / "manifest.json").is_file(),
            }
        )
    return out


def latest_collected(studies_dir: Path, preset: str | None = None) -> Path | None:
    """The newest study directory that collected data (has a manifest), optionally by preset."""
    for s in list_studies(studies_dir):
        if not s["collected"] or s["status"] not in ("completed", "completed_with_gaps"):
            continue
        if preset and not s["id"].split("-", 1)[1].startswith(preset):
            continue
        return studies_dir / str(s["id"])
    return None
