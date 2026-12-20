"""Verify a replication package (`cct export verify`).

Re-checks, without trusting anything the package says about itself:
- every file's SHA-256 against CHECKSUMS.sha256, and that no file is unlisted;
- that spec.yaml hashes to the spec hash recorded in spec.sha256 and export.json;
- that no key material, deletion-lookup vault or local state is present;
- that identifier columns hold only pseudonyms (no raw identifiers);
- that every data file still obeys its tier under the *current* rules files.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from cct.core.pipeline import KEY_KEY
from cct.core.rules import PlatformRules, load_all_platform_rules
from cct.core.spec import ProjectSpec, load_spec
from cct.export.package import (
    CHECKSUMS,
    EXPORT_META,
    FORBIDDEN_SUFFIXES,
    FORBIDDEN_TEXT,
)
from cct.export.tiers import AGGREGATE_COLUMNS, TIERS, decide, plan_columns
from cct.stages.pseudonymize import KEY_ENV

_PSEUDONYM = re.compile(r"^p_[0-9a-f]{32}$")
_PSEUDO_KEY = re.compile(r"^[a-z0-9_]+:[a-z0-9_]+:p_[0-9a-f]{32}$")


@dataclass
class VerifyResult:
    path: Path
    problems: list[str] = field(default_factory=list)
    checked_files: int = 0
    tier: str = ""

    @property
    def ok(self) -> bool:
        return not self.problems


def verify_package(
    path: Path, rules_dir: Path | None = None, key_path: Path | None = None
) -> VerifyResult:
    """Verify a package directory or .zip. `key_path` (optional) is a pseudonymization key file
    to search for; $CCT_PSEUDONYM_KEY is also searched for when set."""
    if path.is_file() and path.suffix == ".zip":
        with tempfile.TemporaryDirectory(prefix="cct-verify-") as tmp:
            with zipfile.ZipFile(path) as zf:
                for name in zf.namelist():
                    target = (Path(tmp) / name).resolve()
                    if Path(tmp).resolve() not in target.parents:
                        return VerifyResult(path, [f"zip entry escapes the package: {name}"])
                zf.extractall(tmp)
            res = _verify_dir(Path(tmp), rules_dir, key_path)
            res.path = path
            return res
    return _verify_dir(path, rules_dir, key_path)


def _verify_dir(root: Path, rules_dir: Path | None, key_path: Path | None) -> VerifyResult:
    res = VerifyResult(root)
    _check_checksums(root, res)
    meta = _load_meta(root, res)
    spec = _check_spec(root, meta, res)
    _check_key_material(root, res, key_path)
    if meta is None or spec is None:
        return res
    rules = load_all_platform_rules(rules_dir)
    _check_data(root, meta, spec, rules, res)
    return res


def _check_checksums(root: Path, res: VerifyResult) -> None:
    sums = root / CHECKSUMS
    if not sums.exists():
        res.problems.append(f"{CHECKSUMS} is missing")
        return
    listed: dict[str, str] = {}
    for line in sums.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        digest, _, rel = line.partition("  ")
        listed[rel] = digest
    actual = {
        p.relative_to(root).as_posix(): p
        for p in root.rglob("*")
        if p.is_file() and p.name != CHECKSUMS
    }
    for rel, digest in sorted(listed.items()):
        p = actual.get(rel)
        if p is None:
            res.problems.append(f"{rel}: listed in {CHECKSUMS} but missing")
        elif hashlib.sha256(p.read_bytes()).hexdigest() != digest:
            res.problems.append(f"{rel}: checksum mismatch (file was modified)")
    for rel in sorted(set(actual) - set(listed)):
        res.problems.append(f"{rel}: not listed in {CHECKSUMS} (file was added)")
    res.checked_files = len(actual)


def _load_meta(root: Path, res: VerifyResult) -> dict[str, Any] | None:
    try:
        meta: dict[str, Any] = json.loads((root / EXPORT_META).read_text(encoding="utf-8"))
    except Exception as exc:
        res.problems.append(f"{EXPORT_META} is missing or unreadable: {exc}")
        return None
    if meta.get("tier") not in TIERS:
        res.problems.append(f"{EXPORT_META}: unknown tier {meta.get('tier')!r}")
        return None
    res.tier = meta["tier"]
    return meta


def _check_spec(root: Path, meta: dict[str, Any] | None, res: VerifyResult) -> ProjectSpec | None:
    try:
        spec = load_spec(root / "spec.yaml")
    except Exception as exc:
        res.problems.append(f"spec.yaml is missing or invalid: {exc}")
        return None
    h = spec.spec_hash()
    recorded = (root / "spec.sha256").read_text().strip() if (root / "spec.sha256").exists() else ""
    if recorded != h:
        res.problems.append(f"spec.yaml hashes to {h[:12]}, spec.sha256 says {recorded[:12]}")
    if meta is not None and meta.get("spec_hash") != h:
        res.problems.append(f"spec.yaml hashes to {h[:12]}, {EXPORT_META} says otherwise")
    return spec


def _key_needles(key_path: Path | None) -> list[bytes]:
    hexes = []
    if os.environ.get(KEY_ENV):
        hexes.append(os.environ[KEY_ENV].strip().lower())
    if key_path is not None and key_path.exists():
        hexes.append(key_path.read_text().strip().lower())
    out: list[bytes] = []
    for h in hexes:
        out += [h.encode(), h.upper().encode()]
        with contextlib.suppress(ValueError):
            out.append(bytes.fromhex(h))
    return [n for n in out if len(n) >= 16]


def _check_key_material(root: Path, res: VerifyResult, key_path: Path | None) -> None:
    needles = _key_needles(key_path)
    for p in sorted(root.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(root).as_posix()
        if p.suffix.lower() in FORBIDDEN_SUFFIXES or "vault" in p.name.lower():
            res.problems.append(f"{rel}: key, vault or state file must not be in a package")
            continue
        data = p.read_bytes()
        if any(t.encode() in data for t in FORBIDDEN_TEXT):
            res.problems.append(f"{rel}: contains key or credential material")
        elif any(n in data for n in needles):
            res.problems.append(f"{rel}: contains the pseudonymization key")


def _read(path: Path) -> pa.Table:
    if path.suffix == ".parquet":
        return pq.read_table(path)
    return pacsv.read_csv(path, convert_options=pacsv.ConvertOptions(strings_can_be_null=True))


def _check_data(
    root: Path,
    meta: dict[str, Any],
    spec: ProjectSpec,
    rules: dict[str, PlatformRules],
    res: VerifyResult,
) -> None:
    tier = meta["tier"]
    listed = {e["path"] for e in meta.get("files", []) if e.get("path")}
    data_dir = root / "data"
    on_disk = (
        {p.relative_to(root).as_posix() for p in data_dir.rglob("*") if p.is_file()}
        if data_dir.exists()
        else set()
    )
    for rel in sorted(on_disk - listed):
        res.problems.append(f"{rel}: data file not described in {EXPORT_META}")
    for entry in meta.get("files", []):
        rel = entry.get("path")
        if not rel or rel not in on_disk:
            continue
        platform, rtype = entry["platform"], entry["record_type"]
        prules = rules.get(platform)
        decision = decide(platform, prules, tier)
        if not decision.included or prules is None:
            res.problems.append(
                f"{rel}: {platform} is not allowed in the {tier} tier now: {decision.reason}"
            )
            continue
        try:
            table = _read(root / rel)
        except Exception as exc:
            res.problems.append(f"{rel}: unreadable: {exc}")
            continue
        cols = table.column_names
        if decision.mode != entry.get("mode"):
            res.problems.append(
                f"{rel}: packaged as {entry.get('mode')} but current rules allow "
                f"{decision.mode} for {platform}"
            )
            continue
        if decision.mode == "aggregates_only":
            if cols != AGGREGATE_COLUMNS:
                res.problems.append(f"{rel}: aggregate file has columns {cols}")
            continue
        plan = plan_columns(decision, spec, prules, rtype, cols)
        if plan.excluded_reason:
            res.problems.append(f"{rel}: {plan.excluded_reason}")
            continue
        extra = [c for c in cols if c not in plan.keep]
        if extra:
            res.problems.append(f"{rel}: columns not allowed in the {tier} tier: {extra}")
        _check_identifiers(rel, table, prules, rtype, res)


def _values(col: pa.ChunkedArray) -> list[Any]:
    vals: list[Any] = col.to_pylist()
    if pa.types.is_list(col.type):
        return [v for lst in vals if lst for v in lst]
    return vals


def _check_identifiers(
    rel: str, table: pa.Table, rules: PlatformRules, rtype: str, res: VerifyResult
) -> None:
    rt = rules.record_types.get(rtype)
    if rt is None:
        return
    for c in table.column_names:
        if c in rt.identifier_fields:
            bad = [v for v in _values(table[c]) if v is not None and not _PSEUDONYM.match(str(v))]
            if bad:
                res.problems.append(
                    f"{rel}: identifier column {c!r} has {len(bad)} values that are not "
                    "pseudonyms (raw identifiers)"
                )
    if KEY_KEY in table.column_names and rt.identifier_key_fields:
        bad = [v for v in table[KEY_KEY].to_pylist() if v and not _PSEUDO_KEY.match(v)]
        if bad:
            res.problems.append(
                f"{rel}: {len(bad)} record keys embed raw identifiers (not pseudonymized)"
            )
