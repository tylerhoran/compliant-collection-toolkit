"""Replication packages: tier filtering, fail-closed refusals, and verification.

All offline: packages are built from offline demo runs (real collectors and pipeline, replayed
API responses). Rules are a temporary copy of rules/ in which a test reviewer pins sign-offs;
the repository's own sign-offs are never edited.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from cct.cli import app
from cct.core.review import record_review
from cct.core.rules import load_all_platform_rules
from cct.core.spec import dump_spec
from cct.demo.runner import run_demo
from cct.demo.scenarios import load_scenarios
from cct.export import ExportRefused, build_package, decide, verify_package
from cct.export.package import CHECKSUMS, write_checksums
from cct.export.tiers import plan_columns
from tests.conftest import RULES_DIR, TODAY

PINNED = ["youtube", "x", "wikimedia_pageviews", "bluesky", "vk"]


@pytest.fixture
def rules_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A copy of rules/ with content-pinned sign-offs for the platforms these tests use."""
    d = tmp_path / "rules"
    shutil.copytree(RULES_DIR, d)
    for p in PINNED:
        record_review(
            d / "platforms" / f"{p}.yaml",
            "approved",
            "Test Reviewer",
            "Pinned sign-off for export tests only.",
            TODAY,
        )
    monkeypatch.setenv("CCT_RULES_DIR", str(d))
    return d


async def _demo_run(platform: str, workdir: Path) -> Path:
    res = await run_demo(load_scenarios()[platform], workdir, today=TODAY)
    assert res.error is None or res.manifest is not None, res.error
    assert res.config is not None
    dump_spec(res.spec, workdir / "spec.yaml")
    (workdir / "pipeline.json").write_text(res.config.model_dump_json(indent=2))
    return workdir


def _all_bytes(root: Path) -> bytes:
    return b"".join(p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file())


def _set_written_at(run: Path, iso: str) -> None:
    db = sqlite3.connect(run / "state" / "state.sqlite")
    db.execute("UPDATE files SET written_at=?", (iso,))
    db.commit()
    db.close()


# --------------------------------------------------------------------------- tier decisions


def test_decisions_follow_sharing_rules(rules_dir: Path) -> None:
    rules = load_all_platform_rules(rules_dir)
    assert decide("x", rules["x"], "public").mode == "ids_only"
    assert decide("youtube", rules["youtube"], "public").mode == "aggregates_only"
    assert decide("wikimedia_pageviews", rules["wikimedia_pageviews"], "public").mode == "fields"
    vk = decide("vk", rules["vk"], "public")
    assert vk.mode == "excluded" and vk.citation and "dev.vk.ru" in vk.citation
    assert decide("youtube", rules["youtube"], "controlled").mode == "excluded"
    assert decide("wikimedia_pageviews", rules["wikimedia_pageviews"], "controlled").included
    for p in PINNED:
        assert decide(p, rules[p], "team").mode == "full_pseudonymized"


def test_absent_sharing_rule_excludes_the_platform(rules_dir: Path) -> None:
    rules = load_all_platform_rules(rules_dir)
    assert rules["bluesky"].sharing is None
    for tier in ("public", "controlled"):
        d = decide("bluesky", rules["bluesky"], tier)  # type: ignore[arg-type]
        assert not d.included and "no `sharing` rule" in d.reason
    assert not decide("nope", None, "team").included


def test_sharing_needs_a_pinned_signoff(rules) -> None:
    # A legacy sign-off (no content hash) can't show it covered the sharing rule.
    x = rules["x"]
    legacy = x.model_copy(
        update={"reviews": [r.model_copy(update={"content_sha256": None}) for r in x.reviews]}
    )
    legacy.content_sha256 = x.content_sha256
    assert legacy.signoff_state == "legacy"
    d = decide("x", legacy, "public")
    assert not d.included and "cct rules approve x" in d.reason


def test_column_plans(rules_dir: Path, yt_spec) -> None:
    rules = load_all_platform_rules(rules_dir)
    x = rules["x"]
    cols = ["_key", "post_id", "author_id", "text", "like_count", "_provenance"]
    plan = plan_columns(decide("x", x, "public"), yt_spec, x, "post", cols)
    assert plan.keep == ["post_id"]
    assert plan.dropped["text"] == "IDs-only tier"
    # Raw identifiers never leave, even in the team tier.
    plan = plan_columns(decide("x", x, "team"), yt_spec, x, "post", cols)
    assert "author_id" not in plan.keep and "raw identifier" in plan.dropped["author_id"]
    assert "text" in plan.keep and "_provenance" in plan.keep


# --------------------------------------------------------------------------- end to end


async def test_youtube_public_and_team_packages(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("youtube", tmp_path / "run")
    comments = pq.read_table(next((run / "data" / "youtube" / "comment").rglob("*.parquet")))
    some_text = next(t for t in comments["text"].to_pylist() if t and len(t) > 12).encode()

    pub = build_package(run, tmp_path / "pub", "public", today=TODAY)
    assert [d.mode for d in pub.decisions] == ["aggregates_only"]
    data_files = sorted(p.name for p in (tmp_path / "pub" / "data").rglob("*") if p.is_file())
    assert data_files == ["comment_daily_counts.csv", "video_daily_counts.csv"]
    blob = _all_bytes(tmp_path / "pub")
    assert some_text not in blob  # no free text
    for name in ("README.md", "CITATION.cff", "spec.yaml", "spec.sha256", "manifest.json",
                 "codebook.md", "codebook.json", "replicate.sh", CHECKSUMS,
                 "environment/environment.json", "environment/uv.lock",
                 "rules/platforms/youtube.yaml", "rules/institutions/example.yaml",
                 "docs/methods_DRAFT.md", "docs/dmp_DRAFT.md", "docs/irb_protocol_DRAFT.md",
                 "build/pipeline.json"):  # fmt: skip
        assert (tmp_path / "pub" / name).exists(), name
    for doc in (tmp_path / "pub" / "docs").iterdir():
        assert doc.read_text().lstrip().startswith("> **DRAFT FOR IRB REVIEW.**")
    meta = json.loads((tmp_path / "pub" / "export.json").read_text())
    assert meta["data_snapshot_date"] and meta["rules"]["youtube"]["signoff"] == "pinned"
    counts = (tmp_path / "pub" / "data" / "youtube" / "comment_daily_counts.csv").read_text()
    assert sum(int(line.rsplit(",", 1)[1]) for line in counts.splitlines()[1:]) == 14
    codebook = json.loads((tmp_path / "pub" / "codebook.json").read_text())
    author = next(f for f in codebook["fields"] if f["field"] == "author_channel_id")
    assert author["pseudonymized"] and author["identifier"] and not author["included_in_tier"]
    assert author["null_rate"] is not None
    assert verify_package(tmp_path / "pub").ok

    team = build_package(run, tmp_path / "team", "team", today=TODAY, make_zip=True)
    assert team.zip_path is not None and team.zip_path.exists()
    t = pq.read_table(tmp_path / "team" / "data" / "youtube" / "comment.parquet")
    assert t.num_rows == 14
    assert all(v.startswith("p_") for v in t["author_channel_id"].to_pylist() if v)
    key = (run / "keys" / "demo-pseudonym.key").read_text().strip().encode()
    assert key not in _all_bytes(tmp_path / "team")
    assert "Obligations that travel" in (tmp_path / "team" / "README.md").read_text()
    assert verify_package(tmp_path / "team").ok
    assert verify_package(team.zip_path).ok


async def test_x_public_is_post_ids_only(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("x", tmp_path / "run")
    build_package(run, tmp_path / "pub", "public", today=TODAY)
    csvs = list((tmp_path / "pub" / "data").rglob("*.csv"))
    assert csvs
    for c in csvs:
        assert c.read_text().splitlines()[0] == '"post_id"'
    readme = (tmp_path / "pub" / "README.md").read_text()
    assert "Rehydrating IDs" in readme
    assert verify_package(tmp_path / "pub").ok


async def test_controlled_tier_and_exclusions(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("wikimedia_pageviews", tmp_path / "wm")
    res = build_package(run, tmp_path / "ctl", "controlled", today=TODAY)
    assert res.decisions[0].included
    assert (tmp_path / "ctl" / "docs" / "data_use_agreement_note_DRAFT.md").exists()
    assert verify_package(tmp_path / "ctl").ok

    yt = await _demo_run("youtube", tmp_path / "yt")
    res = build_package(yt, tmp_path / "ytctl", "controlled", today=TODAY)
    assert not res.decisions[0].included
    assert not (tmp_path / "ytctl" / "data").exists()
    assert "controlled-access" in (tmp_path / "ytctl" / "README.md").read_text()

    bs = await _demo_run("bluesky", tmp_path / "bs")
    res = build_package(bs, tmp_path / "bspub", "public", today=TODAY)
    assert not res.decisions[0].included
    assert "no `sharing` rule" in (tmp_path / "bspub" / "README.md").read_text()


# --------------------------------------------------------------------------- refusals


async def test_refuses_when_retention_is_overdue(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("wikimedia_pageviews", tmp_path / "run")
    db = sqlite3.connect(run / "state" / "state.sqlite")
    db.execute("UPDATE files SET delete_after=?", ((TODAY - timedelta(days=1)).isoformat(),))
    db.commit()
    db.close()
    with pytest.raises(ExportRefused) as exc:
        build_package(run, tmp_path / "pkg", "team", today=TODAY)
    assert any("past their retention deadline" in r for r in exc.value.reasons)
    assert not (tmp_path / "pkg").exists()
    # --sweep deletes the expired files first; then nothing is left to export.
    with pytest.raises(ExportRefused) as exc:
        build_package(run, tmp_path / "pkg", "team", today=TODAY, sweep=True)
    assert any("no stored data" in r for r in exc.value.reasons)
    assert not list((run / "data").rglob("*.parquet"))


async def test_refuses_when_platform_deletions_are_overdue(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("youtube", tmp_path / "run")
    _set_written_at(run, f"{TODAY.isoformat()}T00:00:00+00:00")
    later = TODAY + timedelta(days=10)  # YouTube: deletions within 7 days; retention is 30
    with pytest.raises(ExportRefused) as exc:
        build_package(run, tmp_path / "pkg", "team", today=later)
    assert any("--check-deletions" in r for r in exc.value.reasons)
    from cct.core.state import StateStore

    st = StateStore(run / "state" / "state.sqlite")
    st.record_deletion_check("youtube", 0, unverifiable=3, checked_at=f"{later}T00:00:00+00:00")
    st.close()
    with pytest.raises(ExportRefused):  # a check that could not verify every record
        build_package(run, tmp_path / "pkg", "team", today=later)
    st = StateStore(run / "state" / "state.sqlite")
    st.record_deletion_check("youtube", 0, unverifiable=0, checked_at=f"{later}T00:00:00+00:00")
    st.close()
    assert build_package(run, tmp_path / "pkg", "team", today=later).n_files > 0


async def test_refuses_when_compliance_fails_now(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("youtube", tmp_path / "run")
    path = rules_dir / "platforms" / "youtube.yaml"
    path.write_text(path.read_text().replace("max_days: 30", "max_days: 31"))  # unreviewed edit
    with pytest.raises(ExportRefused) as exc:
        build_package(run, tmp_path / "pkg", "team", today=TODAY)
    assert any("platform_review_stale" in r for r in exc.value.reasons)
    assert not (tmp_path / "pkg").exists()


# --------------------------------------------------------------------------- verify


@pytest.fixture
async def team_pkg(tmp_path: Path, rules_dir: Path) -> Path:
    run = await _demo_run("youtube", tmp_path / "run")
    build_package(run, tmp_path / "team", "team", today=TODAY)
    return tmp_path / "team"


def test_verify_detects_tampering(team_pkg: Path) -> None:
    readme = team_pkg / "README.md"
    readme.write_text(readme.read_text() + "\nedited\n")
    res = verify_package(team_pkg)
    assert not res.ok and any("checksum mismatch" in p for p in res.problems)


def test_verify_detects_spec_edits_even_with_fresh_checksums(team_pkg: Path) -> None:
    spec = team_pkg / "spec.yaml"
    spec.write_text(spec.read_text().replace("delete_after_days: 30", "delete_after_days: 29"))
    write_checksums(team_pkg)
    res = verify_package(team_pkg)
    assert any("spec.yaml hashes to" in p for p in res.problems)


def test_verify_detects_key_leakage(team_pkg: Path, tmp_path: Path) -> None:
    (team_pkg / "pseudonym.key").write_text("ab" * 32)
    key = (tmp_path / "run" / "keys" / "demo-pseudonym.key").read_text().strip()
    (team_pkg / "notes.txt").write_text(f"oops {key}\n")
    write_checksums(team_pkg)
    res = verify_package(team_pkg, key_path=tmp_path / "run" / "keys" / "demo-pseudonym.key")
    assert any("pseudonym.key" in p and "must not be in a package" in p for p in res.problems)
    assert any("notes.txt: contains the pseudonymization key" in p for p in res.problems)


def test_verify_detects_raw_identifiers(team_pkg: Path) -> None:
    path = team_pkg / "data" / "youtube" / "comment.parquet"
    t = pq.read_table(path)
    raw = ["UCrawChannelId00001"] * t.num_rows
    i = t.column_names.index("author_channel_id")
    pq.write_table(t.set_column(i, "author_channel_id", __import__("pyarrow").array(raw)), path)
    write_checksums(team_pkg)
    res = verify_package(team_pkg)
    assert any("not pseudonyms (raw identifiers)" in p for p in res.problems)


def test_verify_rechecks_tiers_against_current_rules(
    team_pkg: Path, tmp_path: Path, rules_dir: Path
) -> None:
    run = tmp_path / "run"
    build_package(run, tmp_path / "pub", "public", today=TODAY)
    assert verify_package(tmp_path / "pub").ok
    # The platform tightens its terms after publication: verification now fails.
    path = rules_dir / "platforms" / "youtube.yaml"
    path.write_text(path.read_text().replace("public: aggregates_only", "public: none"))
    record_review(path, "approved", "Test Reviewer", "Terms tightened: nothing public.", TODAY)
    res = verify_package(tmp_path / "pub")
    assert any("not allowed in the public tier now" in p for p in res.problems)


def test_verify_detects_extra_columns(team_pkg: Path, tmp_path: Path) -> None:
    run = tmp_path / "run"
    build_package(run, tmp_path / "pub", "public", today=TODAY)
    meta_path = tmp_path / "pub" / "export.json"
    meta = json.loads(meta_path.read_text())
    meta["files"][0]["mode"] = "aggregates_only"
    csv = tmp_path / "pub" / meta["files"][0]["path"]
    csv.write_text('"date","record_type","n_records","text"\n"2026-01-01","comment",1,"hi"\n')
    meta_path.write_text(json.dumps(meta))
    write_checksums(tmp_path / "pub")
    res = verify_package(tmp_path / "pub")
    assert any("aggregate file has columns" in p for p in res.problems)


# --------------------------------------------------------------------------- CLI


async def test_cli_export_and_verify(tmp_path: Path, rules_dir: Path) -> None:
    run = await _demo_run("x", tmp_path / "run")
    runner = CliRunner()
    out = tmp_path / "pkg"
    res = runner.invoke(app, ["export", str(run), "--tier", "public", "--out", str(out)])
    assert res.exit_code == 0, res.output
    assert "x: included (ids only)" in res.output and "files" in res.output
    # The summary never prints record text.
    texts = [t for p in (run / "data").rglob("*.parquet") for t in pq.read_table(p)["text"]
             .to_pylist() if t]  # fmt: skip
    assert texts and not any(t in res.output for t in texts)
    res = runner.invoke(app, ["export", "verify", str(out)])
    assert res.exit_code == 0 and "VERIFIED" in res.output
    res = runner.invoke(app, ["export", str(run), "--tier", "public", "--out", str(out)])
    assert res.exit_code == 1 and "not empty" in res.output
    res = runner.invoke(app, ["export", str(run), "--tier", "secret", "--out", str(out)])
    assert res.exit_code == 2


def test_checksum_file_lists_every_file(team_pkg: Path) -> None:
    listed = (team_pkg / CHECKSUMS).read_text().splitlines()
    files = [p for p in team_pkg.rglob("*") if p.is_file() and p.name != CHECKSUMS]
    assert len(listed) == len(files)
    for line in listed:
        digest, _, rel = line.partition("  ")
        assert hashlib.sha256((team_pkg / rel).read_bytes()).hexdigest() == digest
