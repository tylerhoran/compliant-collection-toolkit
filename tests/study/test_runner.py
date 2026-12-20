from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from cct.core.spec import load_spec
from cct.study.presets import get_preset
from cct.study.runner import plan_study, run_study, split_targets
from tests.conftest import TODAY


def test_split_targets_keeps_shared_kinds_on_each_target() -> None:
    assert split_targets("telegram", {"channels": ["@a", "@b"]}) == [
        ("@a", {"channels": ["@a"]}),
        ("@b", {"channels": ["@b"]}),
    ]
    mc = split_targets("mediacloud", {"queries": ["q1", "q2"], "collections": ["c"]})
    assert mc == [
        ("q1", {"queries": ["q1"], "collections": ["c"]}),
        ("q2", {"queries": ["q2"], "collections": ["c"]}),
    ]
    # Unknown platform: one group, the whole target set.
    assert split_targets("other", {"x": ["1", "2"]}) == [("1, 2", {"x": ["1", "2"]})]


def test_plan_shows_verdict_and_signoffs_without_collecting(signed_rules_dir: Path) -> None:
    plan = plan_study(get_preset("ukraine_news"), rules_dir=signed_rules_dir, today=TODAY)
    assert plan.ok
    assert {s.platform for s in plan.signoffs} == {"telegram", "youtube", "bluesky"}
    assert all(s.reviewer for s in plan.signoffs)
    assert set(plan.docs) == {"irb_protocol", "dmp", "methods"}
    assert all("DRAFT FOR IRB REVIEW" in d for d in plan.docs.values())


async def test_run_study_offline_end_to_end(
    signed_rules_dir: Path, tmp_path: Path, fake_factory: Any
) -> None:
    preset = get_preset("ukraine_news")
    res = await run_study(
        preset,
        rules_dir=signed_rules_dir,
        today=TODAY,
        studies_dir=tmp_path / "studies",
        collector_factory=fake_factory,
        cap=12,  # 4 per target, below the fake's 6, so every target hits the cap
    )
    assert res.error is None, res.error
    assert res.status == "completed"
    work = Path(res.workdir)
    assert work.parent == tmp_path / "studies"
    # Each target ran on its own, narrowed to one target from the spec.
    assert fake_factory.made["telegram"].seen_targets == [
        {"channels": [c]} for c in preset.sources[0].targets["channels"]
    ]
    assert len(res.targets) == 9 and all(t.cap == 4 and t.cap_hit for t in res.targets)
    assert res.record_counts() == {"telegram": 12, "youtube": 12, "bluesky": 12}

    # Normal build/run artifacts.
    assert load_spec(res.paths["spec"]).spec_hash() == res.plan.spec.spec_hash()
    assert Path(res.paths["pipeline"]).exists()
    manifest = json.loads(Path(res.paths["manifest"]).read_text())
    assert manifest["spec_hash"] == res.plan.spec.spec_hash()
    assert {r["name"] for r in manifest["rules"]} == {"telegram", "youtube", "bluesky"}
    assert (work / "docs" / "methods.md").exists()

    # Identifiers were pseudonymized before they reached disk, except the preset's named
    # institutional accounts, which stay readable (and are recorded in the manifest).
    named = {a for accts in manifest["named_accounts"].values() for a in accts}
    assert "apnews.com" in named and manifest["named_accounts_justification"]
    for out in manifest["outputs"]:
        rows = pq.read_table(out).to_pylist()
        for row in rows:
            for f in ("author_handle", "author_did", "uri", "fwd_from_id"):
                v = row.get(f)
                assert v is None or str(v).startswith("p_") or v in named, (f, v)
            assert row["_provenance"]["spec_hash"] == res.plan.spec.spec_hash()
    raw = b"".join(Path(o).read_bytes() for o in manifest["outputs"])
    assert b"did:plc:" not in raw and b"fwd-account-7" not in raw

    # The analysis saw the shared domain and hashtag on several platforms.
    a = res.analysis
    assert a is not None
    assert "example-news.org" in [s.term for s in a.domains]
    assert "ukraine" in [s.term for s in a.hashtags]

    # study.json holds counts and provenance, never record text.
    summary = (work / "study.json").read_text()
    assert "live blog" not in summary and "explained" not in summary
    assert json.loads(summary)["compliance"]["ok"] is True


async def test_run_study_uses_the_per_day_budget_without_an_explicit_cap(
    signed_rules_dir: Path, tmp_path: Path, fake_factory: Any
) -> None:
    preset = get_preset("ukraine_news")
    res = await run_study(
        preset,
        rules_dir=signed_rules_dir,
        today=TODAY,
        studies_dir=tmp_path / "studies",
        collector_factory=fake_factory,
    )
    assert res.error is None, res.error
    for t in res.targets:
        assert t.cap == preset.per_target_cap(t.platform) and not t.cap_hit


async def test_blocked_study_collects_nothing(
    signed_rules_dir: Path, tmp_path: Path, fake_factory: Any
) -> None:
    youtube = signed_rules_dir / "platforms" / "youtube.yaml"
    text = youtube.read_text(encoding="utf-8")
    youtube.write_text(text.replace("status: active", "status: needs_review", 1), encoding="utf-8")
    res = await run_study(
        get_preset("ukraine_news"),
        rules_dir=signed_rules_dir,
        today=TODAY,
        studies_dir=tmp_path,
        collector_factory=fake_factory,
    )
    assert res.status == "blocked" and not res.collected
    assert "platform_needs_review" in (res.error or "")
    assert fake_factory.made == {}  # no collector was even created
    assert not (Path(res.workdir) / "data").exists()
    assert Path(res.paths["spec"]).exists()


async def test_collector_failure_is_reported_not_raised(
    signed_rules_dir: Path, tmp_path: Path
) -> None:
    async def broken(sc: Any, prules: Any, spec: Any, state: Any) -> Any:
        raise RuntimeError("no session")

    res = await run_study(
        get_preset("ukraine_news"),
        rules_dir=signed_rules_dir,
        today=TODAY,
        studies_dir=tmp_path,
        collector_factory=broken,
    )
    assert res.status == "failed" and "cannot start collector" in (res.error or "")


@pytest.mark.parametrize("key", ["ukraine_news", "ukraine_attention"])
def test_cli_lists_and_checks(key: str, signed_rules_dir: Path) -> None:
    from typer.testing import CliRunner

    from cct.cli import app

    out = CliRunner().invoke(app, ["study", "--list"])
    assert out.exit_code == 0 and key in out.output
    out = CliRunner().invoke(
        app, ["study", key, "--check-only", "--rules-dir", str(signed_rules_dir)]
    )
    assert out.exit_code == 0 and "PASS" in out.output


def test_cli_run_prints_counts_not_text(
    signed_rules_dir: Path, tmp_path: Path, fake_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from typer.testing import CliRunner

    from cct.cli import app
    from cct.study import runner

    real = runner.run_study

    async def offline(*args: Any, **kw: Any) -> Any:
        return await real(*args, **kw, collector_factory=fake_factory)

    monkeypatch.setattr(runner, "run_study", offline)
    out = CliRunner().invoke(
        app,
        ["study", "--rules-dir", str(signed_rules_dir), "--out-dir", str(tmp_path), "--cap", "9"],
    )
    assert out.exit_code == 0, out.output
    assert "compliance: PASS" in out.output and "pending IRB" in out.output
    assert "example-news.org" in out.output and str(tmp_path) in out.output
    for text in ("live blog", "explained", "Update on"):
        assert text not in out.output
