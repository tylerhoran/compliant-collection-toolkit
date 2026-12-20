from __future__ import annotations

import json
import shutil
from pathlib import Path

import yaml
from typer.testing import CliRunner

from cct.cli import app
from tests.conftest import EXAMPLES
from tests.intake.test_intake import YT_ANSWERS

runner = CliRunner()


def test_check_pass_and_json() -> None:
    res = runner.invoke(app, ["check", str(EXAMPLES / "youtube_comments_pilot.yaml")])
    assert res.exit_code == 0, res.output
    assert "PASS" in res.output
    res = runner.invoke(app, ["check", "--json", str(EXAMPLES / "telegram_channels_pilot.yaml")])
    assert json.loads(res.output)["errors"] == []


def test_check_fail_exit_code(tmp_path: Path) -> None:
    data = yaml.safe_load((EXAMPLES / "youtube_comments_pilot.yaml").read_text())
    data["retention"]["delete_after_days"] = 730
    p = tmp_path / "bad.yaml"
    p.write_text(yaml.safe_dump(data))
    res = runner.invoke(app, ["check", str(p)])
    assert res.exit_code == 1
    assert "retention_exceeds_platform" in res.output


def test_invalid_spec_exit_code(tmp_path: Path) -> None:
    p = tmp_path / "bad.yaml"
    p.write_text("sources: []\n")
    assert runner.invoke(app, ["check", str(p)]).exit_code == 2


def test_rules_validate() -> None:
    res = runner.invoke(app, ["rules", "validate"])
    assert res.exit_code == 0, res.output


def test_build_and_docs(tmp_path: Path) -> None:
    spec = tmp_path / "spec.yaml"
    shutil.copy(EXAMPLES / "telegram_channels_pilot.yaml", spec)
    res = runner.invoke(app, ["build", str(spec), "--out", str(tmp_path / "build")])
    assert res.exit_code == 0, res.output
    assert (tmp_path / "build" / "pipeline.json").exists()
    assert (tmp_path / "build" / "run_pipeline.py").exists()
    res = runner.invoke(app, ["docs", str(spec), "--out", str(tmp_path / "docs")])
    assert res.exit_code == 0, res.output
    assert (
        (tmp_path / "docs" / "irb_protocol.md")
        .read_text()
        .startswith("> **DRAFT FOR IRB REVIEW.**")
    )


def test_run_refuses_pending_irb(tmp_path: Path) -> None:
    spec = tmp_path / "spec.yaml"
    shutil.copy(EXAMPLES / "telegram_channels_pilot.yaml", spec)
    res = runner.invoke(app, ["run", str(spec)])
    assert res.exit_code == 1
    assert "IRB review is pending" in res.output


def test_run_without_credentials_fails_cleanly(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CCT_PSEUDONYM_KEY", bytes(range(32)).hex())
    spec = tmp_path / "spec.yaml"
    shutil.copy(EXAMPLES / "youtube_comments_pilot.yaml", spec)
    res = runner.invoke(app, ["run", str(spec), "--allow-pending-irb"])
    assert res.exit_code == 1
    assert "CCT_YOUTUBE_API_KEY is not set" in res.output


def test_intake_with_answers_file(tmp_path: Path) -> None:
    answers = tmp_path / "answers.yaml"
    answers.write_text(yaml.safe_dump(YT_ANSWERS))
    out = tmp_path / "spec.yaml"
    res = runner.invoke(app, ["intake", "--answers", str(answers), "--out", str(out)])
    assert res.exit_code == 0, res.output
    assert "PASS" in res.output
    assert runner.invoke(app, ["check", str(out)]).exit_code == 0
    # Refuses to overwrite without --force.
    assert (
        runner.invoke(app, ["intake", "--answers", str(answers), "--out", str(out)]).exit_code == 2
    )


def test_schema_export(tmp_path: Path) -> None:
    res = runner.invoke(app, ["schema", "--out", str(tmp_path)])
    assert res.exit_code == 0
    schema = json.loads((tmp_path / "project_spec.schema.json").read_text())
    assert "sources" in schema["properties"]


def test_status_no_runs(tmp_path: Path) -> None:
    spec = tmp_path / "spec.yaml"
    shutil.copy(EXAMPLES / "telegram_channels_pilot.yaml", spec)
    res = runner.invoke(app, ["status", str(spec)])
    assert "No runs yet" in res.output
