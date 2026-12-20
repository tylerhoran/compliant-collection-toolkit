"""Study results survive a server restart: pages are rebuilt from the study directory."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient

from cct.study import persist
from cct.web import app as web_app
from tests.conftest import TODAY
from tests.study.conftest import fake_factory, signed_rules_dir  # noqa: F401 (fixtures)


@pytest.fixture
def client(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    signed_rules_dir: Path,  # noqa: F811
    fake_factory: Any,  # noqa: F811
) -> TestClient:
    monkeypatch.setenv("CCT_RULES_DIR", str(signed_rules_dir))
    monkeypatch.setenv("CCT_STUDIES_DIR", str(tmp_path / "studies"))
    monkeypatch.setattr(web_app, "_today", lambda: TODAY)
    monkeypatch.setattr(web_app, "STUDY_COLLECTOR_FACTORY", fake_factory)
    monkeypatch.setattr(web_app, "_STUDY_CACHE", {})
    return TestClient(web_app.app)


def _run(client: TestClient) -> str:
    r = client.post("/study/run", data={"preset": "ukraine_news"}, follow_redirects=False)
    assert r.status_code == 303
    return str(r.headers["location"])


def _restart(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_app, "_STUDY_CACHE", {})


def _body(html: str) -> str:
    # Glossary tooltips get random ids per render; compare the page without them.
    import re

    return re.sub(r"tip-[a-z_]+-\d+", "tip", html)


def test_results_page_reloads_from_disk_after_restart(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = _run(client)
    before = _body(client.get(url).text)
    _restart(monkeypatch)
    r = client.get(url)
    assert r.status_code == 200
    assert _body(r.text) == before
    for label in ("Cross-platform signals", "DRAFT FOR IRB REVIEW", "Rules sign-offs used"):
        assert label in r.text
    assert client.get(url + "/manifest.json").status_code == 200
    assert client.get(url + "/spec.yaml").status_code == 200


def test_study_page_lists_runs_from_disk(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = _run(client)
    _restart(monkeypatch)
    page = client.get("/study").text
    assert url in page and "Earlier runs on this machine" in page


def test_older_study_json_without_report_still_loads(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    url = _run(client)
    workdir = tmp_path / "studies" / url.rsplit("/", 1)[-1]
    summary = json.loads((workdir / "study.json").read_text())
    summary.pop("report")
    summary.pop("error")
    (workdir / "study.json").write_text(json.dumps(summary))
    _restart(monkeypatch)
    r = client.get(url)
    assert r.status_code == 200 and "Passes the compliance check" in r.text


def test_moved_study_dir_recomputes_from_its_own_parquet(
    client: TestClient,
    tmp_path: Path,
    signed_rules_dir: Path,  # noqa: F811
) -> None:
    url = _run(client)
    sid = url.rsplit("/", 1)[-1]
    src = tmp_path / "studies" / sid
    original = persist.load_study(src, signed_rules_dir)
    assert original is not None and original.analysis is not None
    moved = tmp_path / "elsewhere" / sid
    shutil.copytree(src, moved)
    shutil.rmtree(src)
    res = persist.load_study(moved, signed_rules_dir)
    assert res is not None and res.analysis is not None
    assert res.analysis.total_records == original.analysis.total_records > 0


def test_bad_or_unknown_study_ids_are_404(client: TestClient, tmp_path: Path) -> None:
    for sid in ("unknown", "20261220T000000Z-ukraine_news", "%2e%2e%2fetc", "a.b"):
        assert client.get(f"/study/results/{sid}").status_code == 404, sid
    # A directory whose spec no longer matches its study.json is refused, not shown.
    url = _run(client)
    workdir = tmp_path / "studies" / url.rsplit("/", 1)[-1]
    spec = workdir / "spec.yaml"
    spec.write_text(spec.read_text().replace("Live study", "Edited study"))
    assert persist.load_study(workdir) is None


def test_latest_collected_skips_blocked_runs(tmp_path: Path) -> None:
    d = tmp_path / "s"
    (d / "20261220T000001Z-ukraine_news").mkdir(parents=True)
    (d / "20261220T000001Z-ukraine_news" / "study.json").write_text(
        json.dumps({"preset": "ukraine_news", "status": "blocked"})
    )
    assert persist.latest_collected(d) is None
