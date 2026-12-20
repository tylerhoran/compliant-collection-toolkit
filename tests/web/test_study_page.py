from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient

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


def test_study_page_shows_verdict_before_run(client: TestClient) -> None:
    r = client.get("/study")
    assert r.status_code == 200
    text = r.text
    assert 'href="/study"' in text  # in the nav
    assert "Compliance verdict, before anything runs" in text and "PASS" in text
    assert text.index("PASS") < text.index("Run live study")
    assert "@KyivIndependent_official" in text and "kyivindependent.com" in text
    assert "signed off" in text and "pending IRB submission" in text
    assert (
        'action="/study/run"' in text and "disabled" not in text.split("Run live study")[0][-200:]
    )
    assert client.get("/study?preset=ukraine_attention").status_code == 200
    amp = client.get("/study?preset=state_amplification")
    assert amp.status_code == 200 and "@MID_Russia" in amp.text and "per target" in amp.text
    assert client.get("/study?preset=nope").status_code == 404


def test_blocked_preset_disables_run(client: TestClient, signed_rules_dir: Path) -> None:  # noqa: F811
    yt = signed_rules_dir / "platforms" / "youtube.yaml"
    yt.write_text(yt.read_text().replace("status: active", "status: needs_review", 1))
    r = client.get("/study")
    assert "Blocked" in r.text and "fails closed" in r.text
    assert 'action="/study/run"' not in r.text


def test_run_and_results(client: TestClient) -> None:
    r = client.post("/study/run", data={"preset": "ukraine_news"}, follow_redirects=False)
    assert r.status_code == 303
    url = r.headers["location"]
    page = client.get(url)
    assert page.status_code == 200
    t = page.text
    for label in (
        "Real data from live platform APIs",
        "Pseudonymized before anything touched disk",
        "Pilot run under a pending IRB submission",
        "DRAFT FOR IRB REVIEW",
        "Cross-platform signals",
        "example-news.org",
        "Links, forwards and quotes",
        "Telegram forwards",
        "study channel",
        "come from study channels",
        "Bluesky quotes and reposts",
        "Rules sign-offs used",
    ):
        assert label in t, label
    assert t.count("<svg") >= 3 and "Download spec.yaml" in t
    spec = client.get(url + "/spec.yaml")
    assert spec.status_code == 200 and "Live study" in spec.text
    man = client.get(url + "/manifest.json")
    assert man.status_code == 200 and man.json()["status"] == "completed"
    assert client.get("/study/results/unknown").status_code == 404
    # The study list on /study links to this run.
    assert url.rsplit("/", 1)[-1] in client.get("/study").text
