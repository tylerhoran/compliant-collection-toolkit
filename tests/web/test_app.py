from __future__ import annotations

import pytest

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient

from cct.web.app import app

client = TestClient(app)


def test_home_explains_workflow_and_limits() -> None:
    r = client.get("/")
    assert r.status_code == 200
    for step in ("Describe your study", "Check compliance", "Run where you work"):
        assert step in r.text
    assert 'href="/intake"' in r.text and 'href="/check"' in r.text
    assert "draft for IRB review" in r.text and "does not grant approval" in r.text
    assert "Needs review" in r.text and "blocked for real use" in r.text


def test_catalog_lists_platforms() -> None:
    r = client.get("/catalog")
    assert r.status_code == 200
    assert "YouTube" in r.text and "Telegram" in r.text and "needs review" in r.text
    assert "blocks every real build" in r.text  # the status is explained, not just labelled


def test_platform_page() -> None:
    r = client.get("/platforms/youtube")
    assert r.status_code == 200 and "author_channel_id" in r.text and "Run offline demo" in r.text
    assert client.get("/platforms/douban").status_code == 200
    blocked = client.get("/platforms/douban")  # no collector, so it can never be approved
    assert "Needs review: builds blocked" in blocked.text
    assert client.get("/platforms/nope").status_code == 404


def test_demo_runs_and_renders() -> None:
    r = client.post("/demo/youtube", follow_redirects=True)
    assert r.status_code == 200
    assert "Offline replay" in r.text and "pseudonymize" in r.text
    assert "DRAFT" in r.text  # paperwork tab rendered
    assert "synthetic" in r.text and "This demo's spec would pass" in r.text


def test_blocked_demo_never_looks_like_a_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    from cct.core.rules import load_all_platform_rules
    from cct.demo import runner

    real = load_all_platform_rules()
    blocked = {
        **real,
        "tiktok_research": real["tiktok_research"].model_copy(update={"status": "needs_review"}),
    }
    monkeypatch.setattr(runner, "load_all_platform_rules", lambda *a, **k: blocked)
    r = client.post("/demo/tiktok_research", follow_redirects=True)
    assert r.status_code == 200
    assert "Offline replay" in r.text and "synthetic" in r.text
    assert "Blocked for real use" in r.text and "platform_needs_review" in r.text
    assert ">PASS<" not in r.text and "would pass" not in r.text


def test_check_pass_and_fail() -> None:
    page = client.get("/check?example=youtube_comments_pilot")
    assert page.status_code == 200 and "@examplenews" in page.text
    from tests.conftest import EXAMPLES

    good = (EXAMPLES / "youtube_comments_pilot.yaml").read_text()
    r = client.post("/check", data={"spec_text": good})
    assert "PASS" in r.text and "Pipeline the assembler would build" in r.text
    bad = good.replace("delete_after_days: 30", "delete_after_days: 365")
    r = client.post("/check", data={"spec_text": bad})
    assert "FAIL" in r.text and "retention_exceeds_platform" in r.text
    assert "must be fixed before a pipeline can be built" in r.text
    assert "Pipeline the assembler would build" not in r.text
    r = client.post("/check", data={"spec_text": "not: [valid"})
    assert "Invalid spec" in r.text


def test_how_page() -> None:
    r = client.get("/how")
    assert r.status_code == 200 and "Glossary" in r.text and "Pseudonymize" in r.text


def test_demos_matrix() -> None:
    r = client.get("/demos")
    assert r.status_code == 200 and "Run all demos" in r.text and "Synthetic data" in r.text
    r = client.post("/demos/run-all", follow_redirects=True)
    assert "would pass the compliance check for real use" in r.text
    assert "blocked for real use" in r.text
