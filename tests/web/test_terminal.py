"""Demo-mode terminal (/terminal): allowlist, 404 without --demo, and scene expectations.

Scenes run real `cct` subprocesses against a synthetic study built offline with the fake
collectors, in a temp scratch directory. Nothing touches the network or the real rules/.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi.testclient import TestClient

from cct.core.review import record_review
from cct.core.rules import load_all_platform_rules
from cct.study.presets import get_preset
from cct.study.runner import run_study
from cct.web import app as web_app
from cct.web import terminal
from tests.conftest import ROOT, RULES_DIR, TODAY
from tests.study.conftest import fake_factory  # noqa: F401 (fixture)


@pytest.fixture
def pinned_rules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A temp copy of the rules with a hash-pinned dev sign-off on every active platform, so
    these tests never depend on the repo's rules being approved (and never modify them)."""
    dest = tmp_path / "pinned-rules"
    shutil.copytree(RULES_DIR, dest)
    for name, r in load_all_platform_rules(dest).items():
        if r.status == "active" and r.signoff_state != "pinned":
            record_review(
                dest / "platforms" / f"{name}.yaml",
                "approved",
                "Dev Test Reviewer",
                "Signed in a temporary copy for offline tests only.",
                TODAY,
            )
    monkeypatch.setenv("CCT_RULES_DIR", str(dest))
    return dest


@pytest.fixture
def studies(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pinned_rules: Path) -> Path:
    d = tmp_path / "studies"
    monkeypatch.setenv("CCT_STUDIES_DIR", str(d))
    monkeypatch.setenv("CCT_DEMO_DIR", str(tmp_path / "scratch"))
    return d


@pytest.fixture
async def study(
    studies: Path,
    pinned_rules: Path,
    fake_factory: Any,  # noqa: F811
) -> Path:
    res = await run_study(
        get_preset("ukraine_news"),
        rules_dir=pinned_rules,
        today=TODAY,
        studies_dir=studies,
        collector_factory=fake_factory,
        cap=12,
    )
    assert res.status == "completed", res.error
    return Path(res.workdir)


def _ctx(studies: Path) -> terminal.SceneContext:
    return terminal.default_context(studies, terminal.default_rules_override())


async def _run(name: str, ctx: terminal.SceneContext) -> list[dict[str, Any]]:
    return [ev async for ev in terminal.run_scene(name, ctx)]


def test_terminal_is_404_without_demo(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CCT_WEB_DEMO", raising=False)
    client = TestClient(web_app.app)
    assert client.get("/terminal").status_code == 404
    assert client.post("/terminal/run", data={"scene": "export"}).status_code == 404
    assert 'href="/terminal"' not in client.get("/").text
    assert "Load example: blocked spec" not in client.get("/check").text


def test_terminal_page_and_allowlist(monkeypatch: pytest.MonkeyPatch, studies: Path) -> None:
    monkeypatch.setenv("CCT_WEB_DEMO", "1")
    client = TestClient(web_app.app)
    page = client.get("/terminal")
    assert page.status_code == 200
    assert 'data-scene="export"' in page.text and "<input" not in page.text
    assert 'href="/terminal"' in client.get("/").text
    for bad in ("nope", "export; rm -rf /", "../export", "", "EXPORT"):
        r = client.post("/terminal/run", data={"scene": bad})
        assert r.status_code in (404, 422), bad
    r = client.post(
        "/terminal/run", data={"scene": "governance"}, headers={"origin": "http://evil.example"}
    )
    assert r.status_code == 403


def test_build_scene_rejects_unknown_names(studies: Path) -> None:
    ctx = _ctx(studies)
    assert terminal.build_scene("nope", ctx) is None
    assert terminal.build_scene("export --tier team", ctx) is None
    for name in terminal.SCENE_NAMES:
        steps = terminal.build_scene(name, ctx)
        assert steps
        for s in steps:  # argv arrays only; never a shell
            assert isinstance(s.argv, tuple) and s.argv[0] not in ("sh", "bash", "zsh")


def test_scratch_cleanup_stays_inside_scratch(studies: Path, tmp_path: Path) -> None:
    ctx = _ctx(studies)
    sub = terminal.reset_scratch("export", ctx)
    (sub / "old.txt").write_text("x")
    keep = ctx.scratch / "keep.txt"
    keep.write_text("y")
    terminal.reset_scratch("export", ctx)
    assert not (sub / "old.txt").exists() and keep.exists()
    with pytest.raises(ValueError):
        terminal.reset_scratch("..", ctx)


async def test_export_and_tamper_scenes(study: Path, studies: Path) -> None:
    ctx = _ctx(studies)
    events = await _run("export", ctx)
    end = events[-1]
    assert end["t"] == "end" and end["ok"], events
    assert end["markers"] == ["EXPORT_OK", "VERIFIED"]
    out = "\n".join(e["text"] for e in events if e["t"] == "out")
    assert "bluesky: excluded" in out and "aggregates only" in out
    assert "x          no           IDs only" in out
    assert "CHECKSUMS.sha256" in out  # the tree listing
    cmds = [e["display"] for e in events if e["t"] == "cmd"]
    assert cmds[0].startswith("cct export ") and "--tier public" in cmds[0]

    events = await _run("tamper", ctx)
    assert events[-1]["ok"] and events[-1]["markers"] == ["TAMPER_DETECTED"]
    out = "\n".join(e["text"] for e in events if e["t"] == "out")
    assert "checksum mismatch" in out and "FAILED" in out
    changed = next(e["text"] for e in events if e["t"] == "out" and "changed 1 byte" in e["text"])
    name = changed.split(" in ", 1)[1].split(" at ", 1)[0]
    assert f"problem: {name}: checksum mismatch" in out
    # The original package is untouched.
    assert (await _run("export", ctx))[-1]["ok"]


async def test_governance_scene_never_touches_real_rules(studies: Path, pinned_rules: Path) -> None:
    files = [*(ROOT / "rules" / "platforms").glob("*.yaml")]
    files += [*(pinned_rules / "platforms").glob("*.yaml")]
    before = {p: p.read_bytes() for p in files}
    events = await _run("governance", _ctx(studies))
    assert events[-1]["ok"], events
    assert events[-1]["markers"] == ["STALE_BLOCKED", "REAL_RULES_PASS"]
    out = "\n".join(e["text"] for e in events if e["t"] == "out")
    assert "platform_review_stale" in out and "DIFFERENT: sign-off void" in out
    assert {p: p.read_bytes() for p in before} == before


async def test_scene_without_a_study_fails_clearly(studies: Path) -> None:
    events = await _run("export", _ctx(studies))
    assert events[0]["t"] == "error" and "No collected study" in events[0]["text"]
    assert events[-1] == {"t": "end", "ok": False, "markers": []}


def test_stream_endpoint_returns_ndjson(monkeypatch: pytest.MonkeyPatch, studies: Path) -> None:
    monkeypatch.setenv("CCT_WEB_DEMO", "1")
    client = TestClient(web_app.app)
    r = client.post("/terminal/run", data={"scene": "governance"})
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/x-ndjson")
    events = [json.loads(line) for line in r.text.splitlines() if line]
    assert events[0]["t"] == "scene" and events[-1]["ok"]


def test_subprocess_env_has_no_credentials(monkeypatch: pytest.MonkeyPatch, studies: Path) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test-secret")
    monkeypatch.setenv("CCT_YOUTUBE_API_KEY", "yt-secret")
    env = terminal._env(_ctx(studies))
    assert env["CCT_NO_DOTENV"] == "1"
    assert "ANTHROPIC_API_KEY" not in env and "CCT_YOUTUBE_API_KEY" not in env
    assert "secret" not in json.dumps(env)


def test_demo_check_buttons_load_and_check(
    monkeypatch: pytest.MonkeyPatch, pinned_rules: Path
) -> None:
    monkeypatch.setenv("CCT_WEB_DEMO", "1")
    monkeypatch.setattr(web_app, "_today", lambda: TODAY)
    client = TestClient(web_app.app)
    page = client.get("/check")
    assert "Load example: blocked spec" in page.text and "Load example: fixed spec" in page.text
    bad = client.get("/check", params={"example": "blocked/demo_blocked", "run": 1}).text
    assert "FAIL" in bad
    for code in ("irb_none", "raw_identifiers_unjustified", "field_not_allowed"):
        assert code in bad, code
    assert "retention_exceeds_platform" in bad
    good = client.get("/check", params={"example": "demo_fixed", "run": 1}).text
    assert "Passes the compliance check" in good
