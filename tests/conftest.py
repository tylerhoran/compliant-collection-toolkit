from __future__ import annotations

import copy
import json
import os
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from cct.collectors.youtube.collector import API_BASE
from cct.core.rules import (
    InstitutionPolicy,
    PlatformRules,
    load_all_platform_rules,
    load_policy,
)
from cct.core.spec import ProjectSpec, load_spec

ROOT = Path(__file__).resolve().parent.parent
# CCT_TEST_RULES_DIR points the suite at a copy of rules/ (e.g. one signed "Dev Test Only" while
# edited rules await a human re-approval). Unset in CI: the shipped files are tested as they are.
_RULES_OVERRIDE = os.environ.get("CCT_TEST_RULES_DIR")
RULES_DIR = Path(_RULES_OVERRIDE) if _RULES_OVERRIDE else ROOT / "rules"
EXAMPLES = ROOT / "examples" / "specs"
FIXTURES = Path(__file__).resolve().parent / "fixtures"
TODAY = date(2026, 12, 20)


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # Never touch the real home directory or real credentials in tests.
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    # Clear every cct credential/config variable (CCT_*) plus the Anthropic key, so new
    # collectors are covered without editing this list.
    for var in [v for v in os.environ if v.startswith("CCT_")] + ["ANTHROPIC_API_KEY"]:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("CCT_NO_DOTENV", "1")  # never read the developer's real .env
    if _RULES_OVERRIDE:
        monkeypatch.setenv("CCT_RULES_DIR", _RULES_OVERRIDE)


@pytest.fixture
def today() -> date:
    return TODAY


@pytest.fixture
def rules() -> dict[str, PlatformRules]:
    return load_all_platform_rules(RULES_DIR)


@pytest.fixture
def policy() -> InstitutionPolicy:
    return load_policy(RULES_DIR / "institutions" / "example.yaml")


@pytest.fixture
def yt_spec() -> ProjectSpec:
    return load_spec(EXAMPLES / "youtube_comments_pilot.yaml")


@pytest.fixture
def tg_spec() -> ProjectSpec:
    return load_spec(EXAMPLES / "telegram_channels_pilot.yaml")


def mutate(spec: ProjectSpec, **changes: Any) -> ProjectSpec:
    """Copy of spec with dotted-path changes, e.g. {'retention.delete_after_days': 9}."""
    data = copy.deepcopy(spec.model_dump(mode="json"))
    for dotted, value in changes.items():
        node: Any = data
        parts = dotted.replace("__", ".").split(".")
        for p in parts[:-1]:
            node = node[int(p)] if isinstance(node, list) else node[p]
        last = parts[-1]
        if isinstance(node, list):
            node[int(last)] = value
        else:
            node[last] = value
    return ProjectSpec.model_validate(data)


def _yt(name: str) -> Any:
    return fixture_json("youtube", name)


def fixture_json(*parts: str) -> Any:
    return json.loads((FIXTURES.joinpath(*parts)).read_text())


@pytest.fixture
def mock_api() -> Iterator[respx.MockRouter]:
    with respx.mock(base_url=API_BASE, assert_all_called=False) as router:
        router.get("/channels").respond(json=_yt("channels_list.json"))

        def playlist(request: httpx.Request) -> httpx.Response:
            token = request.url.params.get("pageToken")
            if token is None:
                return httpx.Response(200, json=_yt("playlist_items_page1.json"))
            if token == "PAGE2":
                return httpx.Response(200, json=_yt("playlist_items_page2.json"))
            raise AssertionError("collector should stop once a page predates the window")

        router.get("/playlistItems").mock(side_effect=playlist)
        router.get("/videos").respond(json=_yt("videos_list.json"))

        def threads(request: httpx.Request) -> httpx.Response:
            vid = request.url.params["videoId"]
            if vid == "vid_inwin_03":
                return httpx.Response(403, json=_yt("error_comments_disabled.json"))
            if request.url.params.get("pageToken") == "CPAGE2":
                return httpx.Response(200, json=_yt("comment_threads_vid02_page2.json"))
            return httpx.Response(200, json=_yt("comment_threads_vid02_page1.json"))

        router.get("/commentThreads").mock(side_effect=threads)
        yield router
