from __future__ import annotations

import re
from datetime import timedelta

import httpx
import pytest
import respx

from cct.live.runner import live_platforms, requirements, run_live
from tests.conftest import TODAY


def test_every_collector_has_live_requirements() -> None:
    for name in live_platforms():
        missing, note = requirements(name)
        assert note
        assert bool(missing) == (name != "bluesky")  # conftest clears all CCT_* vars


async def test_missing_credentials_makes_no_calls() -> None:
    with respx.mock(assert_all_called=False) as router:
        res = await run_live("youtube", today=TODAY)
    assert res.status == "missing_credentials" and "CCT_YOUTUBE_API_KEY" in res.detail
    assert not router.calls


async def test_needs_review_platforms_are_skipped_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cct.core import rules as rules_mod
    from cct.live import runner

    real = rules_mod.load_all_platform_rules()
    blocked = {**real, "vk": real["vk"].model_copy(update={"status": "needs_review"})}
    monkeypatch.setattr(runner, "load_all_platform_rules", lambda rules_dir=None: blocked)
    monkeypatch.setenv("CCT_VK_ACCESS_TOKEN", "t")
    res = await run_live("vk", today=TODAY)
    assert res.status == "skipped"


async def test_works_caps_records_and_cleans_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CCT_WIKIMEDIA_USER_AGENT", "cct-test/0 (test@example.org)")
    end = TODAY - timedelta(days=1)

    def daily(request: httpx.Request) -> httpx.Response:
        items = [
            {
                "project": "en.wikipedia",
                "article": "Climate_change",
                "granularity": "daily",
                "timestamp": (end - timedelta(days=i)).strftime("%Y%m%d00"),
                "access": "all-access",
                "agent": "user",
                "views": 1000 + i,
            }
            for i in range(7)
        ]
        return httpx.Response(200, json={"items": items})

    with respx.mock() as router:
        router.get(url__regex=re.compile(r"https://wikimedia\.org/.*")).mock(side_effect=daily)
        res = await run_live("wikimedia_pageviews", today=TODAY, max_records=3)
    assert res.status == "works", res.detail
    assert sum(res.record_counts.values()) == 3
    assert not any(res.empty_fields.values())
    assert res.workdir == ""


async def test_failure_is_reported_not_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CCT_WIKIMEDIA_USER_AGENT", "cct-test/0 (test@example.org)")
    with respx.mock() as router:
        router.get(url__regex=re.compile(r"https://wikimedia\.org/.*")).respond(403)
        res = await run_live("wikimedia_pageviews", today=TODAY)
    assert res.status in ("failed", "no_records")
    assert res.errors or res.gaps


def test_all_fields_requests_every_allowed_field_pseudonymized(tmp_path, rules) -> None:
    from cct.live.runner import _spec

    spec = _spec("telegram", tmp_path, TODAY, rules["telegram"], all_fields=True)
    rt = rules["telegram"].record_types["message"]
    assert spec.sources[0].fields == {"message": rt.allowed_fields}
    assert set(rt.identifier_fields) <= set(spec.privacy.pseudonymize)
