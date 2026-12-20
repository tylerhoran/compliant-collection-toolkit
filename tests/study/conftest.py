"""Offline fixtures for study tests: a signed copy of the rules and a fake collector factory.

No network: the fake collectors yield synthetic records shaped like the catalog collectors'.
"""

from __future__ import annotations

import shutil
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.rules import load_all_platform_rules
from tests.conftest import RULES_DIR, TODAY


@pytest.fixture
def signed_rules_dir(tmp_path: Path) -> Path:
    """A temp copy of rules/ in which every platform has a sign-off (the repo is untouched)."""
    dest = tmp_path / "rules"
    shutil.copytree(RULES_DIR, dest)
    for name, r in load_all_platform_rules(dest).items():
        if r.signoff is not None:
            continue
        path = dest / "platforms" / f"{name}.yaml"
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        data.setdefault("reviews", []).append(
            {
                "decision": "approved",
                "reviewer": "Test Reviewer",
                "date": TODAY.isoformat(),
                "note": "Signed in a temporary copy for offline tests only.",
            }
        )
        path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return dest


def _records(platform: str, target: str, n: int) -> list[Record]:
    out: list[Record] = []
    for i in range(n):
        day = 17 + i % 3
        ts = f"2026-12-{day}T{(i * 5) % 24:02d}:00:00Z"
        about = "Ukraine" if i % 2 == 0 else "markets"
        if platform == "telegram":
            out.append(
                {
                    TYPE_KEY: "message",
                    KEY_KEY: f"telegram:{target}:{i}",
                    "message_id": i + 1,
                    "channel_id": 100,
                    "channel_username": target.lstrip("@"),
                    "date": ts,
                    "text": f"Update on {about} https://www.example-news.org/a/{i} #Ukraine",
                    "views": 1000 + i,
                    "forwards": i,
                    "replies_count": None,
                    "fwd_from_id": "fwd-account-7" if i == 0 else None,
                    # i == 0: forwarded from a user; i == 1: from another study channel.
                    "is_forward": i in (0, 1),
                    "fwd_from_kind": {0: "user", 1: "channel"}.get(i),
                    "fwd_from_source": {0: "fwd-account-7", 1: "@bbcrussian"}.get(i),
                    "urls": [f"https://www.example-news.org/a/{i}"],
                    "media_type": None,
                }
            )
        elif platform == "youtube":
            out.append(
                {
                    TYPE_KEY: "video",
                    KEY_KEY: f"youtube:video:{target}{i}",
                    "video_id": f"{target.lstrip('@')}{i}",
                    "channel_id": "UC" + "x" * 22,
                    "channel_title": target.lstrip("@"),
                    "published_at": ts,
                    "title": f"{about} explained #Ukraine",
                    "description": "Read more: example-news.org/live",
                    "tags": ["news"],
                    "duration": "PT2M",
                    "view_count": 5000 + i,
                    "like_count": 50,
                    "comment_count": 5,
                    "urls": ["https://www.example-news.org/a/1"],
                }
            )
        elif platform == "bluesky":
            out.append(
                {
                    TYPE_KEY: "post",
                    KEY_KEY: f"at://did:plc:{target}/app.bsky.feed.post/{i}",
                    "uri": f"at://did:plc:{target}/app.bsky.feed.post/{i}",
                    "author_did": f"did:plc:{target}",
                    "author_handle": target,
                    "text": f"{about} live blog example-news.org/b/{i}",
                    "created_at": ts,
                    "reply_count": 1,
                    "repost_count": 2,
                    "like_count": 10 + i,
                    "quote_count": 0,
                    "langs": ["en"],
                    "embed_type": None,
                    "hashtags": ["Ukraine"] if i % 2 == 0 else [],
                    "urls": [f"https://example-news.org/a/{i}"],
                    "is_repost": i == 5,
                    "reposted_by_handle": target if i == 5 else None,
                    "quote_uri": "at://did:plc:someone/app.bsky.feed.post/q" if i == 4 else None,
                    "quote_author_handle": "someone.example" if i == 4 else None,
                }
            )
    return out


class FakeCollector:
    """Yields synthetic records for each target in ctx.source.targets. No network."""

    def __init__(self, platform: str, per_target: int) -> None:
        self.platform = platform
        self.per_target = per_target
        self.seen_targets: list[dict[str, list[str]]] = []

    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        self.seen_targets.append(dict(ctx.source.targets))
        for values in ctx.source.targets.values():
            for target in values:
                for rec in _records(self.platform, target, self.per_target):
                    rec[COLLECTED_AT_KEY] = "2026-12-20T00:00:00Z"
                    yield rec

    async def aclose(self) -> None:
        return None

    async def exists(self, keys: list[str]) -> set[str]:
        return set(keys)


@pytest.fixture
def fake_factory() -> Any:
    made: dict[str, FakeCollector] = {}

    async def factory(sc: Any, prules: Any, spec: Any, state: Any) -> FakeCollector:
        made[sc.platform] = FakeCollector(sc.platform, per_target=6)
        return made[sc.platform]

    factory.made = made  # type: ignore[attr-defined]
    return factory
