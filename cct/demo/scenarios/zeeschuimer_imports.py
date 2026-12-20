"""Zeeschuimer import demos: synthetic NDJSON exports of summer 2026 heat-safety posts.

One scenario per import platform. Each reads a bundled, synthetic export
(`cct/demo/data/<platform>/export.ndjson`) through the real import collector: no network, no
replay routes. Every export mixes in lines that show the import's gap handling: an item from
another Zeeschuimer module, an item from before the window, a truncated final line, and on
some platforms an item the mapper deliberately skips (an ad, a live stream, a tile stub, a
promoted post without a date). The captured items carry media and avatar URLs; the mapping
drops them, so none reach the output.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from cct.collectors.zeeschuimer.collector import (
    DouyinImportCollector,
    GabImportCollector,
    ImgurImportCollector,
    InstagramImportCollector,
    LinkedInImportCollector,
    NineGagImportCollector,
    PinterestImportCollector,
    ThreadsImportCollector,
    TikTokCommentsImportCollector,
    TikTokImportCollector,
    TruthImportCollector,
    WeiboImportCollector,
    XiaohongshuCommentsImportCollector,
    XiaohongshuImportCollector,
    XImportCollector,
    ZeeschuimerImportCollector,
)
from cct.core.rules import PlatformRules, default_rules_dir, load_platform_rules
from cct.core.state import StateStore
from cct.demo.base import DemoScenario, Replay, data_path

WINDOW = {"start": "2026-06-01", "end": "2026-08-31"}


@dataclass(frozen=True)
class _Import:
    cls: type[ZeeschuimerImportCollector]
    label: str  # e.g. "Instagram posts"
    question: str
    regions: tuple[str, ...]
    skipped: str  # what the export's platform-specific skipped line shows, if any
    official: str  # the official research route the rules file points to


IMPORTS: list[_Import] = [
    _Import(
        InstagramImportCollector,
        "Instagram posts",
        "How do health agencies and community groups visualize heat-safety advice on Instagram?",
        ("US",),
        "an ad in the feed is skipped as an unmappable item",
        "Meta Content Library",
    ),
    _Import(
        TikTokImportCollector,
        "TikTok videos",
        "Which heat-safety messages travel furthest on TikTok, and who posts them?",
        ("US",),
        "",
        "TikTok Research API",
    ),
    _Import(
        TikTokCommentsImportCollector,
        "TikTok comments",
        "What questions and concerns do viewers raise under heat-safety videos?",
        ("US",),
        "",
        "TikTok Research API comment endpoint",
    ),
    _Import(
        ThreadsImportCollector,
        "Threads posts",
        "How is heat-wave guidance shared and discussed on Threads?",
        ("US",),
        "",
        "Threads API or Meta Content Library",
    ),
    _Import(
        LinkedInImportCollector,
        "LinkedIn posts",
        "How do employers and health professionals discuss heat safety for workers on LinkedIn?",
        ("US",),
        "a promoted post has no relative date, so it is recorded as missing_timestamp",
        "",
    ),
    _Import(
        XImportCollector,
        "X posts",
        "How do local agencies, newsrooms and residents talk about heat waves on X?",
        ("US",),
        "a promoted trend card is skipped as an unrecognised format",
        "X API (paid tiers)",
    ),
    _Import(
        TruthImportCollector,
        "Truth Social posts",
        "Is heat-wave safety advice present in Truth Social discussions of summer weather?",
        ("US",),
        "",
        "",
    ),
    _Import(
        GabImportCollector,
        "Gab posts",
        "How is heat-wave safety advice framed in Gab groups?",
        ("US",),
        "",
        "",
    ),
    _Import(
        DouyinImportCollector,
        "Douyin videos",
        "How do Chinese health and weather accounts communicate heat warnings on Douyin?",
        ("CN",),
        "a live stream is skipped as an unmappable item",
        "",
    ),
    _Import(
        WeiboImportCollector,
        "Weibo posts",
        "How do heat-warning posts spread through reposts on Weibo?",
        ("CN",),
        "",
        "",
    ),
    _Import(
        XiaohongshuImportCollector,
        "Xiaohongshu notes",
        "What practical heat-coping advice circulates on Xiaohongshu?",
        ("CN",),
        "a search-result tile stub without content is skipped",
        "",
    ),
    _Import(
        XiaohongshuCommentsImportCollector,
        "Xiaohongshu comments",
        "What concerns do readers raise under heat-coping notes on Xiaohongshu?",
        ("CN",),
        "",
        "",
    ),
    _Import(
        PinterestImportCollector,
        "Pinterest pins",
        "Which heat-safety infographics are saved and re-pinned on Pinterest?",
        ("US",),
        "a pin captured from page HTML has no creation time and is recorded as a gap",
        "Pinterest researcher intake form",
    ),
    _Import(
        NineGagImportCollector,
        "9GAG posts",
        "How does humor about heat waves carry or undercut safety messages on 9GAG?",
        ("US",),
        "",
        "",
    ),
    _Import(
        ImgurImportCollector,
        "Imgur posts",
        "How does humor about heat waves carry or undercut safety messages on Imgur?",
        ("US",),
        "",
        "",
    ),
]


def _rules(platform: str) -> PlatformRules:
    return load_platform_rules(default_rules_dir() / "platforms" / f"{platform}.yaml")


def _maker(cls: type[ZeeschuimerImportCollector]) -> Any:
    async def make(rules: PlatformRules, state: StateStore, replay: Replay) -> Any:
        # File imports need no client and make no requests; the replay is unused.
        return cls()

    return make


def _scenario(n: int, imp: _Import) -> DemoScenario:
    platform = imp.cls.platform
    rules = _rules(platform)
    rtype = rules.default_record_type
    rt = rules.record_types[rtype]
    fields = list(rt.allowed_fields)
    highlights = [
        "Reads a local Zeeschuimer NDJSON export only: no network, no login, no scraping",
        "Media, avatar and profile-picture URLs in the captured items are dropped by the "
        "mapping; account identifiers are pseudonymized before anything is written",
        "An item from another Zeeschuimer module and a truncated line become gaps; an item "
        "from before the window is dropped",
    ]
    if imp.skipped:
        highlights.append(f"Platform-specific: {imp.skipped}")
    review = (
        f"Blocked for real use: the rules are needs_review; the official route ({imp.official}) "
        "is preferred where eligible"
        if imp.official
        else "Blocked for real use: the rules are needs_review until the terms and the "
        "institution's policy on browser-captured data are reviewed"
    )
    highlights.append(review)
    return DemoScenario(
        platform=platform,
        title=f"Imported {imp.label} on heat safety",
        summary=(
            f"{imp.label} about the summer 2026 heat waves, captured with Zeeschuimer and "
            "imported from a local NDJSON file."
        ),
        highlights=highlights,
        spec={
            "spec_version": 1,
            "project": {
                "title": f"{imp.label} heat-safety messaging demo",
                "research_question": imp.question,
                "pi": "Dr. Demo PI",
                "institution": "Example University",
                "irb": {"status": "pending", "protocol_id": f"DEMO-03{n:02d}"},
                "intended_uses": ["content_analysis", "descriptive_analysis"],
            },
            "sources": [
                {
                    "platform": platform,
                    "targets": {"files": [data_path(platform, "export.ndjson")]},
                    "fields": {rtype: fields},
                    "window": dict(WINDOW),
                }
            ],
            "population": {"includes_minors": "unknown", "regions": list(imp.regions)},
            "privacy": {
                "pseudonymize": [f for f in fields if f in rt.identifier_fields],
                "retain_raw_identifiers": False,
            },
            # Imports cannot see platform deletions (exists() keeps every key), so the spec
            # says so honestly; a short retention limits how long deleted posts can persist.
            "retention": {"delete_after_days": 365, "honor_platform_deletions": False},
            "outputs": {"sink": "local_parquet", "path": "./data"},
        },
        make_collector=_maker(imp.cls),
    )


SCENARIOS = [_scenario(n, imp) for n, imp in enumerate(IMPORTS, start=1)]
