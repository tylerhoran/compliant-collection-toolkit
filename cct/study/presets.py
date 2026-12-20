"""Study presets: a research question, real public institutional targets and a short window.

A preset is data. It becomes an ordinary `ProjectSpec` (see `preset_spec`) that goes through the
real compliance check, the assembler and the runtime like any other spec. Nothing here adds
collection logic; the study collects only through catalog collectors.

Targets are official accounts of news organizations and public reference projects, never
private individuals. Each was checked to exist and to have posted within the two weeks before
it was added (see `checked` and `why`).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from cct.core.spec import ProjectSpec

# The institution policy the presets are checked against (rules/institutions/example.yaml).
STUDY_INSTITUTION = "Example University"


@dataclass(frozen=True)
class PresetSource:
    platform: str
    targets: dict[str, list[str]]
    fields: dict[str, list[str]]
    # Why these targets: shown on the study page next to the spec.
    why: str
    # Human-readable names for targets, e.g. {"@BBCNews": "BBC News"}.
    labels: dict[str, str] = field(default_factory=dict)
    # Researcher's estimate for the quota check: {"items_per_target": n, "children_per_item": n}.
    expected_volume: dict[str, int] | None = None
    # Records for this source (overrides the preset's cap_per_source).
    cap: int | None = None


@dataclass(frozen=True)
class StudyPreset:
    key: str
    title: str
    research_question: str
    summary: str
    sources: tuple[PresetSource, ...]
    window_days: int
    # Records per source; split evenly across the source's independent targets.
    cap_per_source: int
    # Case-insensitive substrings that mark a record as on-topic (several languages, because
    # Telegram channels publish in Russian and Ukrainian).
    topic_keywords: tuple[str, ...]
    pseudonymize: tuple[str, ...]
    delete_after_days: int
    intended_uses: tuple[str, ...] = ("descriptive_analysis", "content_analysis")
    deletion_lookup_vault: bool = False
    regions: tuple[str, ...] = ()
    checked: str = ""  # when the targets were verified live

    @property
    def platforms(self) -> list[str]:
        return [s.platform for s in self.sources]

    def window(self, today: date) -> tuple[date, date]:
        """The last `window_days` full days, ending yesterday (UTC dates)."""
        end = today - timedelta(days=1)
        return end - timedelta(days=self.window_days - 1), end

    def cap_for(self, platform: str) -> int:
        src = next((s for s in self.sources if s.platform == platform), None)
        return src.cap if src and src.cap else self.cap_per_source

    def target_labels(self) -> dict[str, str]:
        out: dict[str, str] = {}
        for s in self.sources:
            out.update(s.labels)
        return out


UKRAINE_KEYWORDS: tuple[str, ...] = (
    # English
    "ukrain",
    "kyiv",
    "kiev",
    "zelensk",
    "donbas",
    "donetsk",
    "luhansk",
    "kharkiv",
    "zaporizh",
    "kherson",
    "crimea",
    # Russian
    "украин",
    "киев",
    "зеленск",
    "донбас",
    "донецк",
    "луганск",
    "харьков",
    "запорож",
    "херсон",
    "крым",
    # Ukrainian
    "україн",
    "київ",
    "зеленськ",
    "харків",
    "запоріж",
    "крим",
)

_TELEGRAM_FIELDS = [
    "message_id",
    "channel_id",
    "channel_username",
    "date",
    "text",
    "views",
    "forwards",
    "replies_count",
    "fwd_from_id",
    "media_type",
]
_YOUTUBE_VIDEO_FIELDS = [
    "video_id",
    "channel_id",
    "channel_title",
    "published_at",
    "title",
    "description",
    "tags",
    "duration",
    "view_count",
    "like_count",
    "comment_count",
]
_BLUESKY_FIELDS = [
    "uri",
    "author_did",
    "author_handle",
    "text",
    "created_at",
    "reply_count",
    "repost_count",
    "like_count",
    "quote_count",
    "langs",
    "embed_type",
    "hashtags",
]

UKRAINE_NEWS = StudyPreset(
    key="ukraine_news",
    title="Ukraine war coverage by major news organizations",
    research_question=(
        "How do major news organizations cover the war in Ukraine across Telegram, YouTube "
        "and Bluesky?"
    ),
    summary=(
        "Official channels and accounts of international broadcasters and a Ukrainian "
        "newsroom, over the last three full days. Only the organizations' own posts are "
        "collected (no comments, no replies from the public)."
    ),
    sources=(
        PresetSource(
            platform="telegram",
            targets={
                "channels": ["@KyivIndependent_official", "@bbcrussian", "@dwglavnoe"],
            },
            fields={"message": _TELEGRAM_FIELDS},
            why=(
                "The Kyiv Independent (English-language Ukrainian newsroom), BBC News Russian "
                "Service and DW's Russian-language service: official broadcast channels, each "
                "posting about 25-30 messages a day."
            ),
            labels={
                "@KyivIndependent_official": "The Kyiv Independent",
                "@bbcrussian": "BBC News Russian",
                "@dwglavnoe": "DW (Russian)",
            },
        ),
        PresetSource(
            platform="youtube",
            targets={"channels": ["@BBCNews", "@dwnews", "@KyivIndependent"]},
            fields={"video": _YOUTUBE_VIDEO_FIELDS},
            # Measured 2026-12-20: about 11-20 uploads a day per channel; no comments.
            expected_volume={"items_per_target": 60, "children_per_item": 0},
            why=(
                "The official BBC News, DW News and Kyiv Independent channels. Video metadata "
                "only: titles, descriptions and public counts; no comments and no video files."
            ),
            labels={
                "@BBCNews": "BBC News",
                "@dwnews": "DW News",
                "@KyivIndependent": "The Kyiv Independent",
            },
        ),
        PresetSource(
            platform="bluesky",
            targets={"actors": ["kyivindependent.com", "apnews.com", "france24.com"]},
            fields={"post": _BLUESKY_FIELDS},
            why=(
                "Domain-verified accounts of The Kyiv Independent, The Associated Press and "
                "France 24 (BBC and DW have no verified Bluesky account). Author feeds only, "
                "not search, so no posts by members of the public."
            ),
            # These accounts post 30-100 times a day (including thread replies to their own
            # posts); 150 each covers most of a three-day window.
            cap=450,
            labels={
                "kyivindependent.com": "The Kyiv Independent",
                "apnews.com": "The Associated Press",
                "france24.com": "France 24",
            },
        ),
    ),
    window_days=3,
    cap_per_source=300,
    topic_keywords=UKRAINE_KEYWORDS,
    pseudonymize=(
        "fwd_from_id",
        "uri",
        "author_did",
        "author_handle",
    ),
    delete_after_days=30,  # YouTube's API policies allow at most 30 days of storage
    # Bluesky post keys (AT-URIs) embed the author's DID and are pseudonymized; the vault keeps
    # the original keys beside the pseudonymization key, outside the data, so deletions on
    # Bluesky can still be honored (allowed by the example institution policy).
    deletion_lookup_vault=True,
    checked="2026-12-20",
)

UKRAINE_ATTENTION = StudyPreset(
    key="ukraine_attention",
    title="Ukraine war: news coverage and public attention",
    research_question=(
        "Do US national news coverage of the war in Ukraine and public attention to it on "
        "Wikipedia rise and fall together?"
    ),
    summary=(
        "Media Cloud story counts for 'Ukraine' in its US national news collection, next to "
        "daily English Wikipedia page views for the main articles on the war, over the last "
        "two weeks. Aggregate and outlet-level data only; no data about individuals."
    ),
    sources=(
        PresetSource(
            platform="mediacloud",
            targets={"queries": ["Ukraine"], "collections": ["34412234"]},
            fields={
                "story": [
                    "story_id",
                    "title",
                    "url",
                    "publish_date",
                    "media_name",
                    "media_url",
                    "language",
                ]
            },
            why=(
                "Media Cloud's 'United States - National' collection (34412234), a curated "
                "list of national news outlets, searched for stories mentioning Ukraine."
            ),
            # One search page holds up to 1,000 stories and the API allows 2 requests a minute,
            # so 1,000 keeps the run to a single call.
            cap=1000,
            labels={"34412234": "United States - National"},
        ),
        PresetSource(
            platform="wikimedia_pageviews",
            targets={
                "articles": [
                    "en.wikipedia:Russian_invasion_of_Ukraine",
                    "en.wikipedia:Russo-Ukrainian_war",
                    "en.wikipedia:Volodymyr_Zelenskyy",
                ]
            },
            fields={
                "pageviews": ["project", "article", "date", "access", "agent", "views"],
            },
            why=(
                "The English Wikipedia articles readers use to follow the war. Daily, "
                "aggregate human page views; Wikimedia publishes no per-reader data here."
            ),
        ),
    ),
    window_days=14,
    cap_per_source=300,
    topic_keywords=UKRAINE_KEYWORDS,
    pseudonymize=(),
    delete_after_days=365,
    intended_uses=("descriptive_analysis", "time_series_analysis"),
    checked="2026-12-20",
)

PRESETS: dict[str, StudyPreset] = {p.key: p for p in (UKRAINE_NEWS, UKRAINE_ATTENTION)}
DEFAULT_PRESET = UKRAINE_NEWS.key


def get_preset(key: str) -> StudyPreset:
    try:
        return PRESETS[key]
    except KeyError:
        raise KeyError(f"unknown study preset {key!r}; choose from {sorted(PRESETS)}") from None


def preset_spec(preset: StudyPreset, today: date, data_path: str | Path = "./data") -> ProjectSpec:
    """The project spec for a preset: an ordinary spec, checked like any other."""
    start, end = preset.window(today)
    sources: list[dict[str, Any]] = [
        {
            "platform": s.platform,
            "targets": {k: list(v) for k, v in s.targets.items()},
            "fields": {k: list(v) for k, v in s.fields.items()},
            "window": {"start": start.isoformat(), "end": end.isoformat()},
            **({"expected_volume": dict(s.expected_volume)} if s.expected_volume else {}),
        }
        for s in preset.sources
    ]
    collected = {f for s in preset.sources for fl in s.fields.values() for f in fl}
    return ProjectSpec.model_validate(
        {
            "spec_version": 1,
            "project": {
                "title": f"Live study: {preset.title}",
                "research_question": preset.research_question,
                "pi": "Principal investigator (to be named)",
                "institution": STUDY_INSTITUTION,
                "irb": {"status": "pending", "protocol_id": None},
                "intended_uses": list(preset.intended_uses),
            },
            "sources": sources,
            "population": {
                # Institutional accounts only (news organizations, aggregate statistics).
                "includes_minors": False,
                "regions": list(preset.regions),
            },
            "privacy": {
                "pseudonymize": [f for f in preset.pseudonymize if f in collected],
                "retain_raw_identifiers": False,
                "deletion_lookup_vault": preset.deletion_lookup_vault,
            },
            "retention": {
                "delete_after_days": preset.delete_after_days,
                "honor_platform_deletions": True,
            },
            "outputs": {"sink": "local_parquet", "path": str(data_path)},
        }
    )
