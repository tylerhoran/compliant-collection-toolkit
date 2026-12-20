"""Study presets: a research question, real public institutional targets and a short window.

A preset is data. It becomes an ordinary `ProjectSpec` (see `preset_spec`) that goes through the
real compliance check, the assembler and the runtime like any other spec. Nothing here adds
collection logic; the study collects only through catalog collectors.

Targets are official accounts of news organizations, government bodies and public reference
projects, never private individuals. A preset may name its institutional targets
(`named_accounts`), so they stay readable in the data while every other account is
pseudonymized. Each was checked to exist and to have posted within the two weeks before it was
added (see `checked` and `why`).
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
    # Record budget per target per window day (overrides `cap`): each target may collect up to
    # per_day x window_days records. Set it above the busiest target's measured daily rate, so
    # every day of the window is covered; a target that still reaches it is flagged as capped.
    per_day: int | None = None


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
    # Official institutional accounts kept readable (spec privacy.named_accounts), per platform,
    # and why. Only platforms whose rules permit it; everyone else stays pseudonymized.
    named_accounts: dict[str, tuple[str, ...]] = field(default_factory=dict)
    named_justification: str = ""

    @property
    def platforms(self) -> list[str]:
        return [s.platform for s in self.sources]

    def window(self, today: date) -> tuple[date, date]:
        """The last `window_days` full days, ending yesterday (UTC dates)."""
        end = today - timedelta(days=1)
        return end - timedelta(days=self.window_days - 1), end

    def _source(self, platform: str) -> PresetSource | None:
        return next((s for s in self.sources if s.platform == platform), None)

    def cap_for(self, platform: str) -> int:
        """Records for the platform, split evenly across its targets (when no per_day)."""
        src = self._source(platform)
        return src.cap if src and src.cap else self.cap_per_source

    def per_target_cap(self, platform: str) -> int | None:
        """Records per target from the per-day budget, or None if the source has none."""
        src = self._source(platform)
        return src.per_day * self.window_days if src and src.per_day else None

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
    "reply_to_message_id",
    "fwd_from_id",
    "is_forward",
    "fwd_from_kind",
    "fwd_from_source",
    "fwd_from_post_id",
    "fwd_from_date",
    "urls",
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
    "urls",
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
    "urls",
    "quote_uri",
    "quote_author_did",
    "quote_author_handle",
    "reply_parent_author_did",
    "reply_root_author_did",
    "is_repost",
    "reposted_by_did",
    "reposted_by_handle",
    "reposted_at",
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
        "newsroom, over the last 14 full days, every day covered. Only the organizations' own "
        "posts are collected (no comments, no replies from the public)."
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
            # Measured 2026-12-20: 27-28 messages a day per channel; 60 a day leaves headroom.
            per_day=60,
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
            # Measured 2026-12-20: about 3-20 uploads a day per channel; no comments. Costs about
            # 2 quota units per 50 videos (playlistItems.list + videos.list).
            expected_volume={"items_per_target": 300, "children_per_item": 0},
            per_day=40,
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
            # Measured 2026-12-20: 35-50 posts a day each (including thread replies to their own
            # posts and reposts); 120 a day leaves headroom for news peaks.
            per_day=120,
            labels={
                "kyivindependent.com": "The Kyiv Independent",
                "apnews.com": "The Associated Press",
                "france24.com": "France 24",
            },
        ),
    ),
    window_days=14,
    cap_per_source=300,
    topic_keywords=UKRAINE_KEYWORDS,
    pseudonymize=(
        "fwd_from_id",
        "fwd_from_source",
        "uri",
        "author_did",
        "author_handle",
        "quote_uri",
        "quote_author_did",
        "quote_author_handle",
        "reply_parent_author_did",
        "reply_root_author_did",
        "reposted_by_did",
        "reposted_by_handle",
    ),
    # The targets themselves are named, so the study's own accounts are readable wherever they
    # appear (as authors, forward sources, quoted or reposted authors). Every other account,
    # including all individuals, stays a pseudonym code. YouTube is not listed: its rules do not
    # permit naming, and video records already show the uploading channel.
    named_accounts={
        "telegram": ("@KyivIndependent_official", "@bbcrussian", "@dwglavnoe"),
        "bluesky": ("kyivindependent.com", "apnews.com", "france24.com"),
    },
    named_justification=(
        "These are the official public accounts of news organizations (The Kyiv Independent, "
        "BBC News Russian, DW, The Associated Press, France 24). The unit of analysis is the "
        "outlet, so the outlets must be identifiable; no individual is named."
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

_RU_STATE_CHANNELS: dict[str, str] = {
    "@MID_Russia": "Russian Foreign Ministry (Russian)",
    "@MFARussia": "Russian Foreign Ministry (English)",
    "@russiaun": "Russian Mission to the UN, New York",
    "@RussiaGeneva": "Russian Mission in Geneva",
    "@RusEmbUS": "Russian Embassy in the USA",
    "@RusEmbUK": "Russian Embassy in the UK",
    "@amrusbel": "Russian Embassy in Belgium",
    "@RusEmbassyMinsk": "Russian Embassy in Belarus",
    "@mod_russia": "Russian Ministry of Defence",
    "@government_rus": "Government of Russia",
}
_UA_STATE_CHANNELS: dict[str, str] = {
    "@GeneralStaffZSU": "General Staff of the Armed Forces of Ukraine",
    "@SBUkr": "Security Service of Ukraine",
    "@spravdi": "Centre for Strategic Communications (Ukraine)",
    "@Koord_shtab": "Coordination HQ for the Treatment of POWs (Ukraine)",
}

STATE_AMPLIFICATION = StudyPreset(
    key="state_amplification",
    title="How Russian state channels amplify one another on Telegram",
    research_question=(
        "How do official Russian state channels amplify one another on Telegram, and how does "
        "that compare with official Ukrainian government channels?"
    ),
    summary=(
        "Official Telegram channels of the Russian Foreign Ministry, six of its embassies and "
        "missions, the Ministry of Defence and the Government, next to four official Ukrainian "
        "government channels, over the last 7 full days, every day covered. Forwarded messages "
        "show who amplifies whom. Sources outside this list, including officials' personal "
        "channels, stay pseudonymized codes."
    ),
    sources=(
        PresetSource(
            platform="telegram",
            targets={"channels": [*_RU_STATE_CHANNELS, *_UA_STATE_CHANNELS]},
            fields={"message": _TELEGRAM_FIELDS},
            why=(
                "Public broadcast channels of government bodies only: no state-media newsrooms, "
                "no individuals, no anonymous channels. Checked 2026-12-20 on each channel's 100 "
                "latest messages: the Foreign Ministry's Russian channel forwards 91% (mostly "
                "from embassies), the missions and embassies 26-86% (mostly from the ministry), "
                "the Ukrainian channels 0-13%. State news agencies (TASS, RIA Novosti) were "
                "checked too and forwarded nothing, so they are left out."
            ),
            labels={**_RU_STATE_CHANNELS, **_UA_STATE_CHANNELS},
            # Measured 2026-12-20: 3-75 messages a day per channel (the Foreign Ministry's
            # Russian channel is the busiest); 150 a day leaves headroom.
            per_day=150,
        ),
    ),
    window_days=7,
    cap_per_source=2000,
    topic_keywords=UKRAINE_KEYWORDS,
    pseudonymize=("fwd_from_id", "fwd_from_source"),
    # The listed channels are readable wherever they appear as forward sources; every other
    # source (other channels, officials' personal channels, users, groups, hidden senders)
    # stays a pseudonym code.
    named_accounts={"telegram": (*_RU_STATE_CHANNELS, *_UA_STATE_CHANNELS)},
    named_justification=(
        "These are the official public broadcast channels of government bodies: the Russian "
        "Foreign Ministry and its diplomatic missions, the Russian Ministry of Defence and "
        "Government, and Ukraine's General Staff, Security Service, Centre for Strategic "
        "Communications and POW Coordination HQ. The unit of analysis is the institution, so "
        "the institutions must be identifiable; no individual is named, and channels of "
        "individual officials stay pseudonymized."
    ),
    delete_after_days=90,
    intended_uses=("descriptive_analysis", "network_analysis"),
    checked="2026-12-20",
)

PRESETS: dict[str, StudyPreset] = {
    p.key: p for p in (UKRAINE_NEWS, UKRAINE_ATTENTION, STATE_AMPLIFICATION)
}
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
                **(
                    {
                        "named_accounts": {
                            "justification": preset.named_justification,
                            "accounts": {p: list(v) for p, v in preset.named_accounts.items()},
                        }
                    }
                    if preset.named_accounts
                    else {}
                ),
            },
            "retention": {
                "delete_after_days": preset.delete_after_days,
                "honor_platform_deletions": True,
            },
            "outputs": {"sink": "local_parquet", "path": str(data_path)},
        }
    )
