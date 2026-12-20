"""Simple, honest descriptive analysis of a study's pseudonymized Parquet output.

Everything here is counting: records per day, engagement totals and medians, the most-viewed
items, and link domains, hashtags and keywords that appear on two or more platforms (with the
first time each was seen on each platform). No models, no claims about causes.

Input is the records exactly as written by the pipeline (identifiers already pseudonymized).
Functions are robust to missing fields: a platform without a field simply has no value for it.
Text appears only in `top_items` snippets, for on-screen display; never log it.
"""

# ruff: noqa: RUF001  (Cyrillic stopwords are intentional)
from __future__ import annotations

import re
import statistics
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

Record = Mapping[str, Any]

# Per platform: the record type analysed and how to read it. Unknown platforms fall back to
# generic field names.
PRIMARY_TYPE: dict[str, str] = {
    "telegram": "message",
    "youtube": "video",
    "bluesky": "post",
    "mediacloud": "story",
    "wikimedia_pageviews": "pageviews",
}
TIME_FIELDS = ("date", "published_at", "created_at", "publish_date", "timestamp", "indexed_at")
# Fields read for keywords (short, written text) and for links/hashtags (all text).
KEYWORD_FIELDS = ("title", "text")
LINK_FIELDS = ("title", "text", "description", "url")
ACCOUNT_FIELDS = (
    "channel_username",
    "channel_title",
    "author_handle",
    "media_name",
    "article",
    "author_did",
)
# Engagement metrics, in the order used to rank top items.
ENGAGEMENT_FIELDS = (
    "views",
    "view_count",
    "like_count",
    "forwards",
    "repost_count",
    "comment_count",
    "replies_count",
    "reply_count",
    "quote_count",
)
# Platforms whose "volume" is a sum of a count field, not a number of records.
VOLUME_SUM_FIELD: dict[str, str] = {"wikimedia_pageviews": "views"}

_URL = re.compile(r"https?://[^\s<>\"'()\[\]{}]+", re.I)
_BARE = re.compile(r"(?<![@\w./])(?:www\.)?((?:[a-z0-9-]+\.)+[a-z]{2,})/[^\s<>\"'()\[\]{}]*", re.I)
_HASHTAG = re.compile(r"(?<![\w&#])#(\w[\w-]{1,60})")
_WORD = re.compile(r"[^\W\d_]{4,}")

# English, Russian and Ukrainian function words plus platform boilerplate.
STOPWORDS = frozenset(
    """
    about above after again against also among another around because been before being below
    between both cannot could does doing down during each even every from further have having
    here into itself just like made make many more most much must news only other over said
    says same should since some such than that their them then there these they this those
    through under until upon very want watch were what when where which while will with within
    without would your yours video videos channel subscribe follow full live today latest
    report reports read more https http www com update updates breaking story stories year
    years week weeks first last told still back says said over people time что это как его для
    все она так они уже или был была были быть того тем при если чтобы после также когда
    только может более есть еще можно этого этом этой которые который которая которых где там
    здесь нет них ней него ему них через между будет будут свой своей своих также сегодня году
    года заявил заявила сообщил сообщает время що це як його для все вона так вони вже або був
    була були бути того при якщо щоб після також коли тільки може більш більше який яка які
    якій де там тут немає них неї нього через між буде будуть свій своєї своїх сьогодні році
    року заявив повідомив
    """.split()  # noqa: SIM905
)


# ----------------------------------------------------------------------------- helpers
def as_datetime(value: Any) -> datetime | None:
    """A UTC datetime from a Parquet value (datetime, date or ISO string)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    if isinstance(value, str) and value:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return None


def record_time(rec: Record) -> datetime | None:
    for f in TIME_FIELDS:
        dt = as_datetime(rec.get(f))
        if dt is not None:
            return dt
    return None


def _strings(rec: Record, fields: Sequence[str]) -> list[str]:
    out = []
    for f in fields:
        v = rec.get(f)
        if isinstance(v, str) and v:
            out.append(v)
    return out


def record_text(rec: Record, fields: Sequence[str] = KEYWORD_FIELDS) -> str:
    return "\n".join(_strings(rec, fields))


def account_of(rec: Record) -> str | None:
    for f in ACCOUNT_FIELDS:
        v = rec.get(f)
        if isinstance(v, str) and v:
            return v
    return None


def _num(v: Any) -> float | None:
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    return None


def normalize_domain(host: str) -> str:
    host = host.lower().strip(".")
    for prefix in ("www.", "m.", "amp."):
        if host.startswith(prefix):
            host = host[len(prefix) :]
    return host


def extract_domains(text: str) -> set[str]:
    """Link domains in free text: full URLs and bare 'domain.tld/path' links."""
    found: set[str] = set()
    for m in _URL.finditer(text):
        host = re.sub(r"^https?://", "", m.group(0), flags=re.I).split("/", 1)[0]
        host = host.split("@")[-1].split(":")[0]
        if "." in host:
            found.add(normalize_domain(host))
    stripped = _URL.sub(" ", text)
    for m in _BARE.finditer(stripped):
        found.add(normalize_domain(m.group(1)))
    return {d for d in found if re.fullmatch(r"(?:[a-z0-9-]+\.)+[a-z]{2,}", d)}


def extract_hashtags(text: str) -> set[str]:
    return {m.group(1).lower() for m in _HASHTAG.finditer(text) if not m.group(1).isdigit()}


def extract_keywords(text: str) -> set[str]:
    text = _URL.sub(" ", text)
    return {w for w in (m.group(0).lower() for m in _WORD.finditer(text)) if w not in STOPWORDS}


def record_domains(rec: Record) -> set[str]:
    out = extract_domains(record_text(rec, LINK_FIELDS))
    for f in ("media_url",):
        v = rec.get(f)
        if isinstance(v, str) and v:
            out |= extract_domains(v if "/" in v else v + "/")
    return out


def record_hashtags(rec: Record) -> set[str]:
    tags = extract_hashtags(record_text(rec, LINK_FIELDS))
    listed = rec.get("hashtags")
    if isinstance(listed, (list, tuple)):
        tags |= {str(t).lstrip("#").lower() for t in listed if t}
    return tags


def matches_topic(rec: Record, keywords: Sequence[str]) -> bool:
    if not keywords:
        return False
    text = record_text(rec, LINK_FIELDS).lower()
    tags = rec.get("hashtags")
    if isinstance(tags, (list, tuple)):
        text += " " + " ".join(str(t).lower() for t in tags)
    article = rec.get("article")
    if isinstance(article, str):
        text += " " + article.lower().replace("_", " ")
    return any(k.lower() in text for k in keywords)


def item_url(platform: str, rec: Record) -> str | None:
    """A public link to an item, built only from non-pseudonymized fields."""
    if platform == "telegram":
        ch, mid = rec.get("channel_username"), rec.get("message_id")
        if isinstance(ch, str) and ch and mid is not None:
            return f"https://t.me/{ch.lstrip('@')}/{mid}"
    if platform == "youtube" and rec.get("video_id"):
        return f"https://www.youtube.com/watch?v={rec['video_id']}"
    if platform == "mediacloud" and isinstance(rec.get("url"), str):
        return str(rec["url"])
    return None


# ------------------------------------------------------------------------- results
@dataclass
class Bin:
    start: datetime
    total: float
    on_topic: float


@dataclass
class PlatformSummary:
    platform: str
    record_type: str
    records: int
    on_topic: int
    first: datetime | None
    last: datetime | None
    volume_unit: str  # "records" or e.g. "views"
    daily: dict[str, float]  # ISO date -> volume
    daily_on_topic: dict[str, float]
    bins: list[Bin]
    engagement: dict[str, dict[str, float]]  # metric -> {n, total, median, max}
    accounts: list[dict[str, Any]]  # [{account, records, on_topic, share}]
    top_items: list[dict[str, Any]]
    top_metric: str | None


@dataclass
class Signal:
    """A term seen on two or more platforms."""

    kind: str  # domain | hashtag | keyword
    term: str
    per_platform: dict[str, dict[str, Any]]  # platform -> {count, share, first_seen}
    first_platform: str

    @property
    def n_platforms(self) -> int:
        return len(self.per_platform)

    @property
    def total(self) -> int:
        return sum(int(v["count"]) for v in self.per_platform.values())

    def lag_hours(self, platform: str) -> float:
        first = self.per_platform[self.first_platform]["first_seen"]
        here = self.per_platform[platform]["first_seen"]
        return float(round((here - first).total_seconds() / 3600, 1))


@dataclass
class StudyAnalysis:
    platforms: list[PlatformSummary]
    domains: list[Signal]
    hashtags: list[Signal]
    keywords: list[Signal]
    window_start: date | None = None
    window_end: date | None = None
    bin_hours: int = 24
    topic_keywords: list[str] = field(default_factory=list)

    @property
    def total_records(self) -> int:
        return sum(p.records for p in self.platforms)

    def summary_dict(self) -> dict[str, Any]:
        """Counts only (no text): safe for CLI output and logs."""
        return {
            "records": {p.platform: p.records for p in self.platforms},
            "on_topic": {p.platform: p.on_topic for p in self.platforms},
            "shared_domains": [(s.term, s.n_platforms, s.total) for s in self.domains[:5]],
            "shared_hashtags": [(s.term, s.n_platforms, s.total) for s in self.hashtags[:5]],
        }


# ------------------------------------------------------------------------ analysis
def primary_records(
    platform: str, by_type: Mapping[str, Sequence[Record]]
) -> tuple[str, list[Record]]:
    rtype = PRIMARY_TYPE.get(platform)
    if rtype is None or rtype not in by_type:
        rtype = max(by_type, key=lambda t: len(by_type[t]), default="")
    return rtype, list(by_type.get(rtype, []))


def _volume(platform: str, rec: Record) -> float:
    f = VOLUME_SUM_FIELD.get(platform)
    if f is None:
        return 1.0
    return _num(rec.get(f)) or 0.0


def engagement_summary(records: Sequence[Record]) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {}
    for f in ENGAGEMENT_FIELDS:
        vals = [v for v in (_num(r.get(f)) for r in records) if v is not None]
        if vals:
            out[f] = {
                "n": len(vals),
                "total": sum(vals),
                "median": float(statistics.median(vals)),
                "max": max(vals),
            }
    return out


def _bins(
    platform: str,
    records: Sequence[Record],
    keywords: Sequence[str],
    start: datetime,
    end: datetime,
    hours: int,
) -> list[Bin]:
    step = timedelta(hours=hours)
    n = max(1, int((end - start) / step))
    bins = [Bin(start + i * step, 0.0, 0.0) for i in range(n)]
    for r in records:
        t = record_time(r)
        if t is None or t < start or t >= end:
            continue
        b = bins[min(n - 1, int((t - start) / step))]
        v = _volume(platform, r)
        b.total += v
        if matches_topic(r, keywords):
            b.on_topic += v
    return bins


def _snippet(rec: Record, limit: int = 220) -> str:
    text = " ".join(record_text(rec, ("title", "text")).split())
    if not text:
        text = " ".join(record_text(rec, ("description",)).split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def summarize_platform(
    platform: str,
    by_type: Mapping[str, Sequence[Record]],
    keywords: Sequence[str] = (),
    window: tuple[date, date] | None = None,
    bin_hours: int = 24,
    top_n: int = 5,
) -> PlatformSummary:
    rtype, recs = primary_records(platform, by_type)
    times = [t for t in (record_time(r) for r in recs) if t is not None]
    daily: dict[str, float] = defaultdict(float)
    daily_topic: dict[str, float] = defaultdict(float)
    accounts: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    on_topic = 0
    for r in recs:
        hit = matches_topic(r, keywords)
        on_topic += hit
        t = record_time(r)
        if t is not None:
            day = t.date().isoformat()
            daily[day] += _volume(platform, r)
            if hit:
                daily_topic[day] += _volume(platform, r)
        acct = account_of(r)
        if acct:
            accounts[acct][0] += 1
            accounts[acct][1] += hit
    if window:
        w_start = datetime(window[0].year, window[0].month, window[0].day, tzinfo=UTC)
        w_end = datetime(window[1].year, window[1].month, window[1].day, tzinfo=UTC)
        w_end += timedelta(days=1)
    elif times:
        w_start = min(times).replace(hour=0, minute=0, second=0, microsecond=0)
        w_end = max(times).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    else:
        w_start = w_end = datetime.now(UTC)
    bins = _bins(platform, recs, keywords, w_start, w_end, bin_hours) if recs else []

    eng = engagement_summary(recs)
    metric = next((f for f in ENGAGEMENT_FIELDS if f in eng), None)
    top: list[dict[str, Any]] = []
    if metric and platform not in VOLUME_SUM_FIELD:
        ranked = sorted(recs, key=lambda r: _num(r.get(metric)) or -1, reverse=True)[:top_n]
        for r in ranked:
            top.append(
                {
                    "when": record_time(r),
                    "account": account_of(r),
                    "snippet": _snippet(r),
                    "metrics": {f: r.get(f) for f in ENGAGEMENT_FIELDS if f in eng},
                    "url": item_url(platform, r),
                    "on_topic": matches_topic(r, keywords),
                }
            )
    elif platform in VOLUME_SUM_FIELD:
        totals: dict[str, float] = defaultdict(float)
        for r in recs:
            totals[account_of(r) or "?"] += _volume(platform, r)
        top = [
            {
                "when": None,
                "account": a,
                "snippet": a.split(":", 1)[-1].replace("_", " "),
                "metrics": {VOLUME_SUM_FIELD[platform]: int(v)},
                "url": None,
                "on_topic": True,
            }
            for a, v in sorted(totals.items(), key=lambda kv: -kv[1])[:top_n]
        ]
    acct_rows: list[dict[str, Any]] = [
        {"account": a, "records": n, "on_topic": k, "share": k / n if n else 0.0}
        for a, (n, k) in sorted(accounts.items(), key=lambda kv: -kv[1][0])
    ]
    return PlatformSummary(
        platform=platform,
        record_type=rtype,
        records=len(recs),
        on_topic=on_topic,
        first=min(times) if times else None,
        last=max(times) if times else None,
        volume_unit=VOLUME_SUM_FIELD.get(platform, "records"),
        daily=dict(sorted(daily.items())),
        daily_on_topic=dict(sorted(daily_topic.items())),
        bins=bins,
        engagement=eng,
        accounts=acct_rows,
        top_items=top,
        top_metric=metric,
    )


def shared_signals(
    kind: str,
    data: Mapping[str, Sequence[Record]],
    extract: Any,
    min_platforms: int = 2,
    min_total: int = 2,
    limit: int = 15,
) -> list[Signal]:
    """Terms found on >= min_platforms platforms, with counts and first-seen times."""
    per: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    sizes = {p: len(recs) for p, recs in data.items()}
    for platform, recs in data.items():
        for r in recs:
            t = record_time(r)
            for term in extract(r):
                slot = per[term].setdefault(platform, {"count": 0, "first_seen": None})
                slot["count"] += 1
                if t is not None and (slot["first_seen"] is None or t < slot["first_seen"]):
                    slot["first_seen"] = t
    out: list[Signal] = []
    for term, plats in per.items():
        if len(plats) < min_platforms or sum(v["count"] for v in plats.values()) < min_total:
            continue
        for p, v in plats.items():
            v["share"] = v["count"] / sizes[p] if sizes[p] else 0.0
        dated = {p: v for p, v in plats.items() if v["first_seen"] is not None}
        first = min(dated, key=lambda p: dated[p]["first_seen"]) if dated else next(iter(plats))
        if len(dated) != len(plats):  # keep lag maths well-defined
            continue
        out.append(Signal(kind, term, dict(sorted(plats.items())), first))
    # Rank by breadth, then by the summed share of each platform's records (so a small
    # platform counts as much as a large one), then alphabetically for stable output.
    out.sort(
        key=lambda s: (
            -s.n_platforms,
            -sum(v["share"] for v in s.per_platform.values()),
            s.term,
        )
    )
    return out[:limit]


def analyze(
    records: Mapping[str, Mapping[str, Sequence[Record]]],
    topic_keywords: Sequence[str] = (),
    window: tuple[date, date] | None = None,
    bin_hours: int | None = None,
) -> StudyAnalysis:
    """records: platform -> record type -> rows (as read from the study's Parquet output)."""
    if bin_hours is None:
        days = (window[1] - window[0]).days + 1 if window else 7
        bin_hours = 6 if days <= 4 else 24
    summaries = [
        summarize_platform(p, by_type, topic_keywords, window, bin_hours)
        for p, by_type in records.items()
    ]
    primary = {p: primary_records(p, by_type)[1] for p, by_type in records.items()}
    texty = {p: recs for p, recs in primary.items() if p not in VOLUME_SUM_FIELD}
    return StudyAnalysis(
        platforms=summaries,
        domains=shared_signals("domain", texty, record_domains),
        hashtags=shared_signals("hashtag", texty, record_hashtags),
        keywords=shared_signals(
            "keyword",
            texty,
            lambda r: extract_keywords(record_text(r, KEYWORD_FIELDS)),
            min_total=3,
        ),
        window_start=window[0] if window else None,
        window_end=window[1] if window else None,
        bin_hours=bin_hours,
        topic_keywords=list(topic_keywords),
    )
