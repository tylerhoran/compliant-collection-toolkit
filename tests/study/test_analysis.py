from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from cct.study.analysis import (
    analyze,
    as_datetime,
    engagement_summary,
    extract_domains,
    extract_hashtags,
    extract_keywords,
    item_url,
    matches_topic,
    record_domains,
    shared_signals,
)

KW = ("ukrain", "україн", "kyiv")


def _tg(i: int, ts: str, text: str, **kw: Any) -> dict[str, Any]:
    return {"message_id": i, "channel_username": "news_a", "date": ts, "text": text, **kw}


def _bs(ts: str, text: str, **kw: Any) -> dict[str, Any]:
    return {"author_handle": "p_abc", "created_at": ts, "text": text, **kw}


def test_domain_extraction_handles_urls_and_bare_links() -> None:
    text = "See https://www.Reuters.com/world/x?a=1 and apnews.com/article/abc, mail a@b.org"
    assert extract_domains(text) == {"reuters.com", "apnews.com"}
    assert extract_domains("U.S. officials said") == set()
    assert record_domains({"url": "https://m.bbc.co.uk/news/1"}) == {"bbc.co.uk"}


def test_hashtags_and_keywords() -> None:
    assert extract_hashtags("#Ukraine #Україна #2026 a#b") == {"ukraine", "україна"}
    kws = extract_keywords("The Ukraine talks continue in Kyiv https://x.org/zzzz")
    assert {"ukraine", "talks", "continue", "kyiv"} <= kws
    assert "the" not in kws and "zzzz" not in kws


def test_topic_matching_is_case_insensitive_and_multilingual() -> None:
    assert matches_topic({"text": "Удар по Україні"}, KW)
    assert matches_topic({"title": "KYIV live"}, KW)
    assert matches_topic({"hashtags": ["UkraineWar"]}, KW)
    assert not matches_topic({"text": "markets"}, KW)
    assert not matches_topic({"text": "Ukraine"}, ())


def test_timestamps_from_parquet_values() -> None:
    assert as_datetime("2026-12-17T10:00:00Z") == datetime(2026, 12, 17, 10, tzinfo=UTC)
    assert as_datetime(date(2026, 12, 17)) == datetime(2026, 12, 17, tzinfo=UTC)
    assert as_datetime(datetime(2026, 12, 17, 10)).tzinfo is UTC
    assert as_datetime("not a date") is None and as_datetime(None) is None


def test_engagement_ignores_missing_values() -> None:
    eng = engagement_summary([{"views": 10}, {"views": None}, {"views": 30, "forwards": 2}, {}])
    assert eng["views"] == {"n": 2, "total": 40.0, "median": 20.0, "max": 30.0}
    assert eng["forwards"]["n"] == 1
    assert "like_count" not in eng


def test_item_urls_use_only_public_non_pseudonymized_fields() -> None:
    assert item_url("telegram", {"channel_username": "news_a", "message_id": 5}) == (
        "https://t.me/news_a/5"
    )
    assert item_url("youtube", {"video_id": "abc"}) == "https://www.youtube.com/watch?v=abc"
    assert item_url("bluesky", {"uri": "p_123"}) is None


def test_shared_signals_need_two_platforms_and_record_first_seen() -> None:
    data = {
        "telegram": [
            _tg(1, "2026-12-17T01:00:00Z", "Ukraine news apnews.com/a #Kyiv"),
            _tg(2, "2026-12-18T01:00:00Z", "only here telegramonly.org/x"),
        ],
        "bluesky": [
            _bs("2026-12-17T05:30:00Z", "apnews.com/b about Ukraine", hashtags=["kyiv"]),
        ],
    }
    doms = shared_signals("domain", data, record_domains, min_total=1)
    assert [s.term for s in doms] == ["apnews.com"]
    s = doms[0]
    assert s.n_platforms == 2 and s.total == 2 and s.first_platform == "telegram"
    assert s.lag_hours("bluesky") == 4.5


def test_analyze_end_to_end_on_synthetic_records() -> None:
    recs = {
        "telegram": {
            "message": [
                _tg(1, "2026-12-17T01:00:00Z", "Ukraine: strikes on Kyiv", views=100),
                _tg(2, "2026-12-17T09:00:00Z", "Markets close", views=300),
                _tg(3, "2026-12-19T23:00:00Z", "Удар по Україні", views=50),
                _tg(4, None, "no date at all", views=None),  # type: ignore[arg-type]
            ]
        },
        "bluesky": {
            "post": [
                _bs("2026-12-18T12:00:00Z", "Ukraine talks", like_count=7),
                _bs("2026-12-18T13:00:00Z", "More on Ukraine", like_count=3),
            ]
        },
        "wikimedia_pageviews": {
            "pageviews": [
                {"article": "en.wikipedia:Kyiv", "date": date(2026, 12, 17), "views": 1000},
                {"article": "en.wikipedia:Kyiv", "date": date(2026, 12, 18), "views": 500},
            ]
        },
    }
    a = analyze(recs, KW, (date(2026, 12, 17), date(2026, 12, 19)))
    assert a.bin_hours == 6 and a.total_records == 8
    tg = next(p for p in a.platforms if p.platform == "telegram")
    assert tg.records == 4 and tg.on_topic == 2
    assert tg.daily == {"2026-12-17": 2, "2026-12-19": 1}
    assert len(tg.bins) == 12 and sum(b.total for b in tg.bins) == 3
    assert tg.top_metric == "views" and tg.top_items[0]["metrics"]["views"] == 300
    assert tg.top_items[0]["url"] == "https://t.me/news_a/2"
    wiki = next(p for p in a.platforms if p.platform == "wikimedia_pageviews")
    assert wiki.volume_unit == "views" and wiki.daily["2026-12-17"] == 1000
    assert wiki.top_items[0]["metrics"] == {"views": 1500}
    # Page views carry no text, so they never enter cross-platform text signals.
    assert all("wikimedia_pageviews" not in s.per_platform for s in a.keywords)
    assert [s.term for s in a.keywords] == ["ukraine"]
    summary = a.summary_dict()
    assert summary["records"]["telegram"] == 4
    assert "Markets" not in str(summary)  # counts only, never text


def test_analyze_empty_input() -> None:
    a = analyze({}, KW)
    assert a.platforms == [] and a.domains == [] and a.total_records == 0


# ------------------------------------------------- links, forwards, quotes, reposts
CODE = "p_" + "a" * 32
CODE2 = "p_" + "b" * 32


def test_domains_come_from_urls_field_when_present() -> None:
    rec = {"text": "mentions other.org/x in text", "urls": ["https://www.news.org/a?id=1"]}
    assert record_domains(rec) == {"news.org"}
    assert record_domains({"text": "see other.org/x"}) == {"other.org"}  # no urls field
    assert record_domains({"text": "x", "urls": None}) == set()


def test_url_spread_first_seen_and_boilerplate() -> None:
    from cct.study.analysis import url_spread

    story = "https://www.news.org/story/"
    tg = [_tg(1, "2026-12-17T10:00:00Z", "a", urls=[story])]
    # A link the YouTube channel puts under every video is boilerplate, not spread.
    yt = [
        {
            "channel_title": "BBC",
            "published_at": f"2026-12-17T1{i}:00:00Z",
            "urls": ["https://bbc.com/subscribe"] + (["http://news.org/story"] if i == 2 else []),
        }
        for i in range(4)
    ]
    bs = [_bs("2026-12-17T09:00:00Z", "b", urls=["https://bbc.com/subscribe"])]
    spread, boiler = url_spread({"telegram": tg, "youtube": yt, "bluesky": bs})
    assert [s.term for s in spread] == ["news.org/story"]
    s = spread[0]
    assert set(s.per_platform) == {"telegram", "youtube"} and s.first_platform == "telegram"
    assert s.lag_hours("youtube") == 2.0
    assert boiler == 1


def test_forward_network_named_coded_and_study_targets() -> None:
    from cct.study.analysis import forward_network

    msgs = [
        _tg(1, "2026-12-17T10:00:00Z", "x", channel_id=1, is_forward=True, fwd_from_kind="channel",
            fwd_from_source="@News_B"),
        _tg(2, "2026-12-17T11:00:00Z", "x", channel_id=1, is_forward=True, fwd_from_kind="channel",
            fwd_from_source="@outside_named"),
        _tg(3, "2026-12-17T12:00:00Z", "x", channel_id=1, is_forward=True, fwd_from_kind="user",
            fwd_from_source=CODE),
        _tg(4, "2026-12-17T13:00:00Z", "x", channel_id=1, is_forward=False),
        {"message_id": 5, "channel_username": "news_b", "channel_id": 2, "is_forward": True,
         "fwd_from_kind": "hidden", "fwd_from_source": CODE2, "date": "2026-12-17T10:00:00Z"},
    ]  # fmt: skip
    net = forward_network(msgs)
    assert net is not None and net.total_forwards == 4 and net.edges == 4
    assert net.by_kind == {"channel": 2, "hidden": 1, "user": 1}
    a = next(c for c in net.channels if c.channel == "news_a")
    assert (a.messages, a.forwards, a.distinct_sources) == (4, 3, 3)
    assert (a.from_study_targets, a.from_outside_named, a.from_outside_coded) == (1, 1, 1)
    # Busiest forwarders first.
    assert [c.channel for c in net.channels] == ["news_a", "news_b"]
    assert (net.from_study_targets, net.from_outside_named, net.from_outside_coded) == (1, 1, 2)
    src = {s.source: s for s in a.sources}
    assert src["@News_B"].study_target and src["@News_B"].named
    assert not src[CODE].named and not src[CODE].study_target
    assert forward_network([_tg(1, "2026-12-17T10:00:00Z", "x")]) is None  # old schema


def test_bluesky_quotes_and_reposts_counts() -> None:
    from cct.study.analysis import bluesky_sharing

    posts = [
        _bs("2026-12-17T10:00:00Z", "a", author_handle="apnews.com", author_did="did:plc:ap",
            quote_uri="at://x", quote_author_did="did:plc:ap", quote_author_handle="apnews.com",
            is_repost=False),
        _bs("2026-12-17T11:00:00Z", "b", author_handle="apnews.com", author_did="did:plc:ap",
            quote_uri="at://y", quote_author_did=CODE, quote_author_handle=CODE2, is_repost=False),
        _bs("2026-12-17T12:00:00Z", "c", author_handle=CODE2, author_did=CODE, is_repost=True,
            reposted_by_handle="apnews.com", reposted_by_did="did:plc:ap"),
    ]  # fmt: skip
    sh = bluesky_sharing(posts)
    assert sh is not None
    assert (sh.posts, sh.quotes, sh.self_quotes, sh.reposts, sh.self_reposts) == (2, 2, 1, 1, 0)
    assert sh.quoted_authors[0] == {"account": "apnews.com", "count": 1, "named": True} or (
        {"account": CODE2, "count": 1, "named": False} in sh.quoted_authors
    )
    assert sh.reposted_authors == [{"account": CODE2, "count": 1, "named": False}]
    assert sh.by_account[0] == {
        "account": "apnews.com", "posts": 2, "quotes": 2, "reposts": 1, "named": True
    }  # fmt: skip


def test_reposts_are_not_counted_as_own_posts() -> None:
    data = {
        "bluesky": {
            "post": [
                _bs("2026-12-17T10:00:00Z", "own", is_repost=False),
                _bs("2026-12-17T11:00:00Z", "someone else's", is_repost=True),
            ]
        }
    }
    res = analyze(data, KW, (date(2026, 12, 17), date(2026, 12, 19)))
    assert res.platforms[0].records == 1
    assert res.bluesky_sharing is not None and res.bluesky_sharing.reposts == 1
