"""Link normalization shared by the collectors."""

from __future__ import annotations

from cct.collectors.base import normalize_url, unique_urls, urls_in_text


def test_normalize_url() -> None:
    assert normalize_url("example.com/a?utm_source=x&id=2#f") == "http://example.com/a?id=2"
    assert normalize_url("HTTPS://WWW.BBC.co.uk:443/news/") == "https://www.bbc.co.uk/news/"
    # Sharer identifiers are dropped.
    assert normalize_url("https://youtu.be/abc?si=XYZ") == "https://youtu.be/abc"
    assert normalize_url("https://x.com/a/status/1?s=20&t=abc") == "https://x.com/a/status/1"
    assert normalize_url("https://example.org/search?s=term") == "https://example.org/search?s=term"
    assert normalize_url("https://t.me/foo).") == "https://t.me/foo"
    for bad in ("mailto:a@b.c", "nodot", "ftp://example.com/x", ""):
        assert normalize_url(bad) is None


def test_unique_urls_and_text() -> None:
    assert unique_urls(["a.com/x", "http://a.com/x", None]) == ["http://a.com/x"]
    assert unique_urls([]) is None
    assert urls_in_text("see https://a.org/x, and b.org/y") == ["https://a.org/x,"]
