"""Per-platform mapping of Zeeschuimer items to cct records.

Ported from the `map_item` functions of 4CAT's data sources (datasources/*/search_*.py),
which consume the same Zeeschuimer item payloads. Differences from 4CAT, all deliberate:

- Only fields listed in the collector schema are produced. Media URLs (images, videos,
  thumbnails, audio), profile pictures/avatars/banners, emails, author bios, and precise
  coordinates are never read into a record.
- Permalinks that embed a username (e.g. x.com/<handle>/status/<id>) are not produced, so
  pseudonymizing the author field is not undone by a URL; the item ID is kept instead.
- Timestamps are interpreted as UTC (4CAT sometimes uses the server's local time).
- Tracking/session tokens in URLs (e.g. Xiaohongshu `xsec_token`) are dropped.

Each mapper receives the item's `data` payload and the Zeeschuimer envelope (`meta`: every
top-level field except `data`), and returns a dict with the schema fields. `created_at` is an
ISO 8601 UTC string or None (None makes the base collector record a missing-timestamp gap).
Mappers raise UnmappableItem for items that are recognised but deliberately not imported
(ads, live streams, tile stubs); any other exception is treated as an unmappable item too.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, urlparse

from cct.collectors.base import iso, parse_ts

Mapper = Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]]


class UnmappableItem(Exception):
    """A recognised item that is deliberately not imported (e.g. an ad or a live stream)."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail


# --------------------------------------------------------------------------- helpers

_HASHTAG = re.compile(r"#([^\s!@#$%ˆ&*()_+{}:\"|<>?\[\];'\,./`~'‘’]+)")  # noqa: RUF001 (4CAT)
_XHS_HASHTAG = re.compile(r"#([^\s!@#$%^&*()_+{}:\"|<>?\[\];'\,./`~]+)")
_TAG_RE = re.compile(r"<[^>]+>")


def _str(v: Any) -> str | None:
    if v is None or v == "":
        return None
    return str(v)


def _int(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    if isinstance(v, str) and re.fullmatch(r"-?\d+", v.strip()):
        return int(v.strip())
    return None


def _bool(v: Any) -> bool | None:
    return None if v is None else bool(v)


def _list(values: Iterable[Any]) -> list[str]:
    return [str(v) for v in values if v not in (None, "")]


def _unix(v: Any, per_second: int = 1) -> str | None:
    """ISO UTC from a unix timestamp in seconds (or ms with per_second=1000)."""
    if isinstance(v, bool):
        return None
    if isinstance(v, str) and re.fullmatch(r"\d+(\.\d+)?", v.strip()):
        v = float(v)
    if not isinstance(v, int | float):
        return None
    return iso(datetime.fromtimestamp(v / per_second, tz=UTC))


def _strptime(v: Any, fmt: str) -> str | None:
    if not isinstance(v, str):
        return None
    try:
        dt = datetime.strptime(v, fmt)
    except ValueError:
        return None
    return iso(dt)


def _isots(v: Any) -> str | None:
    if not isinstance(v, str):
        return None
    try:
        return iso(parse_ts(v))
    except ValueError:
        return None


def strip_tags(html: str | None) -> str | None:
    if html is None:
        return None
    return _TAG_RE.sub("", html).strip()


def _d(v: Any) -> dict[str, Any]:
    return v if isinstance(v, dict) else {}


# --------------------------------------------------------------------------- Instagram

_IG_PHOTO, _IG_VIDEO, _IG_CAROUSEL = 1, 2, 8


def _ig_pk_timestamp(pk: Any) -> str | None:
    """Instagram media pks embed the publication time (4CAT extract_timestamp)."""
    n = _int(pk)
    if n is None:
        return None
    return _unix(round(1314220021 + (n >> (64 - 41)) / 1000))


def _ig_author(node: dict[str, Any]) -> dict[str, Any]:
    user = _d(node.get("user"))
    owner = _d(node.get("owner"))
    if user.get("username") and owner.get("username") and user["username"] != owner["username"]:
        raise UnmappableItem("inconsistent_author", "different user and owner")
    author = dict(owner)
    author.update({k: v for k, v in user.items() if v is not None})
    return author


def _ig_author_id(node: dict[str, Any], author: dict[str, Any]) -> str | None:
    aid = author.get("id") or author.get("pk")
    if aid:
        return str(aid)
    item_id = node.get("id")
    if isinstance(item_id, str) and "_" in item_id:
        return item_id.split("_")[1]
    return None


def _ig_caption(node: dict[str, Any]) -> str | None:
    cap = node.get("caption")
    if not cap:
        return None if "caption" not in node else ""
    return str(cap.get("text", "")) if isinstance(cap, dict) else None


def _ig_location(node: dict[str, Any]) -> tuple[str | None, str | None]:
    loc = _d(node.get("location"))
    return _str(loc.get("pk")), _str(loc.get("name"))


def _ig_play_count(node: dict[str, Any]) -> int | None:
    if node.get("view_count") is not None:
        return _int(node["view_count"])
    return _int(node.get("play_count"))


def map_instagram(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    link = d.get("link") or ""
    if d.get("product_type") == "ad" or (
        isinstance(link, str) and link.startswith("https://www.facebook.com/ads/ig_redirect")
    ):
        raise UnmappableItem("ad_item", "item appears to be an Instagram ad")
    typename = d.get("__typename") or ""
    author = _ig_author(d)
    base: dict[str, Any] = {
        "author_id": _ig_author_id(d, author),
        "author_username": _str(author.get("username")),
        "author_fullname": _str(author.get("full_name")),
        "author_verified": _bool(author.get("is_verified")),
        "is_partial": bool(d.get("_zs_partial", False)),
    }
    if "polaris" in typename.lower():
        code = d["code"]
        caption = _ig_caption(d)
        type_map = {"XIGPolarisPhotoMedia": "photo", "XIGPolarisVideoMedia": "video"}
        rec = {
            "post_id": code,
            "created_at": _ig_pk_timestamp(d.get("pk")),
            "caption": caption,
            "media_type": type_map.get(typename, "unknown"),
            "num_media": len(d.get("carousel_media") or [])
            if typename == "XIGPolarisCarouselMedia"
            else 1,
            "play_count": _int(d.get("play_count")),
            "likes_hidden": None,
            "like_count": None,
            "comment_count": None,
            "coauthor_ids": None,
            "coauthor_usernames": None,
            "coauthor_fullnames": None,
            "usertags": None,
            "location_id": None,
            "location_name": None,
        }
    elif typename.startswith("Graph"):
        code = d["shortcode"]
        try:
            caption = d["edge_media_to_caption"]["edges"][0]["node"]["text"]
        except (IndexError, KeyError, TypeError):
            caption = None
        if typename == "GraphSidecar":
            children = d["edge_sidecar_to_children"]["edges"]
            kinds = {c["node"]["__typename"] for c in children}
            type_map = {"GraphImage": "photo", "GraphVideo": "video"}
            media_type = "mixed" if len(kinds) > 1 else type_map.get(kinds.pop(), "unknown")
            num_media = len(children)
        else:
            media_type = {"GraphVideo": "video", "GraphImage": "photo"}.get(typename, "unknown")
            num_media = 1
        no_likes = bool(d.get("like_and_view_counts_disabled"))
        loc_id, loc_name = _ig_location(d)
        rec = {
            "post_id": code,
            "created_at": _unix(d.get("taken_at_timestamp")),
            "caption": caption,
            "media_type": media_type,
            "num_media": num_media,
            "play_count": _ig_play_count(d),
            "likes_hidden": no_likes,
            "like_count": None
            if no_likes
            else _int(_d(d.get("edge_media_preview_like")).get("count")),
            "comment_count": _int(_d(d.get("edge_media_preview_comment")).get("count")),
            "coauthor_ids": None,
            "coauthor_usernames": None,
            "coauthor_fullnames": None,
            "usertags": _list(
                t["node"]["user"]["username"]
                for t in _d(d.get("edge_media_to_tagged_user")).get("edges") or []
            ),
            "location_id": loc_id,
            "location_name": loc_name,
        }
    else:
        code = d.get("code")
        if not code:
            raise UnmappableItem("no_post_code", "no post code to identify the post by")
        caption = _ig_caption(d)
        carousel = d.get("carousel_media") or []
        if d.get("media_type") == _IG_CAROUSEL:
            num_media = len(carousel) or _int(d.get("carousel_media_count")) or 1
        else:
            num_media = 1
        type_map2 = {_IG_PHOTO: "photo", _IG_VIDEO: "video"}
        kinds2 = {type_map2.get(m.get("media_type"), "unknown") for m in (carousel or [d])}
        media_type = "mixed" if len(kinds2) > 1 else kinds2.pop()
        if d.get("comment_count") is not None:
            comments = _int(d["comment_count"])
        elif isinstance(d.get("comments"), list):
            comments = len(d["comments"])
        else:
            comments = None
        coauthors = [_d(c) for c in d.get("coauthor_producers") or []]
        no_likes = bool(d.get("like_and_view_counts_disabled"))
        loc_id, loc_name = _ig_location(d)
        usertags = _list(
            t["user"]["username"]
            for t in _d(d.get("usertags")).get("in") or []
            if isinstance(t.get("user"), dict) and t["user"].get("username")
        )
        created = _unix(d.get("taken_at")) if d.get("taken_at") else _ig_pk_timestamp(d.get("pk"))
        rec = {
            "post_id": code,
            "created_at": created,
            "caption": caption,
            "media_type": media_type,
            "num_media": num_media,
            "play_count": _ig_play_count(d),
            "likes_hidden": no_likes,
            "like_count": None if no_likes else _int(d.get("like_count")),
            "comment_count": comments,
            "coauthor_ids": _list(c.get("id") for c in coauthors),
            "coauthor_usernames": _list(c.get("username") for c in coauthors),
            "coauthor_fullnames": _list(c.get("full_name") for c in coauthors),
            "usertags": usertags,
            "location_id": loc_id,
            "location_name": loc_name,
        }
    rec.update(base)
    rec["url"] = f"https://www.instagram.com/p/{rec['post_id']}"
    rec["hashtags"] = _HASHTAG.findall(rec["caption"]) if rec["caption"] else []
    return rec


# --------------------------------------------------------------------------- TikTok


def map_tiktok(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    author = d.get("author")
    if isinstance(author, dict):
        username, nickname, author_id = author.get("uniqueId"), author.get("nickname"), None
        author_id = author.get("id")
    elif author:
        username, nickname, author_id = author, d.get("nickname"), d.get("authorId")
    else:
        username = nickname = author_id = None
    stats = _d(d.get("stats"))
    astats = _d(d.get("authorStats"))
    music = _d(d.get("music"))
    duet = _d(d.get("duetInfo"))
    aigc = _int(d.get("aigcLabelType"))
    mod_aigc = _int(d.get("moderationAigcLabelType"))
    if aigc == 1:
        ai_label = "Creator labeled as AI-generated"
    elif aigc == 2 or mod_aigc == 1:
        ai_label = "Contains AI-generated media"
    else:
        ai_label = None
    labels = d.get("diversificationLabels")
    return {
        "video_id": str(d["id"]),
        "created_at": _unix(int(d["createTime"])),
        "description": d.get("desc"),
        "author_id": _str(author_id),
        "author_username": _str(username),
        "author_nickname": _str(nickname),
        "author_followers": _int(astats.get("followerCount")),
        "author_likes": _int(astats.get("diggCount")),
        "author_videos": _int(astats.get("videoCount")),
        "stickers": "\n".join(" ".join(s["stickerText"]) for s in d.get("stickersOnItem") or [])
        or None,
        "is_image_post": bool(d.get("imagePost")),
        "is_duet": bool(duet) and duet.get("duetFromId") != "0",
        "is_ad": bool(d.get("isAd", False)),
        "is_paid_partnership": bool(d.get("adAuthorization")),
        "is_sensitive": d.get("maskType") == 3,
        "is_photosensitive": d.get("maskType") == 4,
        "ai_label": ai_label,
        "music_id": _str(music.get("id")),
        "music_title": _str(music.get("title")),
        "music_author": _str(music.get("authorName")),
        "like_count": _int(stats.get("diggCount")),
        "comment_count": _int(stats.get("commentCount")),
        "share_count": _int(stats.get("shareCount")),
        "play_count": _int(stats.get("playCount")),
        "hashtags": _list(e.get("hashtagName") for e in d.get("textExtra") or []),
        "challenges": _list(c.get("title") for c in d.get("challenges") or []),
        "diversification_labels": _list(labels) if isinstance(labels, list) else [],
        "location_created": _str(d.get("locationCreated")),
        "effects": _list(e.get("name") for e in d.get("effectStickers") or []),
        "warnings": _list(w.get("text") for w in d.get("warnInfo") or []),
    }


def map_tiktok_comment(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    user = _d(d.get("user"))
    reply_id = str(d.get("reply_id", "0"))
    return {
        "comment_id": str(d["cid"]),
        "video_id": str(d["aweme_id"]),
        "parent_comment_id": None if reply_id == "0" else reply_id,
        "created_at": _unix(d["create_time"]),
        "text": d.get("text"),
        "author_id": _str(user.get("uid")),
        "author_username": _str(user.get("unique_id")),
        "author_nickname": _str(user.get("nickname")),
        "like_count": _int(d.get("digg_count")),
        "reply_count": _int(d.get("reply_comment_total", 0)),
        "is_liked_by_video_author": bool(d.get("author_pin")),
        "is_sticky": bool(d.get("stick_position")),
        "is_reply": reply_id != "0",
        "language": _str(d.get("comment_language")),
    }


# --------------------------------------------------------------------------- Threads


def map_threads(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    user = _d(d.get("user"))
    app = _d(d.get("text_post_app_info"))
    caption = d["caption"]["text"] if d.get("caption") else ""
    link_url = None
    preview = _d(app.get("link_preview_attachment"))
    if preview.get("url"):
        link_url = preview["url"]
        target = parse_qs(urlparse(link_url).query).get("u")
        if target:
            link_url = target.pop()
    return {
        "post_id": d["code"],
        "created_at": _unix(d["taken_at"]),
        "text": caption,
        "author_id": _str(user.get("pk") or user.get("id")),
        "author_username": _str(user.get("username")),
        "author_verified": bool(user.get("is_verified")),
        "is_paid_partnership": bool(d.get("is_paid_partnership")),
        "like_count": _int(d.get("like_count")),
        "repost_count": _int(app.get("repost_count")),
        "reply_count": _int(app.get("direct_reply_count")),
        "quote_count": _int(app.get("quote_count")),
        "hashtags": _HASHTAG.findall(caption) if caption else [],
        "link_url": link_url,
    }


# --------------------------------------------------------------------------- LinkedIn

_LI_PERIODS = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 7 * 86400,
    "mo": 30.4375 * 86400,
    "mnd": 30.4375 * 86400,
    "yr": 365.25 * 86400,
    "j": 365.25 * 86400,
}


def linkedin_time_ago(time_ago: str) -> float | None:
    """Seconds represented by LinkedIn's relative label ('18h', '3mo'); None if unknown.

    4CAT treats an unknown label as 0 seconds (i.e. the capture time); we return None so the
    record gets a missing-timestamp gap rather than a fabricated date.
    """
    part = time_ago.split("•")[0]
    numbers = re.sub(r"[^0-9]", "", part).strip()
    letters = re.sub(r"[0-9]", "", part).strip()
    if not numbers or letters not in _LI_PERIODS:
        return None
    return _LI_PERIODS[letters] * int(numbers)


def map_linkedin(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    actor = d.get("actor")
    if not actor:
        raise UnmappableItem("not_a_post", "LinkedIn item without an actor")
    time_ago = actor["subDescription"]["text"] if actor.get("subDescription") else ""
    collected_ms = meta.get("timestamp_collected")
    offset = linkedin_time_ago(time_ago)
    created = (
        _unix(int(collected_ms / 1000 - offset))
        if isinstance(collected_ms, int | float) and offset is not None
        else None
    )
    meta_urn = _d(d.get("updateMetadata")).get("urn") or d.get("preDashEntityUrn") or ""
    urn = "urn:li:activity:" + meta_urn.split("urn:li:activity:")[1].split(",")[0].split(")")[0]
    post_id = urn.split(":").pop()

    target = actor["navigationContext"]["actionTarget"]
    name_attrs = actor["name"].get("attributes") or [{}]
    is_company = "*miniCompany" in name_attrs[0] or "/company/" in target

    commentary = d.get("commentary")
    text = _d(commentary).get("text") or {}
    hashtags: list[str] = []
    mentions: list[str] = []
    mention_names: list[str] = []
    if commentary and "attributes" in text:
        for tag in text.get("attributes") or []:
            if tag.get("type") == "HASHTAG":
                hashtags.append(tag["trackingUrn"].split(":").pop())
            elif tag.get("type") == "PROFILE_MENTION":
                m = tag["*miniProfile"]
                mentions.append(m["publicIdentifier"])
                mention_names.append(" ".join([m.get("firstName", ""), m.get("lastName", "")]))
            elif tag.get("type") == "COMPANY_NAME":
                m = tag["*miniCompany"]
                mentions.append(m["universalName"])
                mention_names.append(m.get("name", ""))
    elif commentary and "attributesV2" in text:
        hashtags = [
            t["detailData"]["*hashtag"]["trackingUrn"].split(":").pop()
            for t in text.get("attributesV2") or []
            if "*hashtag" in t.get("detailData", {})
        ]

    social = d["*socialDetail"]
    metrics: dict[str, int | None] = {
        f"reaction_{k}": None
        for k in ("like", "empathy", "praise", "entertainment", "appreciation", "interest")
    }
    if "*totalSocialActivityCounts" in social:
        counts = social["*totalSocialActivityCounts"]
        metrics.update(
            comment_count=_int(counts.get("numComments")),
            share_count=_int(counts.get("numShares")),
            reaction_count=_int(counts.get("numLikes")),
        )
        for k in ("like", "empathy", "praise", "entertainment", "appreciation", "interest"):
            metrics[f"reaction_{k}"] = 0
        for rt in counts.get("reactionTypeCounts") or []:
            key = "reaction_" + str(rt["reactionType"]).lower()
            if key in metrics:
                metrics[key] = _int(rt.get("count"))
    else:
        metrics.update(
            comment_count=_int(social["comments"]["paging"]["total"]),
            share_count=_int(social.get("totalShares")),
            reaction_count=_int(social["likes"]["paging"]["total"]),
        )

    content = _d(d.get("content"))
    link_url = None
    if content.get("navigationContext"):
        link_url = content["navigationContext"].get("actionTarget")
    elif "navigationContext" in _d(content.get("articleComponent")):
        link_url = content["articleComponent"]["navigationContext"].get("actionTarget")

    return {
        "post_id": post_id,
        "post_url": "https://www.linkedin.com/feed/update/" + urn,
        "created_at": created,
        "created_at_label": time_ago.split("•")[0].strip() or None,
        "text": text.get("text", "") if commentary else "",
        "is_promoted": not re.findall(r"[0-9]", time_ago),
        "author_username": target.split("linkedin.com/").pop().split("?")[0],
        "author_name": _str(actor["name"].get("text")),
        "author_is_company": is_company,
        "mentioned_usernames": _list(mentions),
        "mentioned_names": _list(n.strip() for n in mention_names),
        "hashtags": _list(hashtags),
        "link_url": _str(link_url),
        "inclusion_context": _d(_d(d.get("header")).get("text")).get("text"),
        **metrics,
    }


# --------------------------------------------------------------------------- X / Twitter

_X_DATE = "%a %b %d %H:%M:%S %z %Y"


def _x_screen_name_from_url(url: Any) -> str:
    if not isinstance(url, str):
        return ""
    m = re.match(r"^https?://(?:x|twitter)\.com/([^/]+)/status/", url)
    return m.group(1) if m else ""


def _x_screen_name_from_media(legacy: Any) -> str:
    if not isinstance(legacy, dict):
        return ""
    for container in ("extended_entities", "entities"):
        for m in _d(legacy.get(container)).get("media") or []:
            name = _x_screen_name_from_url(_d(m).get("expanded_url", ""))
            if name:
                return name
    return ""


def _x_user(result: Any) -> dict[str, Any]:
    r = _d(result)
    core, legacy = _d(r.get("core")), _d(r.get("legacy"))
    counts = _d(r.get("relationship_counts"))

    def first(*vals: Any) -> Any:
        return next((v for v in vals if v is not None), None)

    return {
        "screen_name": core.get("screen_name") or legacy.get("screen_name") or "",
        "name": core.get("name") or legacy.get("name") or None,
        "id": r.get("rest_id"),
        "followers": first(counts.get("followers"), legacy.get("followers_count")),
        "following": first(counts.get("following"), legacy.get("friends_count")),
        "blue": r.get("is_blue_verified"),
    }


def _x_note(tweet: dict[str, Any]) -> dict[str, Any]:
    return _d(_d(_d(tweet.get("note_tweet")).get("note_tweet_results")).get("result"))


def _x_full_text(tweet: dict[str, Any]) -> str:
    text = _d(tweet.get("details") or tweet.get("legacy")).get("full_text", "") or ""
    note = _x_note(tweet).get("text", "") or ""
    return note if len(note) > len(text) else text


def _x_entities(tweet: dict[str, Any]) -> dict[str, Any]:
    entities = _d(_d(tweet.get("legacy")).get("entities"))
    note = _x_note(tweet)
    if note.get("entity_set") and len(note.get("text", "")) > len(
        _d(tweet.get("legacy")).get("full_text", "")
    ):
        return _d(note["entity_set"])
    return entities


def _unwrap(result: Any) -> dict[str, Any]:
    r = _d(result)
    return _d(r["tweet"]) if "tweet" in r else r


def _x_common(
    hashtags: list[Any], urls: list[Any], mentions: list[Any], place: Any
) -> dict[str, Any]:
    return {
        "hashtags": _list(_d(h).get("text") for h in hashtags),
        "urls": _list(
            _d(u).get("expanded_url") or _d(u).get("display_url") or _d(u).get("url") for u in urls
        ),
        "mentions": _list(_d(m).get("screen_name") for m in mentions),
        "place_name": _str(_d(place).get("full_name")),
    }


def _x_modern(t: dict[str, Any]) -> dict[str, Any]:
    legacy = t["legacy"]
    author = _x_user(_d(_d(t.get("core")).get("user_results")).get("result"))
    created = _strptime(legacy["created_at"], _X_DATE)
    body = _x_full_text(t)
    rt = legacy.get("retweeted_status_result")
    rt_user = ""
    withheld = False
    if rt:
        rt_res = _unwrap(rt.get("result"))
        rt_user = _x_user(_d(_d(rt_res.get("core")).get("user_results")).get("result"))[
            "screen_name"
        ] or _x_screen_name_from_media(rt_res.get("legacy"))
        if _d(rt_res.get("legacy")).get("withheld_scope"):
            withheld = True
            body = _x_full_text(rt_res)
        else:
            body = f"RT @{rt_user}: {_x_full_text(rt_res)}"
    qt = t.get("quoted_status_result")
    qt_res = _unwrap(_d(qt).get("result")) if qt else {}
    quote_withheld = bool(qt) and "tombstone" in qt_res
    quote_author = quote_body = ""
    if qt and not quote_withheld:
        quote_author = _x_user(_d(_d(qt_res.get("core")).get("user_results")).get("result"))[
            "screen_name"
        ] or _x_screen_name_from_media(qt_res.get("legacy"))
        quote_body = _x_full_text(qt_res)
    quote_id = legacy.get("quoted_status_id_str") or (qt_res.get("rest_id") if qt else "") or ""
    if not quote_author:
        quote_author = _x_screen_name_from_url(
            _d(legacy.get("quoted_status_permalink")).get("expanded", "")
        )
    entities = _x_entities(t)
    return {
        "tweet_id": str(t["rest_id"]),
        "conversation_id": _str(legacy.get("conversation_id_str")),
        "created_at": created,
        "text": body,
        "author_id": _str(legacy.get("user_id_str") or author["id"]),
        "author_username": author["screen_name"] or _x_screen_name_from_media(legacy) or None,
        "author_name": author["name"],
        "author_followers": _int(author["followers"]),
        "author_following": _int(author["following"]),
        "author_verified": "Blue" if author["blue"] else None,
        "language": _str(legacy.get("lang")),
        "possibly_sensitive": bool(
            t.get("possibly_sensitive", False) or legacy.get("possibly_sensitive", False)
        ),
        "is_promoted": None,
        "retweet_count": _int(legacy.get("retweet_count")),
        "reply_count": _int(legacy.get("reply_count")),
        "like_count": _int(legacy.get("favorite_count")),
        "quote_count": _int(legacy.get("quote_count")),
        "impression_count": _int(_d(t.get("views")).get("count")),
        "is_retweet": bool(rt),
        "retweeted_username": rt_user or None,
        "is_quote": bool(quote_id or qt or legacy.get("is_quote_status")),
        "quoted_tweet_id": _str(quote_id),
        "quoted_username": quote_author or None,
        "quoted_text": quote_body or None,
        "is_quote_withheld": quote_withheld,
        "is_reply": str(legacy.get("conversation_id_str")) != str(t["rest_id"]),
        "replied_username": _str(legacy.get("in_reply_to_screen_name")),
        "is_withheld": withheld,
        **_x_common(
            entities.get("hashtags") or [],
            entities.get("urls") or [],
            entities.get("user_mentions") or [],
            legacy.get("place"),
        ),
    }


def _x_2026(t: dict[str, Any]) -> dict[str, Any]:
    tid = str(t["rest_id"])
    legacy = _d(t.get("legacy"))
    details = t["details"]
    created = _unix(int(details["created_at_ms"]), 1000)
    quoted_results = _d(t.get("quoted_tweet_results"))
    quoted = _unwrap(quoted_results.get("result"))
    replied = _unwrap(t.get("reply_to_results"))
    reposted = _unwrap(_d(legacy.get("retweeted_status_results")).get("result"))
    quote_available = "details" in quoted
    quote_link = _d(legacy.get("quoted_status_permalink")).get("expanded", "") or ""
    m = re.search(r"/status/(\d+)", quote_link)
    quote_id = quoted_results.get("rest_id") or (m.group(1) if m else "")
    user = _d(_d(_d(t.get("core")).get("user_results")).get("result"))
    ucore = _d(user.get("core"))
    reposted_quote = _unwrap(_d(reposted.get("quoted_tweet_results")).get("result"))
    if quote_available:
        quote_author = _d(_d(_d(quoted["core"]["user_results"]).get("result")).get("core")).get(
            "screen_name", ""
        )
    elif "details" in reposted_quote:
        quote_author = reposted_quote["core"]["user_results"]["result"]["core"]["screen_name"]
    else:
        quote_author = _x_screen_name_from_url(quote_link)
    verification = _d(user.get("verification"))
    verified = verification.get("verified_type") or (
        "Blue" if verification.get("is_blue_verified") else None
    )
    rt_user = ""
    body = _x_full_text(t)
    if reposted:
        rt_user = reposted["core"]["user_results"]["result"]["core"]["screen_name"]
        body = f"RT @{rt_user}: {_x_full_text(reposted)}"
    note = _x_note(t)
    if len(note.get("text", "")) > len(details.get("full_text", "")):
        es = _d(note.get("entity_set"))
        tags, urls, mentions = es.get("hashtags"), es.get("urls"), es.get("user_mentions")
    else:
        tags = details.get("hashtag_entities")
        urls = t.get("url_entities")
        mentions = t.get("mention_entities")
    counts = _d(t.get("counts"))
    replied_user = (
        _d(_d(_d(t.get("reply_to_user_results")).get("result")).get("core")).get("screen_name")
        if replied
        else None
    )
    rel = _d(user.get("relationship_counts"))
    return {
        "tweet_id": tid,
        "conversation_id": _str(legacy.get("conversation_id_str")),
        "created_at": created,
        "text": body,
        "author_id": _str(user.get("rest_id")),
        "author_username": _str(ucore.get("screen_name")),
        "author_name": _str(ucore.get("name")),
        "author_followers": _int(rel.get("followers")),
        "author_following": _int(rel.get("following")),
        "author_verified": _str(verified),
        "language": _str(legacy.get("lang")),
        "possibly_sensitive": bool(legacy.get("possibly_sensitive")),
        "is_promoted": bool(t.get("is_promoted")),
        "retweet_count": _int(counts.get("retweet_count")),
        "reply_count": _int(counts.get("reply_count")),
        "like_count": _int(counts.get("favorite_count")),
        "quote_count": _int(counts.get("quote_count")),
        "impression_count": _int(_d(t.get("views")).get("count")),
        "is_retweet": bool(reposted),
        "retweeted_username": rt_user or None,
        "is_quote": bool(quoted or quote_link),
        "quoted_tweet_id": _str(quote_id),
        "quoted_username": quote_author or None,
        "quoted_text": _x_full_text(quoted) if quote_available else None,
        "is_quote_withheld": bool(quoted) and not quote_available,
        "is_reply": str(legacy.get("conversation_id_str")) != tid,
        "replied_username": _str(replied_user),
        "is_withheld": None,
        **_x_common(tags or [], urls or [], mentions or [], t.get("place")),
    }


def _x_legacy(t: dict[str, Any]) -> dict[str, Any]:
    legacy = t["legacy"]
    user = t["user"]
    tid = str(legacy["id_str"])
    rt = legacy.get("retweeted_status_result")
    body = legacy.get("full_text", "")
    withheld = False
    rt_user = None
    if rt:
        rt_res = _d(rt.get("result"))
        rt_user = _d(rt_res["core"]["user_results"]["result"].get("legacy")).get("screen_name")
        if _d(rt_res.get("legacy")).get("withheld_status"):
            withheld = True
            body = rt_res["legacy"]["full_text"]
        else:
            body = f"RT @{rt_user} {rt_res['legacy']['full_text']}"
    qt = t.get("quoted_status_result")
    qt_res = _unwrap(_d(qt).get("result")) if qt else {}
    quote_id = legacy.get("quoted_status_id_str") or (qt_res.get("rest_id") if qt else "") or ""
    quote_author = (
        _d(_d(_d(_d(qt_res.get("core")).get("user_results")).get("result")).get("legacy")).get(
            "screen_name", ""
        )
        if qt
        else ""
    ) or _x_screen_name_from_url(_d(legacy.get("quoted_status_permalink")).get("expanded", ""))
    ent = _d(legacy.get("entities"))
    return {
        "tweet_id": tid,
        "conversation_id": _str(legacy.get("conversation_id_str")),
        "created_at": _strptime(legacy["created_at"], _X_DATE),
        "text": body,
        "author_id": _str(user.get("id_str")),
        "author_username": _str(user.get("screen_name")),
        "author_name": _str(user.get("name")),
        "author_followers": _int(user.get("followers_count")),
        "author_following": _int(user.get("friends_count")),
        "author_verified": None,
        "language": _str(legacy.get("lang")),
        "possibly_sensitive": bool(legacy.get("possibly_sensitive")),
        "is_promoted": None,
        "retweet_count": _int(legacy.get("retweet_count")),
        "reply_count": _int(legacy.get("reply_count")),
        "like_count": _int(legacy.get("favorite_count")),
        "quote_count": _int(legacy.get("quote_count")),
        "impression_count": _int(_d(t.get("ext_views")).get("count")),
        "is_retweet": bool(rt),
        "retweeted_username": _str(rt_user),
        "is_quote": bool(quote_id or qt or legacy.get("is_quote_status")),
        "quoted_tweet_id": _str(quote_id),
        "quoted_username": quote_author or None,
        "quoted_text": None,
        "is_quote_withheld": None,
        "is_reply": str(legacy.get("conversation_id_str")) != tid,
        "replied_username": _str(legacy.get("in_reply_to_screen_name")),
        "is_withheld": withheld,
        **_x_common(
            ent.get("hashtags") or [],
            ent.get("urls") or [],
            ent.get("user_mentions") or [],
            legacy.get("place"),
        ),
    }


def map_x(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    if d.get("rest_id") and "details" in d:
        return _x_2026(d)
    if d.get("rest_id"):
        return _x_modern(d)
    if d.get("type") == "adaptive":
        return _x_legacy(d)
    raise UnmappableItem("unknown_format", "not a recognised X/Twitter post format")


# --------------------------------------------------------------------------- Truth Social


def map_truth(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    group = _d(d.get("group"))
    account = d["account"]
    thread_id: Any = d.get("id")
    if d.get("quote_id"):
        thread_id = d["quote_id"]
    elif d.get("in_reply_to"):
        reply_to = d["in_reply_to"]
        while reply_to.get("in_reply_to"):
            reply_to = reply_to["in_reply_to"]
        thread_id = reply_to.get("id")
    return {
        "post_id": str(d["id"]),
        "thread_id": _str(thread_id),
        "created_at": _isots(d["created_at"]),
        "text": d.get("content"),
        "reblogs_count": _int(d.get("reblogs_count", 0)),
        "replies_count": _int(d.get("replies_count", 0)),
        "favourites_count": _int(d.get("favourites_count")),
        "author_id": _str(account.get("id")),
        "author_username": _str(account.get("username")),
        "author_display_name": _str(account.get("display_name")),
        "author_verified": _bool(account.get("verified")),
        "author_followers": _int(account.get("followers_count")),
        "author_following": _int(account.get("following_count")),
        "mentions": _list(_d(m).get("username") for m in d.get("mentions") or []),
        "hashtags": _list(_d(t).get("name") for t in d.get("tags") or []),
        "group_id": _str(group.get("id")),
        "group_name": _str(group.get("display_name")),
        "group_members_count": _int(group.get("members_count")),
    }


# --------------------------------------------------------------------------- Gab


def map_gab(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    def g(short: str, long: str) -> Any:
        return d[short] if short in d else d.get(long)

    reactions = g("rc", "reactions_counts")
    if isinstance(reactions, dict):
        reaction_count: int | None = sum(int(v) for v in reactions.values())
    else:
        reaction_count = _int(reactions)
    group = _d(d.get("g", d.get("group")))
    author = _d(d.get("author_info", d.get("account")))
    card = _d(d.get("card", d.get("link")))

    def a(short: str, long: str) -> Any:
        return author[short] if short in author else author.get(long)

    return {
        "post_id": str(d.get("i", d.get("id"))),
        "thread_id": _str(d["i"] if "i" in d else d.get("conversation_id")),
        "created_at": _isots(g("ca", "created_at")),
        "text": g("c", "content"),
        "reaction_count": reaction_count,
        "favourites_count": _int(g("fbc", "favourites_count")),
        # 4CAT reads replies from "rc", which is also the short key for reactions; only the
        # long key is used here.
        "replies_count": _int(d.get("replies_count")),
        "reblogs_count": _int(g("rbc", "reblogs_count")),
        "mentions": _list(_d(m).get("username") for m in g("m", "mentions") or []),
        "hashtags": _list(_d(t).get("name") for t in g("tg", "tags") or []),
        "group_id": _str(group.get("id")),
        "group_title": _str(group.get("title")),
        "group_member_count": _int(group.get("member_count")),
        "group_is_private": _bool(group.get("is_private")),
        "author_id": _str(a("i", "id")),
        "author_username": _str(a("un", "username")),
        "author_account": _str(a("ac", "acct")),
        "author_display_name": _str(a("dn", "display_name")),
        "link_url": _str(card.get("url")),
        "link_title": _str(card.get("title")),
        "link_description": _str(card.get("description")),
    }


# --------------------------------------------------------------------------- Douyin


def _defined(obj: Any, key: str, default: Any = None) -> Any:
    v = _d(obj).get(key)
    return default if v is None else v


def map_douyin(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    embed = bool(d.get("ZS_collected_from_embed"))
    if embed:
        if _d(_defined(d, "cellRoom", {})).get("rawdata"):
            raise UnmappableItem("live_stream", "Douyin live streams are not imported")
        created = _unix(d["createTime"])
        stats = _d(d.get("stats"))
        author = _d(d["authorInfo"])
        k = {
            "aweme": "awemeId",
            "group": "groupId",
            "extra": "textExtra",
            "tag": "hashtagName",
            "sec": "secUid",
            "author_id": "authorUserId",
            "mix": "mixInfo",
            "mix_id": "mixId",
            "mix_name": "mixName",
        }
        counts = {
            "collect_count": stats.get("collectCount"),
            "comment_count": stats.get("commentCount"),
            "like_count": stats.get("diggCount"),
            "download_count": stats.get("downloadCount"),
            "forward_count": stats.get("forwardCount"),
            "play_count": stats.get("playCount"),
            "share_count": stats.get("shareCount"),
        }
        tags = _defined(d, "videoTag")
        video_tags = (
            _list(_d(t).get("tagName") for t in tags)
            if isinstance(tags, list)
            else ([tags] if isinstance(tags, str) and tags else [])
        )
        dl = _d(_defined(d, "download", {}))
        if "prevent" in dl:
            prevent: bool | None = bool(dl["prevent"])
        elif "allowDownload" in dl:
            prevent = not dl["allowDownload"]
        else:
            prevent = None
        author_sec = author.get("secUid")
    else:
        if d.get("rawdata") or _d(d.get("cell_room")).get("rawdata"):
            raise UnmappableItem("live_stream", "Douyin live streams are not imported")
        created = _unix(d["create_time"])
        stats = _d(d.get("statistics"))
        author = _d(d["author"])
        k = {
            "aweme": "aweme_id",
            "group": "group_id",
            "extra": "text_extra",
            "tag": "hashtag_name",
            "sec": "sec_uid",
            "author_id": "author_user_id",
            "mix": "mix_info",
            "mix_id": "mix_id",
            "mix_name": "mix_name",
        }
        counts = {
            "collect_count": stats.get("collect_count"),
            "comment_count": stats.get("comment_count"),
            "like_count": stats.get("digg_count"),
            "download_count": stats.get("download_count"),
            "forward_count": stats.get("forward_count"),
            "play_count": stats.get("play_count"),
            "share_count": stats.get("share_count"),
        }
        video_tags = _list(_d(t).get("tag_name") for t in d.get("video_tag") or [])
        prevent = bool(d["prevent_download"]) if "prevent_download" in d else None
        author_sec = author.get("sec_uid")
    extra = d.get(k["extra"]) or []
    mix = _d(_defined(d, k["mix"], {}))
    collection_id = mix.get(k["mix_id"])
    duration = d.get("duration", _d(d.get("video")).get("duration"))
    music = _d(_defined(d, "music", {}))
    author_id = d.get(k["author_id"]) or author.get("uid", author.get("id"))
    return {
        "post_id": str(d[k["aweme"]]),
        "thread_id": _str(d.get(k["group"])),
        "created_at": created,
        "description": d.get("desc"),
        "region": _str(d.get("region")),
        "hashtags": _list(_d(t).get(k["tag"]) for t in extra),
        "mentioned_sec_uids": _list(_d(t).get(k["sec"]) for t in extra),
        "video_tags": video_tags,
        "prevent_download": prevent,
        "duration": _int(duration),
        "is_image_post": bool(d.get("images")),
        "music_author": _str(music.get("author")),
        "music_title": _str(music.get("title")),
        **{name: _int(v) for name, v in counts.items()},
        "author_id": _str(author_id),
        "author_sec_uid": _str(author_sec),
        "author_nickname": _str(author.get("nickname")),
        "part_of_collection": collection_id is not None,
        "collection_id": _str(collection_id),
        "collection_name": _str(mix.get(k["mix_name"])),
    }


# --------------------------------------------------------------------------- Weibo


def _weibo_text(post: dict[str, Any]) -> str:
    long_text = post.get("longText")
    if isinstance(long_text, dict) and long_text.get("content"):
        return str(long_text["content"])
    if isinstance(post.get("text_raw"), str):
        return str(post["text_raw"])
    return strip_tags(post.get("text") or "") or ""


def _weibo_truncated(post: dict[str, Any]) -> bool:
    return post.get("isLongText") is True and not post.get("longText")


def map_weibo(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    if not (
        isinstance(d.get("mblogid"), str)
        and isinstance(d.get("user"), dict)
        and isinstance(d.get("created_at"), str)
    ):
        raise UnmappableItem("not_a_post", "not a Weibo post")
    user = d["user"]
    reposted = d.get("retweeted_status")
    rp = _d(reposted)
    rp_user = _d(rp.get("user"))
    topics = d.get("topic_struct")
    if isinstance(topics, list) and topics:
        hashtags = _list(_d(t).get("topic_title") for t in topics)
    else:
        hashtags = re.findall(r"#([^#\n]+)#", _weibo_text(d))
    return {
        "post_id": str(d["idstr"]),
        "mblog_id": d["mblogid"],
        "created_at": _strptime(d["created_at"], _X_DATE),
        "text": _weibo_text(d),
        "text_is_truncated": _weibo_truncated(d),
        "author_id": _str(user.get("idstr")),
        "author_screen_name": _str(user.get("screen_name")),
        "author_verified": bool(user.get("verified")),
        "author_followers": _int(user.get("followers_count")),
        "like_count": _int(d.get("attitudes_count")),
        "comment_count": _int(d.get("comments_count")),
        "repost_count": _int(d.get("reposts_count")),
        "hashtags": hashtags,
        "ip_region": d["region_name"].removeprefix("发布于").lstrip()
        if d.get("region_name")
        else None,
        "posted_with": strip_tags(d["source"]) if d.get("source") else None,
        "is_promoted": bool(d.get("isAd")),
        "is_repost": reposted is not None,
        "reposted_id": _str(rp.get("idstr")),
        "reposted_author_id": _str(rp_user.get("idstr")),
        "reposted_author_screen_name": _str(rp_user.get("screen_name")),
        "reposted_text": _weibo_text(rp) if reposted is not None else None,
    }


# --------------------------------------------------------------------------- Xiaohongshu


def map_xiaohongshu(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    if (
        "note_card" not in d
        and "user" not in d
        and d.get("_zs-origin") != "html"
        and "note" not in d
    ):
        raise UnmappableItem("tile_stub", "tile stub without post content")
    if d.get("_zs-origin") == "html":
        # HTML-derived items carry no timestamp, author ID, or description.
        note_id = str(d["id"])
        return {
            "note_id": note_id,
            "url": f"https://www.xiaohongshu.com/explore/{note_id}",
            "created_at": None,
            "title": _str(d.get("title")),
            "description": None,
            "hashtags": [],
            "author_id": None,
            "author_nickname": _str(d.get("author_name")),
            "likes": _str(d.get("likes")),
        }
    if "note" in d:
        note = _d(d["note"])
        note_id = str(d["id"])
        title = note.get("title")
        if "interactInfo" in note:
            likes = note["interactInfo"].get("likedCount")
        elif "interact_info" in note:
            likes = note["interact_info"].get("liked_count")
        else:
            likes = note.get("likes")
    else:
        note = _d(d["note_card"]) if d.get("type") != "video" else d
        note_id = str(d.get("id", d.get("note_id")))
        title = note.get("display_title")
        likes = _d(note.get("interact_info")).get("liked_count")
    user = _d(note.get("user"))
    desc = note.get("desc")
    ts = note.get("time")
    return {
        "note_id": note_id,
        "url": f"https://www.xiaohongshu.com/explore/{note_id}",
        "created_at": _unix(ts, 1000) if ts else None,
        "title": _str(title),
        "description": desc,
        "hashtags": _XHS_HASHTAG.findall(desc) if isinstance(desc, str) else [],
        "author_id": _str(user.get("user_id") or user.get("userId")),
        "author_nickname": _str(user.get("nickname") or user.get("nick_name")),
        "likes": _str(likes),
    }


def map_xiaohongshu_comment(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    user = _d(d.get("user_info"))
    return {
        "comment_id": str(d["id"]),
        "note_id": str(d["note_id"]),
        "created_at": _unix(int(d["create_time"]), 1000),
        "text": d.get("content", ""),
        "author_id": _str(user.get("user_id")),
        "author_nickname": _str(user.get("nickname")),
        "ip_location": _str(d.get("ip_location")),
        "likes": _str(d.get("like_count")),
        "reply_count": _int(d.get("sub_comment_count")),
    }


# --------------------------------------------------------------------------- Pinterest


def map_pinterest(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    if d.get("_zs-origin") == "html":
        pin_id = str(int(d["id"]))
        return {
            "pin_id": pin_id,
            "url": f"https://www.pinterest.com/pin/{pin_id}",
            "created_at": None,
            "author_username": None,
            "author_fullname": None,
            "original_author_username": None,
            "title": (d.get("title") or "").strip(),
            "description": (d.get("body") or "").strip(),
            "ai_description": None,
            "origin_pinner_name": None,
            "via_pinner_name": None,
            "board_name": None,
            "board_pin_count": None,
            "idea_tags": _list(d.get("tags") or []),
            "is_video": None,
            "dominant_colour": None,
        }
    raw_ts = d.get("created_at", d.get("createdAt"))
    pin_id = str(d.get("entityId", d["id"]))
    pinner = _d(d.get("pinner"))
    native = _d(d.get("nativeCreator") or d.get("native_creator"))
    board = _d(d.get("board"))
    return {
        "pin_id": pin_id,
        "url": f"https://www.pinterest.com/pin/{pin_id}",
        "created_at": _strptime(raw_ts, "%a, %d %b %Y %H:%M:%S %z"),
        "author_username": _str(pinner.get("username")),
        "author_fullname": _str(pinner.get("fullName", pinner.get("full_name"))),
        "original_author_username": _str(native.get("username") or pinner.get("username")),
        "title": (d.get("title") or "").strip(),
        "description": (d.get("description") or "").strip(),
        "ai_description": _str(d.get("autoAltText") or d.get("auto_alt_text")),
        "origin_pinner_name": _str(_d(d.get("originPinner")).get("fullName")),
        "via_pinner_name": _str(_d(d.get("viaPinner")).get("fullName")),
        "board_name": _str(board.get("name")),
        "board_pin_count": _int(board.get("pinCount", board.get("pin_count"))),
        "idea_tags": _list(_d(d.get("pinJoin")).get("visualAnnotation") or []),
        "is_video": bool(d.get("isVideo", d.get("videos"))),
        "dominant_colour": _str(d.get("dominantColor", d.get("dominant_color"))),
    }


# --------------------------------------------------------------------------- 9GAG


def map_ninegag(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    creator = _d(d.get("creator"))  # anonymous posts have no creator
    up, down = _int(d.get("upVoteCount")), _int(d.get("downVoteCount"))
    return {
        "post_id": str(d["id"]),
        "url": _str(d.get("url")),
        "title": d.get("title"),
        "description": d.get("description"),
        "created_at": _unix(d["creationTs"]),
        "author_username": _str(creator.get("username")),
        "author_fullname": _str(creator.get("fullName")),
        "author_verified": _bool(creator.get("isVerifiedAccount")) if creator else None,
        "post_type": _str(d.get("type")),
        "is_nsfw": d.get("nsfw") not in (0, None),
        "is_promoted": d.get("promoted") not in (0, None),
        "is_vote_masked": d.get("isVoteMasked") not in (0, None),
        "is_anonymous": bool(d.get("isAnonymous")) or not creator,
        "source_domain": _str(d.get("sourceDomain")),
        "source_url": _str(d.get("sourceUrl")),
        "upvotes": up,
        "downvotes": down,
        "score": up - down if up is not None and down is not None else None,
        "comment_count": _int(d.get("commentsCount")),
        "tags": _list(_d(t).get("key") for t in d.get("tags") or []),
        "annotation_tags": _list(d.get("annotationTags") or []),
    }


# --------------------------------------------------------------------------- Imgur


def map_imgur(d: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    if d.get("_zs-origin") == "html":
        media_type = d.get("media_type")
        tags = d.get("tags")
        return {
            "post_id": str(d["id"]),
            "url": _str(d.get("url")),
            "title": d.get("title"),
            "description": None,
            "created_at": None,
            "author_id": None,
            "author_username": _str(d.get("account_username")),
            "media_type": None,
            "tags": _list(t.replace(" ", "_") for t in tags) if tags is not None else [],
            "image_count": None,
            "is_ad": None,
            "is_album": None if media_type is None else media_type == "album",
            "is_mature": None,
            "is_viral": None,
            "view_count": _int(d.get("view_count")),
            "upvotes": _int(d.get("upvote_count")),
            "downvotes": _int(d.get("downvote_count")),
            "score": _int(d.get("point_count")),
            "comment_count": None,
            "favourite_count": None,
            "virality": None,
        }
    tags = d.get("tags")
    return {
        "post_id": str(d["id"]),
        "url": _str(d.get("url")),
        "title": d.get("title"),
        "description": d.get("description"),
        "created_at": _strptime(d["created_at"], "%Y-%m-%dT%H:%M:%SZ"),
        "author_id": _str(d.get("account_id")),
        "author_username": None,
        "media_type": _str(_d(d.get("cover")).get("type")),
        "tags": _list(_d(t).get("tag") for t in tags) if tags is not None else [],
        "image_count": _int(d.get("image_count")),
        "is_ad": bool(d.get("is_ad")),
        "is_album": bool(d.get("is_album")),
        "is_mature": bool(d.get("is_mature")),
        "is_viral": bool(d.get("in_most_viral")),
        "view_count": _int(d.get("view_count")),
        "upvotes": _int(d.get("upvote_count")),
        "downvotes": _int(d.get("downvote_count")),
        "score": _int(d.get("point_count")),
        "comment_count": _int(d.get("comment_count")),
        "favourite_count": _int(d.get("favorite_count")),
        "virality": _int(d.get("virality")),
    }


# cct platform name -> mapper
MAPPERS: dict[str, Mapper] = {
    "instagram_import": map_instagram,
    "tiktok_import": map_tiktok,
    "tiktok_comments_import": map_tiktok_comment,
    "threads_import": map_threads,
    "linkedin_import": map_linkedin,
    "x_import": map_x,
    "truth_import": map_truth,
    "gab_import": map_gab,
    "douyin_import": map_douyin,
    "weibo_import": map_weibo,
    "xiaohongshu_import": map_xiaohongshu,
    "xiaohongshu_comments_import": map_xiaohongshu_comment,
    "pinterest_import": map_pinterest,
    "ninegag_import": map_ninegag,
    "imgur_import": map_imgur,
}
