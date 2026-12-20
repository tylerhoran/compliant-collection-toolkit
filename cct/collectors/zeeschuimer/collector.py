"""Import of Zeeschuimer captures (NDJSON) for platforms cct does not collect via an API.

Zeeschuimer (https://github.com/digitalmethodsinitiative/zeeschuimer) is a browser extension
that records the items a researcher's own browser receives while browsing a platform, and
exports them as NDJSON. 4CAT imports these files; this module does the same for cct.

What this collector does and does not do:
- It makes NO network requests. It never scrapes, logs in, uses cookies, or downloads media.
  It only reads local files the researcher already has.
- Targets: `files: [path, ...]`. Relative paths are resolved against the current working
  directory of the process running the pipeline (not the spec file's directory). Use absolute
  paths, or run `cct run` from the directory the spec's paths are relative to.
- Each line must be a JSON object shaped like a Zeeschuimer item: `item_id`,
  `timestamp_collected` (ms), `source_platform`, `source_platform_url`, `data` (the captured
  object). Lines whose `source_platform` does not match the subclass are skipped and
  reported as one `wrong_platform` gap per file; unparseable lines, items that cannot be
  mapped, and items without a creation timestamp each produce a gap.
- Records are filtered to the spec window by the item's creation time (not capture time).
- Mapping keeps only the schema fields; media URLs, profile pictures, emails, bios, and
  precise coordinates are never kept (see mappers.py).
- Resume: the last processed line number is checkpointed per resolved file path, so a re-run
  continues after it (lines appended to the file later are picked up). If a file is replaced
  by a different export under the same path, delete its checkpoint or use a new path.
- exists(): imported captures cannot be re-checked against the platform without scraping,
  so every key is reported as still existing. Platform deletions are NOT honored for
  imports; the rules files say so and keep these platforms at needs_review.

Every platform here is `needs_review` in its rules file: importing user-captured browsing
data must be reviewed against the platform's terms and the institution's policy first.
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

from cct.collectors.base import CollectorEnv, iso, parse_ts, utcnow, window_bounds
from cct.collectors.zeeschuimer import mappers as m
from cct.core.pipeline import COLLECTED_AT_KEY, KEY_KEY, TYPE_KEY, CursorUpdate, Record, RunContext
from cct.core.provenance import Gap
from cct.stages.checkpoint import Checkpoints

log = logging.getLogger("cct.collectors.zeeschuimer")

TARGET_KIND = "files"
CHECKPOINT_EVERY = 500
CAPTURED_AT = "captured_at"


class ZeeschuimerImportCollector:
    """Base class. Subclasses set platform names, accepted source_platform values, the record
    type, its schema (without `captured_at`, which is added), its key field, and a mapper."""

    platform: ClassVar[str] = ""
    name: ClassVar[str] = ""
    display_name: ClassVar[str] = ""
    api_name: ClassVar[str] = ""
    version: ClassVar[str] = "0.1.0"
    source_api_version: ClassVar[str] = "zeeschuimer-ndjson"
    schemas: ClassVar[dict[str, dict[str, str]]] = {}

    source_platforms: ClassVar[frozenset[str]] = frozenset()
    record_type: ClassVar[str] = "post"
    key_field: ClassVar[str] = "post_id"

    @classmethod
    async def create(cls, env: CollectorEnv) -> ZeeschuimerImportCollector:
        """No credentials are needed: the import reads local files only."""
        return cls()

    async def aclose(self) -> None:
        return None

    async def exists(self, keys: list[str]) -> set[str]:
        """Imports cannot be re-checked against the platform (that would require scraping),
        so all keys are returned unchanged. Deletions on the platform are not detected."""
        return set(keys)

    # --------------------------------------------------------------- collect
    async def collect(self, ctx: RunContext) -> AsyncIterator[Record | CursorUpdate]:
        start, end = window_bounds(ctx.source.window.start, ctx.source.window.end)
        ckpt = Checkpoints(ctx.state, self.platform)
        for raw in ctx.source.targets.get(TARGET_KIND, []):
            path = Path(raw).expanduser()
            if not path.is_file():
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=str(raw),
                        reason="file_not_found",
                        detail=f"resolved to {path.resolve()} (relative to the working directory)",
                    )
                )
                continue
            key = str(path.resolve())
            done = int(ckpt.get("line", key, 0))
            last = done
            wrong: Counter[str] = Counter()
            with path.open(encoding="utf-8", errors="replace") as fh:
                for lineno, line in enumerate(fh, start=1):
                    if lineno <= done:
                        continue
                    last = lineno
                    rec = self._line(line, lineno, path, start, end, ctx, wrong)
                    if rec is not None:
                        yield rec
                    if lineno % CHECKPOINT_EVERY == 0:
                        yield ckpt.update("line", key, lineno)
            if wrong:
                ctx.add_gap(
                    Gap(
                        platform=self.platform,
                        target=str(path),
                        reason="wrong_platform",
                        detail=f"{sum(wrong.values())} item(s) from other Zeeschuimer modules "
                        f"skipped: {dict(sorted(wrong.items()))}",
                    )
                )
            if last > done:
                yield ckpt.update("line", key, last)

    def _gap(self, ctx: RunContext, path: Path, lineno: int, reason: str, detail: str) -> None:
        ctx.add_gap(
            Gap(platform=self.platform, target=f"{path}:{lineno}", reason=reason, detail=detail)
        )

    def _line(
        self,
        line: str,
        lineno: int,
        path: Path,
        start: datetime,
        end: datetime,
        ctx: RunContext,
        wrong: Counter[str],
    ) -> Record | None:
        text = line.replace("\0", "").strip()
        if not text:
            return None
        try:
            item = json.loads(text)
        except json.JSONDecodeError:
            self._gap(ctx, path, lineno, "invalid_line", "not valid JSON (truncated export?)")
            return None
        if not isinstance(item, dict) or not isinstance(item.get("data"), dict):
            self._gap(ctx, path, lineno, "invalid_line", "not a Zeeschuimer item (no data object)")
            return None
        source = item.get("source_platform")
        if not isinstance(source, str):
            self._gap(ctx, path, lineno, "invalid_line", "missing source_platform")
            return None
        if source not in self.source_platforms:
            wrong[source] += 1
            return None
        meta = {k: v for k, v in item.items() if k != "data"}
        try:
            fields = m.MAPPERS[self.platform](item["data"], meta)
        except m.UnmappableItem as exc:
            self._gap(ctx, path, lineno, "unmappable_item", f"{exc.reason}: {exc.detail}")
            return None
        except (KeyError, IndexError, TypeError, ValueError, AttributeError) as exc:
            # Never echo item content into gaps: report the exception type (and key name).
            detail = type(exc).__name__ + (f" {exc}" if isinstance(exc, KeyError) else "")
            self._gap(ctx, path, lineno, "unmappable_item", f"unexpected item shape ({detail})")
            return None
        created = parse_ts(fields.get("created_at"))
        if created is None:
            self._gap(
                ctx, path, lineno, "missing_timestamp", "item has no creation time; not imported"
            )
            return None
        if not (start <= created <= end):
            return None
        captured = _ms(meta.get("timestamp_collected"))
        schema = self.schemas[self.record_type]
        rec: Record = {f: fields.get(f) for f in schema if f != CAPTURED_AT}
        rec[CAPTURED_AT] = captured
        rec[TYPE_KEY] = self.record_type
        rec[KEY_KEY] = f"{self.platform}:{self.record_type}:{rec[self.key_field]}"
        rec[COLLECTED_AT_KEY] = captured or utcnow()
        return rec


def _ms(v: Any) -> str | None:
    if isinstance(v, bool) or not isinstance(v, int | float):
        return None
    return iso(datetime.fromtimestamp(v / 1000, tz=UTC))


def _schema(fields: dict[str, str]) -> dict[str, str]:
    return {**fields, CAPTURED_AT: "timestamp"}


def _api(display: str) -> str:
    return f"Zeeschuimer browser capture of {display} (local NDJSON import; no API access)"


# =========================================================================== subclasses


class InstagramImportCollector(ZeeschuimerImportCollector):
    platform = name = "instagram_import"
    display_name = "Instagram (Zeeschuimer import)"
    api_name = _api("Instagram")
    source_platforms = frozenset({"instagram.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "url": "string",
                "created_at": "timestamp",
                "caption": "string",
                "hashtags": "string_list",
                "author_id": "string",
                "author_username": "string",
                "author_fullname": "string",
                "author_verified": "bool",
                "coauthor_ids": "string_list",
                "coauthor_usernames": "string_list",
                "coauthor_fullnames": "string_list",
                "usertags": "string_list",
                "media_type": "string",
                "num_media": "int",
                "play_count": "int",
                "likes_hidden": "bool",
                "like_count": "int",
                "comment_count": "int",
                "location_id": "string",
                "location_name": "string",
                "is_partial": "bool",
            }
        )
    }


class TikTokImportCollector(ZeeschuimerImportCollector):
    platform = name = "tiktok_import"
    display_name = "TikTok (Zeeschuimer import)"
    api_name = _api("TikTok posts")
    source_platforms = frozenset({"tiktok.com"})
    record_type, key_field = "video", "video_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "video": _schema(
            {
                "video_id": "string",
                "created_at": "timestamp",
                "description": "string",
                "author_id": "string",
                "author_username": "string",
                "author_nickname": "string",
                "author_followers": "int",
                "author_likes": "int",
                "author_videos": "int",
                "stickers": "string",
                "is_image_post": "bool",
                "is_duet": "bool",
                "is_ad": "bool",
                "is_paid_partnership": "bool",
                "is_sensitive": "bool",
                "is_photosensitive": "bool",
                "ai_label": "string",
                "music_id": "string",
                "music_title": "string",
                "music_author": "string",
                "like_count": "int",
                "comment_count": "int",
                "share_count": "int",
                "play_count": "int",
                "hashtags": "string_list",
                "challenges": "string_list",
                "diversification_labels": "string_list",
                "location_created": "string",
                "effects": "string_list",
                "warnings": "string_list",
            }
        )
    }


class TikTokCommentsImportCollector(ZeeschuimerImportCollector):
    platform = name = "tiktok_comments_import"
    display_name = "TikTok comments (Zeeschuimer import)"
    api_name = _api("TikTok comments")
    source_platforms = frozenset({"tiktok-comments"})
    record_type, key_field = "comment", "comment_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "comment": _schema(
            {
                "comment_id": "string",
                "video_id": "string",
                "parent_comment_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "author_id": "string",
                "author_username": "string",
                "author_nickname": "string",
                "like_count": "int",
                "reply_count": "int",
                "is_liked_by_video_author": "bool",
                "is_sticky": "bool",
                "is_reply": "bool",
                "language": "string",
            }
        )
    }


class ThreadsImportCollector(ZeeschuimerImportCollector):
    platform = name = "threads_import"
    display_name = "Threads (Zeeschuimer import)"
    api_name = _api("Threads")
    source_platforms = frozenset({"threads.net", "threads.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "author_id": "string",
                "author_username": "string",
                "author_verified": "bool",
                "is_paid_partnership": "bool",
                "like_count": "int",
                "repost_count": "int",
                "reply_count": "int",
                "quote_count": "int",
                "hashtags": "string_list",
                "link_url": "string",
            }
        )
    }


class LinkedInImportCollector(ZeeschuimerImportCollector):
    platform = name = "linkedin_import"
    display_name = "LinkedIn (Zeeschuimer import)"
    api_name = _api("LinkedIn")
    source_platforms = frozenset({"linkedin.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "post_url": "string",
                "created_at": "timestamp",
                "created_at_label": "string",
                "text": "string",
                "is_promoted": "bool",
                "author_username": "string",
                "author_name": "string",
                "author_is_company": "bool",
                "mentioned_usernames": "string_list",
                "mentioned_names": "string_list",
                "hashtags": "string_list",
                "link_url": "string",
                "inclusion_context": "string",
                "comment_count": "int",
                "share_count": "int",
                "reaction_count": "int",
                "reaction_like": "int",
                "reaction_empathy": "int",
                "reaction_praise": "int",
                "reaction_entertainment": "int",
                "reaction_appreciation": "int",
                "reaction_interest": "int",
            }
        )
    }


class XImportCollector(ZeeschuimerImportCollector):
    platform = name = "x_import"
    display_name = "X/Twitter (Zeeschuimer import)"
    api_name = _api("X/Twitter")
    source_platforms = frozenset({"twitter.com", "x.com"})
    record_type, key_field = "tweet", "tweet_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "tweet": _schema(
            {
                "tweet_id": "string",
                "conversation_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "author_id": "string",
                "author_username": "string",
                "author_name": "string",
                "author_followers": "int",
                "author_following": "int",
                "author_verified": "string",
                "language": "string",
                "possibly_sensitive": "bool",
                "is_promoted": "bool",
                "retweet_count": "int",
                "reply_count": "int",
                "like_count": "int",
                "quote_count": "int",
                "impression_count": "int",
                "is_retweet": "bool",
                "retweeted_username": "string",
                "is_quote": "bool",
                "quoted_tweet_id": "string",
                "quoted_username": "string",
                "quoted_text": "string",
                "is_quote_withheld": "bool",
                "is_reply": "bool",
                "replied_username": "string",
                "is_withheld": "bool",
                "hashtags": "string_list",
                "urls": "string_list",
                "mentions": "string_list",
                "place_name": "string",
            }
        )
    }


class TruthImportCollector(ZeeschuimerImportCollector):
    platform = name = "truth_import"
    display_name = "Truth Social (Zeeschuimer import)"
    api_name = _api("Truth Social")
    source_platforms = frozenset({"truthsocial.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "thread_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "reblogs_count": "int",
                "replies_count": "int",
                "favourites_count": "int",
                "author_id": "string",
                "author_username": "string",
                "author_display_name": "string",
                "author_verified": "bool",
                "author_followers": "int",
                "author_following": "int",
                "mentions": "string_list",
                "hashtags": "string_list",
                "group_id": "string",
                "group_name": "string",
                "group_members_count": "int",
            }
        )
    }


class GabImportCollector(ZeeschuimerImportCollector):
    platform = name = "gab_import"
    display_name = "Gab (Zeeschuimer import)"
    api_name = _api("Gab")
    source_platforms = frozenset({"gab.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "thread_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "reaction_count": "int",
                "favourites_count": "int",
                "replies_count": "int",
                "reblogs_count": "int",
                "mentions": "string_list",
                "hashtags": "string_list",
                "group_id": "string",
                "group_title": "string",
                "group_member_count": "int",
                "group_is_private": "bool",
                "author_id": "string",
                "author_username": "string",
                "author_account": "string",
                "author_display_name": "string",
                "link_url": "string",
                "link_title": "string",
                "link_description": "string",
            }
        )
    }


class DouyinImportCollector(ZeeschuimerImportCollector):
    platform = name = "douyin_import"
    display_name = "Douyin (Zeeschuimer import)"
    api_name = _api("Douyin")
    source_platforms = frozenset({"douyin.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "thread_id": "string",
                "created_at": "timestamp",
                "description": "string",
                "region": "string",
                "hashtags": "string_list",
                "mentioned_sec_uids": "string_list",
                "video_tags": "string_list",
                "prevent_download": "bool",
                "duration": "int",
                "is_image_post": "bool",
                "music_author": "string",
                "music_title": "string",
                "collect_count": "int",
                "comment_count": "int",
                "like_count": "int",
                "download_count": "int",
                "forward_count": "int",
                "play_count": "int",
                "share_count": "int",
                "author_id": "string",
                "author_sec_uid": "string",
                "author_nickname": "string",
                "part_of_collection": "bool",
                "collection_id": "string",
                "collection_name": "string",
            }
        )
    }


class WeiboImportCollector(ZeeschuimerImportCollector):
    platform = name = "weibo_import"
    display_name = "Weibo (Zeeschuimer import)"
    api_name = _api("Weibo")
    source_platforms = frozenset({"weibo.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "mblog_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "text_is_truncated": "bool",
                "author_id": "string",
                "author_screen_name": "string",
                "author_verified": "bool",
                "author_followers": "int",
                "like_count": "int",
                "comment_count": "int",
                "repost_count": "int",
                "hashtags": "string_list",
                "ip_region": "string",
                "posted_with": "string",
                "is_promoted": "bool",
                "is_repost": "bool",
                "reposted_id": "string",
                "reposted_author_id": "string",
                "reposted_author_screen_name": "string",
                "reposted_text": "string",
            }
        )
    }


class XiaohongshuImportCollector(ZeeschuimerImportCollector):
    platform = name = "xiaohongshu_import"
    display_name = "Xiaohongshu/RedNote (Zeeschuimer import)"
    api_name = _api("Xiaohongshu")
    source_platforms = frozenset({"xiaohongshu.com"})
    record_type, key_field = "note", "note_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "note": _schema(
            {
                "note_id": "string",
                "url": "string",
                "created_at": "timestamp",
                "title": "string",
                "description": "string",
                "hashtags": "string_list",
                "author_id": "string",
                "author_nickname": "string",
                "likes": "string",
            }
        )
    }


class XiaohongshuCommentsImportCollector(ZeeschuimerImportCollector):
    platform = name = "xiaohongshu_comments_import"
    display_name = "Xiaohongshu/RedNote comments (Zeeschuimer import)"
    api_name = _api("Xiaohongshu comments")
    source_platforms = frozenset({"xiaohongshu-comments"})
    record_type, key_field = "comment", "comment_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "comment": _schema(
            {
                "comment_id": "string",
                "note_id": "string",
                "created_at": "timestamp",
                "text": "string",
                "author_id": "string",
                "author_nickname": "string",
                "ip_location": "string",
                "likes": "string",
                "reply_count": "int",
            }
        )
    }


class PinterestImportCollector(ZeeschuimerImportCollector):
    platform = name = "pinterest_import"
    display_name = "Pinterest (Zeeschuimer import)"
    api_name = _api("Pinterest")
    source_platforms = frozenset({"pinterest.com"})
    record_type, key_field = "pin", "pin_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "pin": _schema(
            {
                "pin_id": "string",
                "url": "string",
                "created_at": "timestamp",
                "author_username": "string",
                "author_fullname": "string",
                "original_author_username": "string",
                "title": "string",
                "description": "string",
                "ai_description": "string",
                "origin_pinner_name": "string",
                "via_pinner_name": "string",
                "board_name": "string",
                "board_pin_count": "int",
                "idea_tags": "string_list",
                "is_video": "bool",
                "dominant_colour": "string",
            }
        )
    }


class NineGagImportCollector(ZeeschuimerImportCollector):
    platform = name = "ninegag_import"
    display_name = "9GAG (Zeeschuimer import)"
    api_name = _api("9GAG")
    source_platforms = frozenset({"9gag.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "url": "string",
                "title": "string",
                "description": "string",
                "created_at": "timestamp",
                "author_username": "string",
                "author_fullname": "string",
                "author_verified": "bool",
                "post_type": "string",
                "is_nsfw": "bool",
                "is_promoted": "bool",
                "is_vote_masked": "bool",
                "is_anonymous": "bool",
                "source_domain": "string",
                "source_url": "string",
                "upvotes": "int",
                "downvotes": "int",
                "score": "int",
                "comment_count": "int",
                "tags": "string_list",
                "annotation_tags": "string_list",
            }
        )
    }


class ImgurImportCollector(ZeeschuimerImportCollector):
    platform = name = "imgur_import"
    display_name = "Imgur (Zeeschuimer import)"
    api_name = _api("Imgur")
    source_platforms = frozenset({"imgur.com"})
    record_type, key_field = "post", "post_id"
    schemas: ClassVar[dict[str, dict[str, str]]] = {
        "post": _schema(
            {
                "post_id": "string",
                "url": "string",
                "title": "string",
                "description": "string",
                "created_at": "timestamp",
                "author_id": "string",
                "author_username": "string",
                "media_type": "string",
                "tags": "string_list",
                "image_count": "int",
                "is_ad": "bool",
                "is_album": "bool",
                "is_mature": "bool",
                "is_viral": "bool",
                "view_count": "int",
                "upvotes": "int",
                "downvotes": "int",
                "score": "int",
                "comment_count": "int",
                "favourite_count": "int",
                "virality": "int",
            }
        )
    }


IMPORT_COLLECTORS: tuple[type[ZeeschuimerImportCollector], ...] = (
    InstagramImportCollector,
    TikTokImportCollector,
    TikTokCommentsImportCollector,
    ThreadsImportCollector,
    LinkedInImportCollector,
    XImportCollector,
    TruthImportCollector,
    GabImportCollector,
    DouyinImportCollector,
    WeiboImportCollector,
    XiaohongshuImportCollector,
    XiaohongshuCommentsImportCollector,
    PinterestImportCollector,
    NineGagImportCollector,
    ImgurImportCollector,
)
