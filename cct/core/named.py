"""Named institutional accounts: exact, normalized matching of account identifiers.

A spec may list official institutional accounts (e.g. news organizations) whose identifiers are
stored readable instead of pseudonymized (`privacy.named_accounts`). Matching is exact after
normalization; nothing is fuzzy. Two normalizers exist on purpose:

- `normalize_listed` reads an entry the researcher wrote in the spec (it may expand shorthand,
  e.g. a bare Telegram channel id becomes the marked `-100<id>` form);
- `normalize_value` reads a raw value from a record (it never expands anything, so a Telegram
  user id `4242` can never equal a listed channel id).

Only fields the platform rules mark as `named_account_fields` are ever matched.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

# Telegram usernames: 4-32 characters, letters, digits and underscores (core.telegram.org/api/
# usernames). Channel ids in their marked form: -100<id>.
_TG_USERNAME = re.compile(r"^[a-z][a-z0-9_]{3,31}$")
_TG_CHANNEL_ID = re.compile(r"^-100\d+$")
_BSKY_HANDLE = re.compile(r"^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z][a-z0-9-]*$")
_BSKY_DID = re.compile(r"^did:(?:plc|web):[a-z0-9._:%-]+$")
_YT_HANDLE = re.compile(r"^[a-z0-9._-]{3,30}$")
_YT_CHANNEL_ID = re.compile(r"^uc[a-z0-9_-]{22}$")


_URL_PREFIXES = ("t.me/", "telegram.me/", "bsky.app/profile/", "www.youtube.com/", "youtube.com/")


def _base(value: str) -> str:
    v = value.strip().casefold()
    for prefix in ("https://", "http://"):
        v = v.removeprefix(prefix)
    for prefix in _URL_PREFIXES:
        v = v.removeprefix(prefix)
    return v.strip("/").removeprefix("@")


def normalize_value(platform: str, value: object) -> str | None:
    """Normalized form of a raw identifier value from a record (no expansion)."""
    if value is None or isinstance(value, bool):
        return None
    v = _base(str(value))
    if not v:
        return None
    if platform == "bluesky" and v.startswith("at://"):
        # AT-URIs name their author: at://<did-or-handle>/<collection>/<rkey>.
        v = v.removeprefix("at://").split("/", 1)[0]
    return v


def normalize_listed(platform: str, entry: str) -> str | None:
    """Normalized form of a spec entry, or None if it is not a valid account reference."""
    v = _base(entry)
    if platform == "telegram":
        if v.isdigit():
            v = f"-100{v}"
        return v if _TG_USERNAME.match(v) or _TG_CHANNEL_ID.match(v) else None
    if platform == "bluesky":
        return v if _BSKY_DID.match(v) or _BSKY_HANDLE.match(v) else None
    if platform == "youtube":
        return v if _YT_CHANNEL_ID.match(v) or _YT_HANDLE.match(v) else None
    return v or None


def named_set(platform: str, entries: Iterable[str]) -> frozenset[str]:
    """Normalized, valid entries for one platform (invalid ones are reported by compliance)."""
    return frozenset(n for n in (normalize_listed(platform, e) for e in entries) if n)


def bluesky_domain_handle(entry: str) -> bool:
    """True if a Bluesky entry is a domain handle other than a *.bsky.social subdomain."""
    v = _base(entry)
    return bool(_BSKY_HANDLE.match(v)) and not v.endswith(".bsky.social")
