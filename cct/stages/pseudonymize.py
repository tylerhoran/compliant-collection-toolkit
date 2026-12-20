"""Keyed pseudonymization of identifier fields, applied in memory before any write.

Pseudonym = "p_" + HMAC-SHA256(key, "<platform>:<value>")[:32 hex]. The namespace is the
platform (not the field), so the same account links across fields (e.g. author_id and
fwd_from_id) for network analysis. The key lives outside the output directory; without it
pseudonyms cannot be reversed or recomputed.

Named institutional accounts (spec `privacy.named_accounts`, if the platform rules permit it):
in the fields the rules mark as `named_account_fields`, a value that exactly matches a listed
account (after normalization, see cct.core.named) is kept readable. Every other value,
including every individual's, is pseudonymized as before.
"""

from __future__ import annotations

import hmac
import os
import re
import secrets
import stat
from hashlib import sha256
from pathlib import Path
from typing import Any

from cct.core.named import normalize_value
from cct.core.pipeline import KEY_KEY, TYPE_KEY, BaseStage, Record, RunContext
from cct.stages.vault import LookupVault

KEY_ENV = "CCT_PSEUDONYM_KEY"
MIN_KEY_BYTES = 32


class PseudonymKeyError(Exception):
    pass


def default_key_path(project_slug: str) -> Path:
    return Path.home() / ".cct" / "keys" / f"{project_slug}.key"


def load_or_create_key(path: Path, forbidden_parent: Path | None = None) -> bytes:
    """Load the HMAC key from $CCT_PSEUDONYM_KEY (hex) or `path`, creating it (0600) if absent.

    Refuses a key file located inside `forbidden_parent` (the output directory).
    """
    env = os.environ.get(KEY_ENV)
    if env:
        try:
            key = bytes.fromhex(env.strip())
        except ValueError as exc:
            raise PseudonymKeyError(f"{KEY_ENV} must be hex-encoded") from exc
        if len(key) < MIN_KEY_BYTES:
            raise PseudonymKeyError(f"{KEY_ENV} must be at least {MIN_KEY_BYTES} bytes")
        return key
    path = path.expanduser().resolve()
    if forbidden_parent is not None:
        parent = forbidden_parent.expanduser().resolve()
        if path == parent or parent in path.parents:
            raise PseudonymKeyError(
                f"pseudonymization key {path} must not live inside output dir {parent}"
            )
    if path.exists():
        key = bytes.fromhex(path.read_text().strip())
        if len(key) < MIN_KEY_BYTES:
            raise PseudonymKeyError(f"key file {path} is too short")
        return key
    path.parent.mkdir(parents=True, exist_ok=True)
    key = secrets.token_bytes(MIN_KEY_BYTES)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, stat.S_IRUSR | stat.S_IWUSR)
    with os.fdopen(fd, "w") as fh:
        fh.write(key.hex())
    return key


def pseudonym(key: bytes, platform: str, value: Any) -> str:
    msg = f"{platform}:{value}".encode()
    return "p_" + hmac.new(key, msg, sha256).hexdigest()[:32]


_PSEUDO_KEY = re.compile(r"^[a-z0-9_]+:[a-z0-9_]+:p_[0-9a-f]{32}$")


def pseudonymized_key(key: bytes, platform: str, rtype: str, raw_key: str) -> str:
    return f"{platform}:{rtype}:{pseudonym(key, platform, raw_key)}"


def is_pseudonymized_key(record_key: str) -> bool:
    """True for keys produced by pseudonymized_key (they cannot be checked against a platform)."""
    return bool(_PSEUDO_KEY.match(record_key))


class PseudonymizeStage(BaseStage):
    name = "pseudonymize"

    def __init__(
        self,
        key: bytes,
        platform: str,
        fields: list[str],
        key_types: list[str] | None = None,
        vault: LookupVault | None = None,
        named: list[str] | None = None,
        named_fields: list[str] | None = None,
    ) -> None:
        if len(key) < MIN_KEY_BYTES:
            raise PseudonymKeyError("pseudonymization key too short")
        self._key = key
        self.platform = platform
        self.fields = list(fields)
        # Record types whose `_key` embeds an identifier (e.g. a post URI containing the author's
        # DID). Their keys are replaced by a pseudonymized key so no raw identifier persists.
        self.key_types = set(key_types or [])
        # Optional deletion-lookup vault (spec opt-in): keeps the original keys outside the
        # dataset so platform deletions can still be checked. Written only on commit, i.e.
        # after the sink write succeeded.
        self.vault = vault
        self._pending: list[tuple[str, str]] = []
        # Normalized named accounts, and the fields in which they may stay readable.
        self.named = frozenset(named or [])
        self.named_fields = set(named_fields or []) if self.named else set()

    def _apply(self, value: Any, keep: frozenset[str] | set[str] = frozenset()) -> Any:
        if value is None or value == "":
            return None
        if isinstance(value, list):
            return [self._apply(v, keep) for v in value]
        if keep and normalize_value(self.platform, value) in keep:
            return value
        return pseudonym(self._key, self.platform, value)

    async def process(self, batch: list[Record], ctx: RunContext) -> list[Record]:
        keep = self.named | ctx.named_aliases if self.named else frozenset()
        for rec in batch:
            for f in self.fields:
                if f in rec:
                    rec[f] = self._apply(rec[f], keep if f in self.named_fields else frozenset())
            rtype = rec.get(TYPE_KEY)
            if rtype in self.key_types:
                raw = rec[KEY_KEY]
                rec[KEY_KEY] = pseudonymized_key(self._key, self.platform, rtype, raw)
                if self.vault is not None:
                    self._pending.append((rec[KEY_KEY], raw))
        return batch

    async def commit(self, ctx: RunContext) -> None:
        if self.vault is not None and self._pending:
            self.vault.put(self.platform, self._pending)
        self._pending.clear()
