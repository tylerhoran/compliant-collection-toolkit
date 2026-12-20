"""Deletion-lookup vault: pseudonymized record key -> original platform key.

Some record keys embed an identifier (a Bluesky post URI contains the author's DID; a VK key
contains the wall owner's id). Those keys are pseudonymized before anything is written, which
means the stored records can no longer be looked up on the platform to honor deletions.

When a spec sets `privacy.deletion_lookup_vault: true` (and compliance allows it), the original
keys are kept here, and only here: a separate SQLite file next to the pseudonymization key,
outside the output directory, mode 0600. It is used for nothing but platform deletion checks,
and an entry is removed as soon as its record is removed (deletion or retention expiry), so the
vault never outlives the data.

The vault holds raw identifiers. Treat it like the pseudonymization key: never share it, never
copy it into the dataset, and destroy it with the key at the end of the project.
"""

from __future__ import annotations

import os
import sqlite3
import stat
from collections.abc import Iterable
from pathlib import Path


class VaultError(Exception):
    pass


def default_vault_path(key_path: str | Path) -> Path:
    """The vault sits beside the pseudonymization key: <key>.vault.sqlite."""
    p = Path(key_path).expanduser()
    return p.with_name(p.name + ".vault.sqlite")


class LookupVault:
    def __init__(self, path: str | Path, forbidden_parent: Path | None = None) -> None:
        self.path = Path(path).expanduser().resolve()
        if forbidden_parent is not None:
            parent = forbidden_parent.expanduser().resolve()
            if self.path == parent or parent in self.path.parents:
                raise VaultError(
                    f"deletion-lookup vault {self.path} must not live inside output dir {parent}"
                )
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not self.path.exists():
            fd = os.open(
                self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, stat.S_IRUSR | stat.S_IWUSR
            )
            os.close(fd)
        os.chmod(self.path, stat.S_IRUSR | stat.S_IWUSR)
        self._db = sqlite3.connect(self.path)
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS keys ("
            " pkey TEXT PRIMARY KEY, platform TEXT NOT NULL, raw TEXT NOT NULL)"
        )
        self._db.commit()

    def put(self, platform: str, pairs: Iterable[tuple[str, str]]) -> None:
        """Store (pseudonymized key, original key) pairs."""
        with self._db:
            self._db.executemany(
                "INSERT OR IGNORE INTO keys(pkey, platform, raw) VALUES (?,?,?)",
                [(p, platform, r) for p, r in pairs],
            )

    def lookup(self, pkeys: Iterable[str]) -> dict[str, str]:
        """Original keys for the given pseudonymized keys (missing ones are omitted)."""
        out: dict[str, str] = {}
        keys = list(pkeys)
        for i in range(0, len(keys), 500):
            part = keys[i : i + 500]
            marks = ",".join("?" * len(part))
            for p, r in self._db.execute(
                f"SELECT pkey, raw FROM keys WHERE pkey IN ({marks})", part
            ):
                out[p] = r
        return out

    def forget(self, pkeys: Iterable[str]) -> None:
        with self._db:
            self._db.executemany("DELETE FROM keys WHERE pkey=?", [(k,) for k in pkeys])

    def count(self) -> int:
        return int(self._db.execute("SELECT COUNT(*) FROM keys").fetchone()[0])

    def close(self) -> None:
        self._db.close()
