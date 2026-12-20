"""Local run state in SQLite: checkpoints, dedupe keys, quota ledger, written files."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoints (
    scope TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, key)
);
CREATE TABLE IF NOT EXISTS seen (
    key TEXT PRIMARY KEY, run_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quota (
    platform TEXT NOT NULL, account TEXT NOT NULL, day TEXT NOT NULL, bucket TEXT NOT NULL,
    used INTEGER NOT NULL, PRIMARY KEY (platform, account, day, bucket)
);
CREATE TABLE IF NOT EXISTS files (
    uri TEXT PRIMARY KEY, platform TEXT NOT NULL, record_type TEXT NOT NULL, run_id TEXT NOT NULL,
    written_at TEXT NOT NULL, delete_after TEXT, n_records INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS deletion_checks (
    platform TEXT NOT NULL, checked_at TEXT NOT NULL, removed INTEGER NOT NULL,
    unverifiable INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY, spec_hash TEXT NOT NULL, started_at TEXT NOT NULL,
    finished_at TEXT, status TEXT NOT NULL, manifest_uri TEXT
);
"""


class StateStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        if str(path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path))
        self._db.executescript(_SCHEMA)
        self._db.commit()

    def close(self) -> None:
        self._db.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        try:
            yield self._db
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

    # -- checkpoints -------------------------------------------------------
    def get_checkpoint(self, scope: str, key: str) -> Any:
        row = self._db.execute(
            "SELECT value FROM checkpoints WHERE scope=? AND key=?", (scope, key)
        ).fetchone()
        return json.loads(row[0]) if row else None

    def set_checkpoints(self, items: Iterable[tuple[str, str, Any]]) -> None:
        now = datetime.now(UTC).isoformat()
        with self.tx() as db:
            db.executemany(
                "INSERT INTO checkpoints(scope,key,value,updated_at) VALUES (?,?,?,?) "
                "ON CONFLICT(scope,key) DO UPDATE SET value=excluded.value, "
                "updated_at=excluded.updated_at",
                [(s, k, json.dumps(v), now) for s, k, v in items],
            )

    def list_checkpoints(self) -> list[tuple[str, str, Any, str]]:
        rows = self._db.execute(
            "SELECT scope,key,value,updated_at FROM checkpoints ORDER BY scope,key"
        ).fetchall()
        return [(s, k, json.loads(v), u) for s, k, v, u in rows]

    # -- dedupe ------------------------------------------------------------
    def seen_any(self, keys: Iterable[str]) -> set[str]:
        keys = list(keys)
        found: set[str] = set()
        for i in range(0, len(keys), 500):
            chunk = keys[i : i + 500]
            q = f"SELECT key FROM seen WHERE key IN ({','.join('?' * len(chunk))})"
            found.update(r[0] for r in self._db.execute(q, chunk))
        return found

    def mark_seen(self, keys: Iterable[str], run_id: str) -> None:
        with self.tx() as db:
            db.executemany(
                "INSERT OR IGNORE INTO seen(key, run_id) VALUES (?,?)", [(k, run_id) for k in keys]
            )

    def forget_seen(self, keys: Iterable[str]) -> None:
        with self.tx() as db:
            db.executemany("DELETE FROM seen WHERE key=?", [(k,) for k in keys])

    # -- quota ---------------------------------------------------------------
    def quota_used(self, platform: str, account: str, day: date, bucket: str) -> int:
        row = self._db.execute(
            "SELECT used FROM quota WHERE platform=? AND account=? AND day=? AND bucket=?",
            (platform, account, day.isoformat(), bucket),
        ).fetchone()
        return int(row[0]) if row else 0

    def quota_add(self, platform: str, account: str, day: date, bucket: str, units: int) -> None:
        with self.tx() as db:
            db.execute(
                "INSERT INTO quota(platform,account,day,bucket,used) VALUES (?,?,?,?,?) "
                "ON CONFLICT(platform,account,day,bucket) DO UPDATE SET used=used+excluded.used",
                (platform, account, day.isoformat(), bucket, units),
            )

    # -- files ---------------------------------------------------------------
    def register_file(
        self,
        uri: str,
        platform: str,
        record_type: str,
        run_id: str,
        delete_after: date | None,
        n_records: int,
    ) -> None:
        with self.tx() as db:
            db.execute(
                "INSERT OR REPLACE INTO files VALUES (?,?,?,?,?,?,?)",
                (
                    uri,
                    platform,
                    record_type,
                    run_id,
                    datetime.now(UTC).isoformat(),
                    delete_after.isoformat() if delete_after else None,
                    n_records,
                ),
            )

    def files(self) -> list[dict[str, Any]]:
        cur = self._db.execute(
            "SELECT uri,platform,record_type,run_id,written_at,delete_after,n_records FROM files"
        )
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def expired_files(self, today: date) -> list[str]:
        rows = self._db.execute(
            "SELECT uri FROM files WHERE delete_after IS NOT NULL AND delete_after <= ?",
            (today.isoformat(),),
        ).fetchall()
        return [r[0] for r in rows]

    def drop_file(self, uri: str) -> None:
        with self.tx() as db:
            db.execute("DELETE FROM files WHERE uri=?", (uri,))

    def update_file_count(self, uri: str, n_records: int) -> None:
        with self.tx() as db:
            db.execute("UPDATE files SET n_records=? WHERE uri=?", (n_records, uri))

    # -- platform deletion checks ----------------------------------------------
    def record_deletion_check(
        self, platform: str, removed: int, unverifiable: int, checked_at: str | None = None
    ) -> None:
        """Record that stored records were checked against the platform for deletions."""
        with self.tx() as db:
            db.execute(
                "INSERT INTO deletion_checks VALUES (?,?,?,?)",
                (platform, checked_at or datetime.now(UTC).isoformat(), removed, unverifiable),
            )

    def last_deletion_check(self, platform: str) -> dict[str, Any] | None:
        """The most recent deletion check for `platform` in which every record was verifiable."""
        row = self._db.execute(
            "SELECT checked_at, removed, unverifiable FROM deletion_checks "
            "WHERE platform=? AND unverifiable=0 ORDER BY checked_at DESC LIMIT 1",
            (platform,),
        ).fetchone()
        if row is None:
            return None
        return {"checked_at": row[0], "removed": row[1], "unverifiable": row[2]}

    # -- runs ----------------------------------------------------------------
    def start_run(self, run_id: str, spec_hash: str, started_at: str) -> None:
        with self.tx() as db:
            db.execute(
                "INSERT INTO runs(run_id,spec_hash,started_at,status) VALUES (?,?,?,'running')",
                (run_id, spec_hash, started_at),
            )

    def finish_run(
        self, run_id: str, status: str, finished_at: str, manifest_uri: str | None
    ) -> None:
        with self.tx() as db:
            db.execute(
                "UPDATE runs SET status=?, finished_at=?, manifest_uri=? WHERE run_id=?",
                (status, finished_at, manifest_uri, run_id),
            )

    def runs(self) -> list[dict[str, Any]]:
        cur = self._db.execute("SELECT * FROM runs ORDER BY started_at")
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]
