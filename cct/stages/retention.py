"""Retention: time-based deletion sweeps and removal of content deleted on the platform."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from datetime import date

import pyarrow as pa
import pyarrow.compute as pc

from cct.core.pipeline import KEY_KEY
from cct.core.state import StateStore
from cct.sinks.base import Sink
from cct.stages.pseudonymize import is_pseudonymized_key
from cct.stages.vault import LookupVault


@dataclass
class SweepResult:
    deleted_files: list[str] = field(default_factory=list)
    removed_records: int = 0
    rewritten_files: list[str] = field(default_factory=list)
    # Keys that could not be checked against the platform because they are pseudonymized.
    unverifiable_records: int = 0


def sweep_expired(
    state: StateStore, sink: Sink, today: date | None = None, vault: LookupVault | None = None
) -> SweepResult:
    """Delete every file whose retention period has ended (and its deletion-lookup entries)."""
    today = today or date.today()
    result = SweepResult()
    for uri in state.expired_files(today):
        if vault is not None:
            vault.forget(k for k in sink.read_table(uri)[KEY_KEY].to_pylist() if k)
        sink.delete(uri)
        state.drop_file(uri)
        result.deleted_files.append(uri)
    return result


def remove_keys(
    state: StateStore,
    sink: Sink,
    keys: Iterable[str],
    platform: str | None = None,
    vault: LookupVault | None = None,
) -> SweepResult:
    """Remove records with the given `_key`s from every stored file (rewrite or delete)."""
    doomed = pa.array(sorted(set(keys)), type=pa.string())
    result = SweepResult()
    if len(doomed) == 0:
        return result
    for f in state.files():
        if platform and f["platform"] != platform:
            continue
        table = sink.read_table(f["uri"])
        mask = pc.is_in(table[KEY_KEY], value_set=doomed)
        n_removed = pc.sum(mask).as_py() or 0
        if not n_removed:
            continue
        kept = table.filter(pc.invert(mask))
        result.removed_records += n_removed
        if kept.num_rows == 0:
            sink.delete(f["uri"])
            state.drop_file(f["uri"])
            result.deleted_files.append(f["uri"])
        else:
            # Overwrite in place: same location, so the registry entry stays valid.
            sink.overwrite(f["uri"], kept)
            state.update_file_count(f["uri"], kept.num_rows)
            result.rewritten_files.append(f["uri"])
    state.forget_seen(doomed.to_pylist())
    if vault is not None:
        vault.forget(doomed.to_pylist())
    return result


ExistsFn = Callable[[list[str]], Awaitable[set[str]]]


async def honor_platform_deletions(
    state: StateStore,
    sink: Sink,
    platform: str,
    exists: ExistsFn,
    chunk: int = 50,
    vault: LookupVault | None = None,
) -> SweepResult:
    """Ask the platform which stored keys still exist; remove the rest.

    `exists` is the collector's existence check (e.g. videos.list by id, or get_messages).
    Pseudonymized keys are resolved through the deletion-lookup vault when one is configured;
    keys that cannot be resolved are never sent (the platform would report them all missing)
    and are counted as unverifiable.
    """
    stored: list[str] = []
    for f in state.files():
        if f["platform"] == platform:
            stored += sink.read_table(f["uri"])[KEY_KEY].to_pylist()
    pseudo = [k for k in stored if is_pseudonymized_key(k)]
    resolved = vault.lookup(pseudo) if vault is not None and pseudo else {}
    # Map the key sent to the platform back to the key stored in the dataset.
    to_stored = {k: k for k in stored if not is_pseudonymized_key(k)}
    to_stored.update({raw: pk for pk, raw in resolved.items()})
    lookup = list(to_stored)
    gone: list[str] = []
    for i in range(0, len(lookup), chunk):
        part = lookup[i : i + chunk]
        alive = await exists(part)
        gone += [to_stored[k] for k in part if k not in alive]
    result = remove_keys(state, sink, gone, platform=platform, vault=vault)
    result.unverifiable_records = len(pseudo) - len(resolved)
    return result
