from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from cct.assembler.build import BuildBlocked, build, write_build
from cct.assembler.runtime import IRBNotCleared, StaleBuild, retention_maintenance, run
from cct.catalog import STAGE_ORDER
from cct.collectors.telegram.collector import SessionPool, TelegramCollector
from cct.collectors.youtube.collector import YouTubeCollector
from cct.core.rules import load_all_platform_rules
from cct.core.state import StateStore
from cct.stages.pseudonymize import pseudonym
from cct.stages.ratelimit import QuotaLedger
from tests.collectors.test_telegram import FakeClient
from tests.conftest import RULES_DIR, TODAY, mutate

KEY_HEX = bytes(range(32)).hex()


def yt_factory():
    async def factory(sc, rules, spec, state):
        ledger = QuotaLedger(
            "youtube", "acct", rules.limits, state, now=lambda: datetime(2026, 12, 19, tzinfo=UTC)
        )
        return YouTubeCollector("k", ledger, page_sizes=rules.limits.page_sizes, retry_sleep=0)

    return factory


def tg_factory(**kw: Any):
    async def factory(sc, rules, spec, state):
        return TelegramCollector(SessionPool([FakeClient(**kw)]))

    return factory


def local(spec, tmp_path: Path):
    return mutate(spec, **{"outputs.path": str(tmp_path / "data")})


# ------------------------------------------------------------------------ build
def test_build_blocked_on_failing_spec(yt_spec, rules, policy) -> None:
    bad = mutate(yt_spec, **{"retention.delete_after_days": 365})
    with pytest.raises(BuildBlocked) as exc:
        build(bad, rules, policy, TODAY)
    assert "retention_exceeds_platform" in {e.code for e in exc.value.report.errors}


def test_build_uses_catalog_stage_order(yt_spec, rules, policy) -> None:
    cfg = build(yt_spec, rules, policy, TODAY)
    src = cfg.sources[0]
    assert [s.name for s in src.stages] == list(STAGE_ORDER)
    assert src.collector == "youtube"
    pseudo = next(s for s in src.stages if s.name == "pseudonymize")
    assert pseudo.params["fields"] == ["author_channel_id"]
    assert cfg.spec_hash == yt_spec.spec_hash()
    assert cfg.rules["youtube"]["sha256"] == rules["youtube"].file_sha256


def test_build_omits_pseudonymize_when_no_identifiers(yt_spec, rules, policy) -> None:
    spec = mutate(
        yt_spec, **{"sources.0.fields": {"video": ["video_id"]}, "privacy.pseudonymize": []}
    )
    cfg = build(spec, rules, policy, TODAY)
    assert "pseudonymize" not in [s.name for s in cfg.sources[0].stages]


def test_write_build_script_has_no_collection_logic(yt_spec, rules, policy, tmp_path: Path) -> None:
    cfg = build(yt_spec, rules, policy, TODAY)
    cfg_path, script = write_build(cfg, tmp_path / "spec.yaml", tmp_path / "build")
    text = script.read_text()
    assert "run_from_files" in text
    for forbidden in ("httpx", "telethon", "requests", "googleapis", "def "):
        assert forbidden not in text
    compile(text, str(script), "exec")
    assert json.loads(cfg_path.read_text())["spec_hash"] == yt_spec.spec_hash()


# -------------------------------------------------------------------------- run
async def test_end_to_end_youtube(
    mock_api, yt_spec, rules, policy, tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("CCT_PSEUDONYM_KEY", KEY_HEX)
    spec = local(yt_spec, tmp_path)
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    manifest = await run(
        spec,
        cfg,
        rules,
        policy,
        base_dir=tmp_path,
        today=TODAY,
        collector_factory=yt_factory(),
        allow_pending_irb=True,
    )

    assert manifest.status == "completed_with_gaps"
    assert manifest.sources[0].records == {"video": 2, "comment": 2}
    assert [g.reason for g in manifest.gaps] == ["comments_disabled"]

    comments = pq.read_table(
        next(Path(u) for u in manifest.outputs if "/comment/" in u)
    ).to_pylist()
    assert set(comments[0]) == {
        "_key",
        "comment_id",
        "video_id",
        "published_at",
        "text",
        "like_count",
        "reply_count",
        "author_channel_id",
        "_provenance",
    }
    # Same author on both comments -> same pseudonym; raw id is gone.
    assert comments[0]["author_channel_id"] == comments[1]["author_channel_id"]
    assert comments[0]["author_channel_id"] == pseudonym(
        bytes(range(32)), "youtube", "UCviewer1xxxxxxxxxxxxxxx"
    )
    prov = comments[0]["_provenance"]
    assert prov["spec_hash"] == spec.spec_hash() and prov["run_id"] == manifest.run_id

    # Raw identifiers and unrequested fields never reach disk.
    for f in (tmp_path / "data").rglob("*"):
        if f.is_file():
            blob = f.read_bytes()
            assert b"UCviewer1" not in blob and b"@viewer_one" not in blob

    m = json.loads((tmp_path / "data" / "_manifests" / f"{manifest.run_id}.json").read_text())
    assert m["spec_hash"] == spec.spec_hash()
    assert (tmp_path / "state" / "manifests" / f"{manifest.run_id}.json").exists()

    # Second run: everything already done or deduplicated.
    m2 = await run(
        spec,
        cfg,
        rules,
        policy,
        base_dir=tmp_path,
        today=TODAY,
        collector_factory=yt_factory(),
        allow_pending_irb=True,
    )
    assert m2.sources[0].records == {}


async def test_end_to_end_telegram(tg_spec, rules, policy, tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CCT_PSEUDONYM_KEY", KEY_HEX)
    spec = local(
        mutate(tg_spec, **{"project.irb": {"status": "approved", "protocol_id": "X"}}), tmp_path
    )
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    manifest = await run(
        spec, cfg, rules, policy, base_dir=tmp_path, today=TODAY, collector_factory=tg_factory()
    )
    assert manifest.sources[0].records == {"message": 4}
    rows = pq.read_table(manifest.outputs[0]).to_pylist()
    by_id = {r["message_id"]: r for r in rows}
    assert by_id[15]["author_id"] == pseudonym(bytes(range(32)), "telegram", "4242")
    assert by_id[14]["fwd_from_id"] == pseudonym(bytes(range(32)), "telegram", "7777")
    assert "author_signature" not in by_id[11]  # not requested -> minimized away
    assert str(rows[0]["date"].tzinfo) == "UTC"

    # Retention: platform deletion of message 14 is honored.
    async def deleting_factory(sc, rules, spec, state):
        return TelegramCollector(SessionPool([FakeClient(deleted={14})]))

    res = await retention_maintenance(
        spec,
        cfg,
        rules,
        base_dir=tmp_path,
        check_deletions=True,
        today=TODAY,
        collector_factory=deleting_factory,
    )
    assert res["deleted:telegram"].removed_records == 1
    ids = pq.read_table(manifest.outputs[0])["message_id"].to_pylist()
    assert 14 not in ids


async def test_pending_irb_blocks_run(tg_spec, rules, policy, tmp_path: Path) -> None:
    spec = local(tg_spec, tmp_path)
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    with pytest.raises(IRBNotCleared):
        await run(
            spec, cfg, rules, policy, base_dir=tmp_path, today=TODAY, collector_factory=tg_factory()
        )
    assert not (tmp_path / "data").exists()


async def test_stale_spec_refused(tg_spec, rules, policy, tmp_path: Path) -> None:
    spec = local(tg_spec, tmp_path)
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    changed = mutate(spec, **{"retention.delete_after_days": 100})
    with pytest.raises(StaleBuild, match="spec changed"):
        await run(
            changed,
            cfg,
            rules,
            policy,
            base_dir=tmp_path,
            today=TODAY,
            collector_factory=tg_factory(),
            allow_pending_irb=True,
        )


async def test_changed_rules_refused(tg_spec, rules, policy, tmp_path: Path) -> None:
    spec = local(tg_spec, tmp_path)
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    edited = load_all_platform_rules(RULES_DIR)
    edited["telegram"].file_sha256 = "0" * 64
    with pytest.raises(StaleBuild, match="rules changed"):
        await run(
            spec,
            cfg,
            edited,
            policy,
            base_dir=tmp_path,
            today=TODAY,
            collector_factory=tg_factory(),
            allow_pending_irb=True,
        )


async def test_compliance_rechecked_at_run(tg_spec, rules, policy, tmp_path: Path) -> None:
    spec = local(tg_spec, tmp_path)
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    with pytest.raises(BuildBlocked):
        await run(
            spec,
            cfg,
            rules,
            None,
            base_dir=tmp_path,
            today=TODAY,
            collector_factory=tg_factory(),
            allow_pending_irb=True,
        )


async def test_collector_start_failure_is_recorded(tg_spec, rules, policy, tmp_path: Path) -> None:
    from cct.collectors.base import CollectorUnavailable

    async def broken(sc, rules, spec, state):
        raise CollectorUnavailable("CCT_TELEGRAM_SESSIONS is empty")

    spec = local(tg_spec, tmp_path)
    cfg = build(spec, rules, policy, TODAY, state_dir="state")
    m = await run(
        spec,
        cfg,
        rules,
        policy,
        base_dir=tmp_path,
        today=TODAY,
        collector_factory=broken,
        allow_pending_irb=True,
    )
    assert m.status == "failed" and "SESSIONS" in m.errors[0]
    runs = StateStore(tmp_path / "state" / "state.sqlite").runs()
    assert runs[-1]["status"] == "failed"


# ---------------------------------------------------- deletion-lookup vault (Bluesky)
class FakeBluesky:
    """Yields two posts with DID-bearing URIs; `exists` answers from a set of live URIs."""

    def __init__(self, live: set[str] | None = None) -> None:
        self.live = live
        self.asked: list[str] = []

    async def collect(self, ctx):
        from cct.collectors.bluesky.collector import BlueskyCollector

        for n in (1, 2):
            yield BlueskyCollector._post_record(
                {
                    "uri": f"at://did:plc:alice/app.bsky.feed.post/{n}",
                    "cid": f"c{n}",
                    "author": {"did": "did:plc:alice", "handle": "alice.example"},
                    "record": {"text": f"post {n}", "createdAt": "2026-02-01T00:00:00Z"},
                    "indexedAt": "2026-02-01T00:00:01Z",
                }
            )

    async def exists(self, keys: list[str]) -> set[str]:
        self.asked += keys
        return {k for k in keys if self.live is None or k in self.live}

    async def aclose(self) -> None:
        return None


async def test_bluesky_vault_end_to_end(rules, policy, tmp_path: Path, monkeypatch) -> None:
    import os
    import stat

    from cct.core.spec import load_spec
    from cct.stages.vault import LookupVault
    from tests.conftest import EXAMPLES

    monkeypatch.setenv("CCT_PSEUDONYM_KEY", KEY_HEX)
    spec = local(
        mutate(
            load_spec(EXAMPLES / "bluesky_pilot.yaml"),
            **{"project.irb": {"status": "approved", "protocol_id": "X"}},
        ),
        tmp_path,
    )
    cfg = build(spec, rules, policy, TODAY, state_dir="state", key_path=str(tmp_path / "k.key"))
    assert cfg.vault_path == str(tmp_path / "k.key.vault.sqlite")

    async def factory(sc, r, s, state):
        return FakeBluesky()

    manifest = await run(
        spec, cfg, rules, policy, base_dir=tmp_path, today=TODAY, collector_factory=factory
    )
    assert manifest.sources[0].records == {"post": 2}

    # No raw DID anywhere in the dataset or the state store; it lives only in the vault.
    for out in manifest.outputs:
        assert b"did:plc:alice" not in Path(out).read_bytes()
    assert b"did:plc:alice" not in (tmp_path / "state" / "state.sqlite").read_bytes()
    vault_file = Path(cfg.vault_path)
    assert stat.S_IMODE(os.stat(vault_file).st_mode) == 0o600
    v = LookupVault(vault_file)
    assert v.count() == 2
    v.close()

    # Post 2 is deleted on Bluesky: the vault resolves keys, the deletion is honored.
    checker = FakeBluesky(live={"bluesky:post:at://did:plc:alice/app.bsky.feed.post/1"})

    async def deleting(sc, r, s, state):
        return checker

    res = await retention_maintenance(
        spec,
        cfg,
        rules,
        base_dir=tmp_path,
        check_deletions=True,
        today=TODAY,
        collector_factory=deleting,
    )
    assert res["deleted:bluesky"].removed_records == 1
    assert res["deleted:bluesky"].unverifiable_records == 0
    assert all(k.startswith("bluesky:post:at://") for k in checker.asked)
    v = LookupVault(vault_file)
    assert v.count() == 1  # the deleted post's original key is gone from the vault too
    v.close()

    # Retention expiry removes the data and the remaining vault entry.
    from datetime import timedelta

    await retention_maintenance(
        spec,
        cfg,
        rules,
        base_dir=tmp_path,
        check_deletions=False,
        today=TODAY + timedelta(days=spec.retention.delete_after_days + 1),
    )
    v = LookupVault(vault_file)
    assert v.count() == 0
    v.close()


def test_vault_refused_inside_output_dir(tmp_path: Path) -> None:
    from cct.stages.vault import LookupVault, VaultError

    with pytest.raises(VaultError):
        LookupVault(tmp_path / "data" / "v.sqlite", forbidden_parent=tmp_path / "data")
