"""Named institutional accounts: spec option, rules gate, compliance, pseudonymize, build, run."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from cct.assembler.build import build
from cct.assembler.runtime import run
from cct.core.compliance import Severity, check
from cct.core.named import named_set, normalize_listed, normalize_value
from cct.core.rules import PlatformRules, validate_rules_file
from cct.core.spec import ProjectSpec
from cct.docs_gen.render import render_documents
from cct.stages.pseudonymize import PseudonymizeStage, pseudonym
from tests.collectors.test_telegram import FakeClient
from tests.conftest import TODAY, mutate
from tests.helpers import make_ctx

E, W, Q = Severity.ERROR, Severity.WARNING, Severity.QUESTION
KEY = bytes(range(32))
TG_FIELDS = [
    "message_id",
    "channel_id",
    "date",
    "text",
    "author_id",
    "fwd_from_id",
    "is_forward",
    "fwd_from_kind",
    "fwd_from_source",
    "fwd_from_post_id",
    "fwd_from_date",
    "urls",
]


def named(spec: ProjectSpec, accounts: dict[str, list[str]], why: str | None = "Outlets.") -> Any:
    return mutate(spec, **{"privacy.named_accounts": {"justification": why, "accounts": accounts}})


@pytest.fixture
def tg_named(tg_spec: ProjectSpec) -> ProjectSpec:
    spec = mutate(
        tg_spec,
        **{
            "sources.0.fields": TG_FIELDS,
            "privacy.pseudonymize": ["author_id", "fwd_from_id", "fwd_from_source"],
        },
    )
    return named(spec, {"telegram": ["@otherchan"]})


# ------------------------------------------------------------------ normalization
def test_normalization_is_exact_and_kind_safe() -> None:
    assert normalize_listed("telegram", "@KyivIndependent_official") == "kyivindependent_official"
    assert normalize_listed("telegram", "https://t.me/BBCRussian") == "bbcrussian"
    assert normalize_listed("telegram", "1234") == "-1001234"  # bare id = channel id
    assert normalize_listed("telegram", "two words") is None
    # A user id in a record never expands, so it cannot equal a listed channel id.
    assert normalize_value("telegram", "1234") == "1234"
    assert normalize_value("telegram", "hidden:otherchan") not in named_set(
        "telegram", ["otherchan"]
    )
    assert normalize_listed("bluesky", "@APNews.com") == "apnews.com"
    assert normalize_value("bluesky", "at://did:plc:abc/app.bsky.feed.post/1") == "did:plc:abc"
    assert normalize_listed("youtube", "@BBCNews") == "bbcnews"


def test_spec_hash_unchanged_without_named_accounts(tg_spec: ProjectSpec) -> None:
    assert "named_accounts" not in tg_spec.canonical_json()
    with_list = named(tg_spec, {"telegram": ["@a_chan"]})
    assert with_list.spec_hash() != tg_spec.spec_hash()
    with pytest.raises(ValidationError):
        mutate(tg_spec, **{"privacy.named_accounts": {"accounts": {"x": "not-a-list"}}})


# ------------------------------------------------------------------------- rules
def test_rules_gate_defaults_closed_and_needs_citation(rules: dict[str, PlatformRules]) -> None:
    assert rules["telegram"].named_accounts.permitted
    assert rules["bluesky"].named_accounts.permitted
    assert not rules["youtube"].named_accounts.permitted
    assert not rules["reddit"].named_accounts.permitted  # absent -> not permitted
    tg = rules["telegram"].model_copy(deep=True)
    tg.citations.pop("named_accounts.permitted")
    assert any(
        "named_accounts.permitted has no citation" in p for p in validate_rules_file(tg, TODAY)
    )
    with pytest.raises(ValidationError, match="named_account_fields not in identifier_fields"):
        PlatformRules.model_validate(
            {
                **rules["telegram"].model_dump(exclude={"record_types"}),
                "record_types": {
                    "message": {
                        "key_fields": ["message_id"],
                        "allowed_fields": ["message_id", "text"],
                        "named_account_fields": ["text"],
                    }
                },
            }
        )


def test_every_new_identifier_field_is_pseudonymizable(rules: dict[str, PlatformRules]) -> None:
    tg = rules["telegram"].record_types["message"]
    assert "fwd_from_source" in tg.identifier_fields and tg.named_account_fields == [
        "fwd_from_source"
    ]
    bs = rules["bluesky"].record_types["post"]
    for f in (
        "quote_author_did",
        "quote_author_handle",
        "reply_parent_author_did",
        "reply_root_author_did",
        "reposted_by_did",
        "reposted_by_handle",
    ):
        assert f in bs.identifier_fields and f in bs.named_account_fields
    for p, rtype in (("telegram", "message"), ("bluesky", "post"), ("youtube", "video")):
        assert "urls" in rules[p].record_types[rtype].free_text_fields


# -------------------------------------------------------------------- compliance
def test_named_accounts_compliance(tg_named, rules, policy) -> None:
    report = check(tg_named, rules, policy, TODAY)
    assert report.ok, report.errors
    assert "named_accounts_irb_review" in report.codes(W)
    assert "named_accounts_confirm" in report.codes(Q)

    unjustified = named(tg_named, {"telegram": ["@otherchan"]}, why=" ")
    assert "named_accounts_unjustified" in check(unjustified, rules, policy, TODAY).codes(E)

    yt = named(tg_named, {"telegram": ["@otherchan"], "youtube": ["@BBCNews"]})
    codes = check(yt, rules, policy, TODAY)
    assert "named_accounts_not_permitted" in codes.codes(E)
    assert "youtube" in next(
        f.path for f in codes.errors if f.code == "named_accounts_not_permitted"
    )

    bad = named(tg_named, {"telegram": ["two words"]})
    assert "named_account_invalid" in check(bad, rules, policy, TODAY).codes(E)

    unused = named(tg_named, {"telegram": ["@otherchan"], "bluesky": ["apnews.com"]})
    assert "named_accounts_unused" in check(unused, rules, policy, TODAY).codes(W)

    # fwd_from_source not collected: the list changes nothing.
    plain = named(
        mutate(tg_named, **{"sources.0.fields": ["message_id", "text"]}), {"telegram": ["@x_chan"]}
    )
    assert "named_accounts_no_effect" in check(plain, rules, policy, TODAY).codes(W)


def test_bluesky_non_domain_handle_warns(rules, policy) -> None:
    from tests.collectors.test_bluesky import make_spec

    spec = mutate(
        make_spec({"actors": ["apnews.com"]}, ["uri", "author_did", "author_handle"]),
        **{"privacy.pseudonymize": ["uri", "author_did", "author_handle"]},
    )
    ok = named(spec, {"bluesky": ["apnews.com", "did:plc:abc"]})
    assert "named_account_unverified" not in check(ok, rules, policy, TODAY).codes(W)
    weak = named(spec, {"bluesky": ["someone.bsky.social"]})
    assert "named_account_unverified" in check(weak, rules, policy, TODAY).codes(W)


# ------------------------------------------------------------------- pseudonymize
async def test_stage_keeps_only_listed_accounts_readable(tg_spec, rules) -> None:
    stage = PseudonymizeStage(
        KEY,
        "bluesky",
        ["author_handle", "author_did", "uri", "reposted_by_did"],
        named=sorted(named_set("bluesky", ["apnews.com"])),
        named_fields=["author_handle", "author_did", "uri"],
    )
    ctx = make_ctx(tg_spec, rules)
    ctx.named_aliases.add("did:plc:ap")  # learned by the collector: apnews.com -> did:plc:ap
    batch = [
        {
            "author_handle": "APNews.com",
            "author_did": "did:plc:ap",
            "uri": "at://did:plc:ap/app.bsky.feed.post/1",
            "reposted_by_did": "did:plc:ap",  # not a named_account_field here: still coded
        },
        {"author_handle": "person.bsky.social", "author_did": "did:plc:person", "uri": None},
    ]
    out = await stage.process(batch, ctx)
    assert out[0]["author_handle"] == "APNews.com" and out[0]["author_did"] == "did:plc:ap"
    assert out[0]["uri"] == "at://did:plc:ap/app.bsky.feed.post/1"
    assert out[0]["reposted_by_did"] == pseudonym(KEY, "bluesky", "did:plc:ap")
    assert out[1]["author_handle"] == pseudonym(KEY, "bluesky", "person.bsky.social")
    assert out[1]["author_did"] == pseudonym(KEY, "bluesky", "did:plc:person")
    # Without a named list, collector-learned aliases are ignored.
    plain = PseudonymizeStage(KEY, "bluesky", ["author_did"])
    rec = await plain.process([{"author_did": "did:plc:ap"}], ctx)
    assert rec[0]["author_did"].startswith("p_")


# ------------------------------------------------------------- build, run, docs
def test_build_passes_named_only_where_permitted(tg_named, rules, policy) -> None:
    cfg = build(tg_named, rules, policy, TODAY)
    pseudo = next(s for s in cfg.sources[0].stages if s.name == "pseudonymize")
    assert pseudo.params["named"] == ["otherchan"]
    assert pseudo.params["named_fields"] == ["fwd_from_source"]


async def test_run_names_listed_channel_and_codes_everyone_else(
    tg_named, rules, policy, tmp_path: Path, monkeypatch
) -> None:
    from cct.collectors.telegram.collector import SessionPool, TelegramCollector

    monkeypatch.setenv("CCT_PSEUDONYM_KEY", KEY.hex())
    spec = mutate(tg_named, **{"outputs.path": str(tmp_path / "data")})
    cfg = build(spec, rules, policy, TODAY, state_dir="state")

    async def factory(sc, r, s, state):
        return TelegramCollector(SessionPool([FakeClient()]))

    manifest = await run(
        spec,
        cfg,
        rules,
        policy,
        base_dir=tmp_path,
        today=TODAY,
        collector_factory=factory,
        allow_pending_irb=True,
    )
    assert manifest.named_accounts == {"telegram": ["@otherchan"]}
    assert manifest.named_accounts_justification == "Outlets."
    rows = {r["message_id"]: r for r in pq.read_table(manifest.outputs[0]).to_pylist()}
    assert rows[14]["fwd_from_source"] == "@otherchan"  # listed channel: readable
    assert rows[14]["fwd_from_id"] == pseudonym(KEY, "telegram", "7777")  # other field: coded
    assert rows[15]["fwd_from_source"] == pseudonym(KEY, "telegram", "5151")  # a user
    assert rows[16]["fwd_from_source"] == pseudonym(KEY, "telegram", "hidden:Anon Person")
    assert rows[15]["author_id"] == pseudonym(KEY, "telegram", "4242")


def test_docs_state_named_accounts(tg_named, rules, policy) -> None:
    report = check(tg_named, rules, policy, TODAY)
    docs = render_documents(tg_named, rules, policy, report, TODAY)
    for name in ("irb_protocol", "dmp", "methods"):
        assert "@otherchan" in docs[name], name
        assert "Outlets." in docs[name], name
