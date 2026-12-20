from __future__ import annotations

import re
from pathlib import Path

from cct.core.compliance import check
from cct.docs_gen.render import DRAFT_HEADER, render_documents, write_documents
from tests.conftest import TODAY, mutate


def docs_for(spec, rules, policy):
    return render_documents(spec, rules, policy, check(spec, rules, policy, TODAY), TODAY)


def test_all_documents_carry_draft_header(yt_spec, rules, policy) -> None:
    docs = docs_for(yt_spec, rules, policy)
    assert set(docs) == {"irb_protocol", "dmp", "methods"}
    for text in docs.values():
        assert text.startswith(DRAFT_HEADER)
        assert "DRAFT FOR IRB REVIEW" in text


def test_never_claims_approval_when_pending(yt_spec, rules, policy) -> None:
    for text in docs_for(yt_spec, rules, policy).values():
        body = text.replace(DRAFT_HEADER, "")
        assert not re.search(r"\bapproved by\b", body, re.I)
        assert "has been approved" not in body.lower()


def test_methods_reflects_recorded_irb_status(tg_spec, rules, policy) -> None:
    spec = mutate(tg_spec, **{"project.irb": {"status": "exempt", "protocol_id": "IRB-9"}})
    methods = docs_for(spec, rules, policy)["methods"]
    assert "determined exempt by" in methods and "IRB-9" in methods
    assert "Confirm this wording" in methods


def test_irb_protocol_content(yt_spec, rules, policy) -> None:
    irb = docs_for(yt_spec, rules, policy)["irb_protocol"]
    assert "`author_channel_id` (pseudonymized)" in irb
    assert "HMAC-SHA256" in irb
    assert "@examplenews" in irb
    assert "30 days" in irb
    assert "minors are included" in irb
    assert "audiovisual content" in irb  # platform restriction carried from rules


def test_dmp_content(tg_spec, rules, policy) -> None:
    dmp = docs_for(tg_spec, rules, policy)["dmp"]
    assert "730 days" in dmp
    assert "ml_training" in dmp
    assert "_provenance" in dmp


def test_write_documents(tg_spec, rules, policy, tmp_path: Path) -> None:
    paths = write_documents(docs_for(tg_spec, rules, policy), tmp_path / "docs")
    assert sorted(p.name for p in paths) == ["dmp.md", "irb_protocol.md", "methods.md"]


def test_vault_is_disclosed_in_documents(rules, policy) -> None:
    from cct.core.spec import load_spec
    from tests.conftest import EXAMPLES

    spec = load_spec(EXAMPLES / "bluesky_pilot.yaml")
    docs = render_documents(spec, rules, policy, check(spec, rules, policy, TODAY), TODAY)
    assert "Deletion-lookup vault" in docs["dmp"]
    assert "Raw identifiers are never written to disk" not in docs["irb_protocol"]
    assert "deletion-lookup file" in docs["irb_protocol"]
    assert "Raw identifiers were never stored." not in docs["methods"]
    assert "platform.\nEvery record" in docs["methods"]


def test_no_vault_text_without_vault(tg_spec, rules, policy) -> None:
    docs = docs_for(tg_spec, rules, policy)
    assert "vault" not in docs["dmp"].lower()
    assert "Raw identifiers were never stored.\nEvery record" in docs["methods"]
