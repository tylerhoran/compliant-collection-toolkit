"""Record a person's sign-off on a platform rules file (`cct rules approve|revoke`).

Edits are textual and append-only so the file's comments and citations survive: the
`status:` and `last_reviewed:` lines are rewritten, and a review entry is appended to the
`reviews:` list at the end of the file. The result is re-validated before it is kept.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from typing import Literal

import yaml

from cct.core.rules import load_platform_rules, rules_content_sha256

Decision = Literal["approved", "revoked"]
_PLACEHOLDER_NAMES = {"your full name", "full name", "name", "your name", "reviewer"}


class ReviewError(ValueError):
    pass


def record_review(path: Path, decision: Decision, reviewer: str, note: str, today: date) -> None:
    reviewer, note = reviewer.strip(), " ".join(note.split())
    if len(reviewer) < 2:
        raise ReviewError("--reviewer must name the person who reviewed the terms")
    if len(note) < 10:
        raise ReviewError("--note must say what was reviewed and concluded (10+ characters)")
    if reviewer.lower() in _PLACEHOLDER_NAMES or note.endswith(("...", "…")):
        raise ReviewError("replace the example placeholders with your real name and conclusions")
    original = path.read_text(encoding="utf-8")
    text = original
    status = "active" if decision == "approved" else "needs_review"
    text, n = re.subn(r"(?m)^status:\s*\S+\s*$", f"status: {status}", text, count=1)
    if n != 1:
        raise ReviewError(f"{path.name}: no top-level 'status:' line")
    text = re.sub(
        r"(?m)^last_reviewed:\s*\S+", f"last_reviewed: {today.isoformat()}", text, count=1
    )
    if re.search(r"(?m)^reviews:\s*\[\]\s*$", text):
        text = re.sub(r"(?m)^reviews:\s*\[\]\s*$", "reviews:", text)
    elif not re.search(r"(?m)^reviews:\s*$", text):
        text = (
            text.rstrip("\n")
            + "\n\n# Sign-off history (append-only; written by `cct rules approve|revoke`).\n"
            + "reviews:\n"
        )
    elif not _reviews_is_last(text):
        raise ReviewError(f"{path.name}: 'reviews:' must be the last top-level key")
    # Pin the exact content the reviewer is signing (everything except the reviews block, after
    # the status/last_reviewed rewrite above). Any later edit makes this sign-off stale.
    entry = yaml.safe_dump(
        [
            {
                "decision": decision,
                "reviewer": reviewer,
                "date": today,
                "note": note,
                "content_sha256": rules_content_sha256(text),
            }
        ],
        sort_keys=False,
        allow_unicode=True,
        width=1000,
    )
    text = text.rstrip("\n") + "\n" + "".join(f"  {line}\n" for line in entry.splitlines())
    path.write_text(text, encoding="utf-8")
    try:
        rules = load_platform_rules(path)
        if rules.reviews[-1].decision != decision or rules.status != status:
            raise ReviewError("review was not recorded as expected")
        if decision == "approved" and rules.signoff_state != "pinned":
            raise ReviewError("sign-off was not pinned to the file content")
    except Exception:
        path.write_text(original, encoding="utf-8")
        raise


def _reviews_is_last(text: str) -> bool:
    tail = text[re.search(r"(?m)^reviews:\s*$", text).end() :]  # type: ignore[union-attr]
    return not re.search(r"(?m)^[A-Za-z_]", tail)
