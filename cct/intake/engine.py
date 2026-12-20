"""Intake engine: walks questions.yaml and produces a ProjectSpec draft.

The engine is I/O-free: an `Asker` callable supplies raw answers (interactive prompt,
answers file, or tests). Platform-specific choices come from the rules files.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date
from importlib import resources
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from cct.core.rules import InstitutionPolicy, PlatformRules
from cct.core.spec import ProjectSpec

Scope = Literal["project", "source", "target_kind", "record_type"]
QType = Literal["text", "bool", "choice", "multi", "list", "date", "int"]


class Condition(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    question: str
    equals: Any = None
    in_: list[Any] | None = Field(default=None, alias="in")
    truthy: bool | None = None

    def holds(self, value: Any) -> bool:
        if self.truthy is not None:
            return bool(value) == self.truthy
        if self.in_ is not None:
            return value in self.in_
        return bool(value == self.equals)


class Question(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    scope: Scope = "project"
    type: QType
    path: str | None
    prompt: str
    help: str | None = None
    default: Any = None
    default_from: str | None = None
    choices: list[Any] | None = None
    choices_from: str | None = None
    when: Condition | None = None
    only_if: str | None = None
    skip_if_empty: str | None = None
    skip_if_no_choices: bool = False
    required: bool = False
    # For dates: the answer may not be earlier than this other question's answer.
    not_before: str | None = None
    on_true: list[dict[str, str]] = Field(default_factory=list)


class QuestionBank(BaseModel):
    version: int
    questions: list[Question]


def load_question_bank(text: str | None = None) -> QuestionBank:
    if text is None:
        text = resources.files("cct.intake").joinpath("questions.yaml").read_text("utf-8")
    return QuestionBank.model_validate(yaml.safe_load(text))


@dataclass
class Prompt:
    """A question rendered for one scope, ready to show to a person (or an LLM)."""

    key: str
    id: str
    type: QType
    text: str
    choices: list[str] | None
    default: Any
    help: str | None
    required: bool = False
    not_before: Any = None  # earliest allowed date (another answer), if any


Asker = Callable[[Prompt], Any]


class IntakeError(Exception):
    pass


@dataclass
class _Scope:
    platform: str | None = None
    kind: str | None = None
    rtype: str | None = None

    def key(self, qid: str) -> str:
        parts = [p for p in (self.platform, self.kind or self.rtype) if p]
        return ".".join([*parts, qid])


@dataclass
class IntakeSession:
    rules: Mapping[str, PlatformRules]
    bank: QuestionBank
    asker: Asker
    policy_lookup: Callable[[str], InstitutionPolicy | None] = lambda _: None
    max_attempts: int = 3
    answers: dict[str, Any] = field(default_factory=dict)
    spec: dict[str, Any] = field(default_factory=dict)
    sources: dict[str, dict[str, Any]] = field(default_factory=dict)

    # ----------------------------------------------------------------- run
    def run(self) -> ProjectSpec:
        qs = self.bank.questions
        i = 0
        while i < len(qs):
            if qs[i].scope == "project":
                self._ask(qs[i], _Scope())
                i += 1
                continue
            j = i
            while j < len(qs) and qs[j].scope != "project":
                j += 1
            self._platform_block(qs[i:j])
            i = j
        self.spec["sources"] = [self._finish_source(p, s) for p, s in self.sources.items()]
        self.spec.setdefault("spec_version", 1)
        return ProjectSpec.model_validate(self.spec)

    def _platform_block(self, block: list[Question]) -> None:
        for platform in self.answers.get("platforms") or []:
            rules = self.rules[platform]
            self.sources.setdefault(platform, {"platform": platform, "targets": {}, "fields": {}})
            k = 0
            while k < len(block):
                q = block[k]
                if q.scope == "source":
                    self._ask(q, _Scope(platform=platform))
                    k += 1
                elif q.scope == "target_kind":
                    for kind in rules.target_kinds:
                        self._ask(q, _Scope(platform=platform, kind=kind))
                    k += 1
                else:  # record_type: ask the consecutive group per record type
                    m = k
                    while m < len(block) and block[m].scope == "record_type":
                        m += 1
                    for rtype in rules.record_types:
                        for rq in block[k:m]:
                            self._ask(rq, _Scope(platform=platform, rtype=rtype))
                    k = m

    def _finish_source(self, platform: str, src: dict[str, Any]) -> dict[str, Any]:
        src["targets"] = {k: v for k, v in src["targets"].items() if v}
        return src

    # ----------------------------------------------------------- helpers
    def _rules(self, sc: _Scope) -> PlatformRules | None:
        return self.rules.get(sc.platform) if sc.platform else None

    def _lookup(self, qid: str, sc: _Scope) -> Any:
        for key in (sc.key(qid), _Scope(platform=sc.platform).key(qid), qid):
            if key in self.answers:
                return self.answers[key]
        return None

    def _derived(self, name: str, sc: _Scope) -> Any:
        r = self._rules(sc)
        if name == "active_platforms":
            return sorted(p for p, pr in self.rules.items() if pr.status == "active")
        if name == "programs":
            return ["none", *sorted(r.programs)] if r and r.programs else []
        if name == "is_default_record_type":
            return bool(r and sc.rtype == r.default_record_type)
        if name in ("non_identifier_fields", "identifier_fields") and r and sc.rtype:
            rt = r.record_types[sc.rtype]
            if name == "identifier_fields":
                return list(rt.identifier_fields)
            return [f for f in rt.allowed_fields if f not in rt.identifier_fields]
        if name == "max_retention_days":
            caps: list[int] = [
                d
                for p in self.answers.get("platforms") or []
                if (d := self.rules[p].retention.max_days) is not None
            ]
            policy = self.policy_lookup(self.answers.get("institution") or "")
            if policy and policy.max_retention_days:
                caps.append(policy.max_retention_days)
            return min(caps) if caps else 365
        if name == "has_quota":
            return bool(r and r.limits.daily_quota_units is not None)
        if name == "identifiers_selected":
            return bool(self.spec.get("privacy", {}).get("pseudonymize"))
        if name == "named_accounts_permitted":
            # The rules permit naming, and a nameable identifier field is being pseudonymized.
            if not r or not r.named_accounts.permitted or not sc.platform:
                return False
            pseudo = set(self.spec.get("privacy", {}).get("pseudonymize") or [])
            fields = self.sources.get(sc.platform, {}).get("fields", {})
            return any(
                f in pseudo and f in r.record_types[t].named_account_fields
                for t, fl in fields.items()
                if t in r.record_types
                for f in fl
            )
        if name == "named_accounts_listed":
            accounts = self.spec.get("privacy", {}).get("named_accounts", {}).get("accounts", {})
            return any(accounts.values())
        raise IntakeError(f"unknown derived value {name!r}")

    def _fmt(self, text: str, sc: _Scope) -> str:
        ids = self._derived("identifier_fields", sc) if sc.rtype else []
        return text.format(
            platform=sc.platform or "",
            kind=sc.kind or "",
            rtype=sc.rtype or "",
            identifier_fields=", ".join(ids),
        )

    # -------------------------------------------------------------- asking
    def _ask(self, q: Question, sc: _Scope) -> None:
        if q.when and not q.when.holds(self._lookup(q.when.question, sc)):
            return
        if q.only_if and not self._derived(q.only_if, sc):
            return
        if q.skip_if_empty and not self._derived(q.skip_if_empty, sc):
            return
        choices = (
            q.choices
            if q.choices is not None
            else (self._derived(q.choices_from, sc) if q.choices_from else None)
        )
        if q.skip_if_no_choices and not choices:
            return
        default = self._derived(q.default_from, sc) if q.default_from else q.default
        required, help_text = q.required, q.help
        if q.scope == "target_kind" and self._needs_target(sc):
            required = True
            help_text = f"{sc.platform} needs at least one target; this is its last target type."
        prompt = Prompt(
            key=sc.key(q.id),
            id=q.id,
            type=q.type,
            text=self._fmt(q.prompt, sc),
            choices=[str(c) for c in choices] if choices else None,
            default=default,
            help=help_text,
            required=required,
            not_before=self._lookup(q.not_before, sc) if q.not_before else None,
        )
        for _ in range(self.max_attempts):
            raw = self.asker(prompt)
            try:
                value = check_answer(prompt, raw)
                break
            except ValueError as exc:
                prompt.help = f"{exc}. {q.help or ''}".strip()
        else:
            raise IntakeError(f"no valid answer for {prompt.key}")
        self.answers[prompt.key] = value
        if q.path:
            self._store(q.path, value, sc)
        if q.type == "bool" and value:
            for effect in q.on_true:
                for target in effect.values():
                    ids = self._derived("identifier_fields", sc)
                    for f in ids:
                        lst = self._list_at(target, sc)
                        if f not in lst:
                            lst.append(f)

    def _needs_target(self, sc: _Scope) -> bool:
        """True when this is the platform's last target kind and none has targets yet."""
        rules = self._rules(sc)
        if rules is None or not sc.platform or sc.kind != list(rules.target_kinds)[-1]:
            return False
        return not any(self.sources[sc.platform]["targets"].values())

    def _store(self, path: str, value: Any, sc: _Scope) -> None:
        if path == "source.access_program" and value == "none":
            value = None
        if path == "population.includes_minors":
            value = {"yes": True, "no": False}.get(value, "unknown")
        path = path.format(kind=sc.kind or "", platform=sc.platform or "")
        if path == "record.fields":
            assert sc.platform and sc.rtype
            self.sources[sc.platform]["fields"][sc.rtype] = list(value or [])
            return
        if path.startswith("source."):
            assert sc.platform
            _set(self.sources[sc.platform], path.removeprefix("source."), value)
        else:
            _set(self.spec, path, value)

    def _list_at(self, path: str, sc: _Scope) -> list[Any]:
        if path == "record.fields":
            assert sc.platform and sc.rtype
            fields: list[Any] = self.sources[sc.platform]["fields"].setdefault(sc.rtype, [])
            return fields
        node: Any = self.spec
        parts = path.split(".")
        for p in parts[:-1]:
            node = node.setdefault(p, {})
        lst: list[Any] = node.setdefault(parts[-1], [])
        return lst


def _set(root: dict[str, Any], dotted: str, value: Any) -> None:
    parts = dotted.split(".")
    node = root
    for p in parts[:-1]:
        node = node.setdefault(p, {})
    node[parts[-1]] = value


def check_answer(prompt: Prompt, raw: Any) -> Any:
    """Parse an answer and apply the prompt's own constraints (required, date order)."""
    value = parse_answer(prompt.type, raw, prompt.default, prompt.choices)
    if prompt.required and value in (None, "", []):
        raise ValueError("an answer is required here")
    floor = prompt.not_before
    if floor and value and prompt.type == "date" and str(value) < str(floor):
        raise ValueError(f"the end date can't be before the start date ({floor})")
    return value


def parse_answer(qtype: QType, raw: Any, default: Any, choices: list[str] | None) -> Any:
    """Parse a raw answer. Empty input means the default."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        if default is None and qtype in ("text", "date", "int", "choice"):
            return None
        raw = default
        if raw is None:
            return [] if qtype in ("multi", "list") else None
    if qtype == "text":
        return str(raw).strip()
    if qtype == "bool":
        if isinstance(raw, bool):
            return raw
        s = str(raw).strip().lower()
        if s in ("y", "yes", "true", "1"):
            return True
        if s in ("n", "no", "false", "0"):
            return False
        raise ValueError("answer yes or no")
    if qtype == "int":
        try:
            return int(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError("enter a whole number") from exc
    if qtype == "date":
        if isinstance(raw, date):
            return raw.isoformat()
        try:
            return date.fromisoformat(str(raw).strip()).isoformat()
        except ValueError as exc:
            raise ValueError("enter a date as YYYY-MM-DD") from exc
    if qtype in ("list", "multi"):
        items = raw if isinstance(raw, list) else [s.strip() for s in str(raw).split(",")]
        items = [str(s).strip() for s in items if str(s).strip()]
        if qtype == "multi" and choices is not None:
            bad = [s for s in items if s not in choices]
            if bad:
                raise ValueError(f"not a valid choice: {bad}; choose from {choices}")
        return items
    if qtype == "choice":
        s = str(raw).strip()
        if choices is not None and s not in choices:
            raise ValueError(f"choose one of {choices}")
        return s
    raise ValueError(f"unknown question type {qtype}")
