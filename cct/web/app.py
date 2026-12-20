"""Local web UI: catalog browser, spec checker, and offline collector demos.

Run with `cct web` (binds 127.0.0.1). The UI reads the same rules files, compliance engine,
assembler and docs generator as the CLI; it adds no collection logic. Demos replay synthetic
responses through the real collectors (see cct/demo); they never touch the network.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Annotated, Any

import markdown as md
import yaml
from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    PlainTextResponse,
    RedirectResponse,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import ValidationError

from cct import CATALOG_VERSION, __version__
from cct.assembler.build import build
from cct.catalog import COLLECTORS, STAGE_ORDER
from cct.core.compliance import Report, check
from cct.core.pipeline import RESERVED
from cct.core.rules import (
    REVIEW_FAIL_DAYS,
    REVIEW_WARN_DAYS,
    PlatformRules,
    find_policy,
    load_all_platform_rules,
)
from cct.core.spec import ProjectSpec
from cct.demo.runner import DemoResult, run_demo
from cct.demo.scenarios import load_scenarios
from cct.docs_gen.render import render_documents
from cct.study import persist as study_persist
from cct.study import runner as study_runner
from cct.study.charts import ON_TOPIC as CHART_ON_TOPIC
from cct.study.charts import OTHER as CHART_OTHER
from cct.study.charts import timeline_svg
from cct.study.presets import DEFAULT_PRESET, PRESETS
from cct.web import terminal
from cct.web.intake_chat import ChatState, IntakeChat, Message, assistant_status, display

HERE = Path(__file__).resolve().parent
EXAMPLES = Path(__file__).resolve().parents[2] / "examples" / "specs"

app = FastAPI(title="cct", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
templates = Jinja2Templates(directory=HERE / "templates")

_DEMO_CACHE: dict[str, DemoResult] = {}
_STUDY_CACHE: dict[str, study_runner.StudyResult] = {}
# Tests replace this with an offline collector factory; None means the real catalog collectors.
STUDY_COLLECTOR_FACTORY: Any = None
CHAT = IntakeChat(load_all_platform_rules, find_policy)
CHAT_COOKIE = "cct_intake"


# ----------------------------------------------------------------------------- helpers
def _today() -> date:
    return date.today()


def _md(text: str) -> str:
    return str(md.markdown(text, extensions=["tables", "fenced_code"]))


def _cell(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M")
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, (list, dict)):
        return json.dumps(v, default=str, ensure_ascii=False)
    return str(v)


templates.env.filters["md"] = _md
templates.env.filters["cell"] = _cell


def _static_version() -> str:
    """Content hash of the static files, appended to their URLs so browsers never keep a
    stale cached stylesheet after an update."""
    h = hashlib.sha256()
    for path in sorted((HERE / "static").rglob("*")):
        if path.is_file():
            h.update(path.read_bytes())
    return h.hexdigest()[:10]


def demo_enabled() -> bool:
    """Demo mode (`cct web --demo`): the scripted /terminal page and one-click examples."""
    return os.environ.get("CCT_WEB_DEMO") == "1"


templates.env.globals["demo_enabled"] = demo_enabled
templates.env.globals.update(
    version=__version__, catalog_version=CATALOG_VERSION, static_v=_static_version()
)

# ----------------------------------------------------------------- presentation copy
# Plain-language help for terms the UI shows. Presentation only: nothing here feeds the
# compliance engine, the assembler or the intake engine.
GLOSSARY: dict[str, str] = {
    "spec": "A project spec is a short YAML file describing your study: platforms, "
    "accounts or channels, fields, time window, privacy and retention choices. It is "
    "versioned and hashed so every run can be traced back to it.",
    "rules_file": "A machine-readable file per platform listing rate limits, allowed fields, "
    "retention and deletion obligations, each with a source link and a review date.",
    "active": "A person has reviewed this platform's current terms. Specs that use it can "
    "pass the compliance check.",
    "needs_review": "Nobody has yet reviewed this platform's current terms for research use. "
    "cct blocks every real build that uses it. Demos still run on synthetic data.",
    "record_type": "A kind of item a platform returns, such as a video, a comment or a post. "
    "Each has its own list of allowed fields.",
    "identifier": "A field that points to a person (an account ID or handle). It must be "
    "pseudonymized, or its raw retention justified and allowed.",
    "free_text": "Text written by users (captions, comments). It may contain names or contact "
    "details that pseudonymization cannot remove; your IRB may ask how you handle this.",
    "key": "The field that uniquely identifies a record; used to skip duplicates.",
    "pseudonymize": "Replace an identifier with a keyed one-way code (HMAC-SHA256) in memory, "
    "before anything is written. The same account always gets the same code, so analysis "
    "still works, but the raw ID never reaches disk. The key is stored outside the data.",
    "gap": "Something the collector could not get (a deleted video, a rate limit, a bad "
    "line). Gaps are recorded in the run manifest instead of silently dropped, so they can be "
    "reported in the paper.",
    "manifest": "A JSON file written with every run: spec hash, rules-file hashes, catalog and "
    "collector versions, timings, counts and known gaps. It is the run's provenance record.",
    "spec_hash": "A fingerprint of the spec. Any edit changes it, and `cct run` refuses to run "
    "a pipeline built from a different spec.",
    "synthetic": "The API responses in demos were written by the cct team. No real platform, "
    "network call, credential or person is involved.",
    "assembler": "Turns a spec that passed the check into a pipeline made only of vetted "
    "catalog components. It never writes new collection code.",
    "target_kind": "What you point the collector at: channels, accounts, hashtags, search "
    "queries, and so on, depending on the platform.",
    "dmp": "Data-management plan: how data is stored, protected, retained and deleted.",
}

STAGE_HELP: dict[str, str] = {
    "validate": "Checks each record against the collector's schema; invalid records become "
    "recorded gaps.",
    "project_fields": "Drops every field your spec did not ask for, in memory.",
    "pseudonymize": "Replaces identifiers with keyed one-way codes before anything is written.",
    "dedupe": "Skips records already written in this or earlier runs.",
    "provenance": "Stamps each record with the spec hash, versions, API version and "
    "collection time.",
    "sink": "Writes Parquet files (local disk, S3 or Azure) and registers retention timers.",
}

# Plain-language summaries for the verdict column of the demo matrix.
CODE_LABELS: dict[str, str] = {
    "platform_needs_review": "platform terms not yet reviewed",
    "platform_review_unsigned": "no person has signed off the platform rules",
    "platform_review_placeholder": "the sign-off still has example text, not a real review",
    "program_needs_review": "access program not yet reviewed",
    "rules_stale": "rules review is out of date",
    "irb_none": "no IRB submission",
    "retention_exceeds_platform": "keeps data longer than the platform allows",
    "field_not_allowed": "asks for a field the platform does not allow",
    "identifier_not_protected": "identifiers not pseudonymized",
}

# Intake sections, in the order the question bank asks them (keyed by question id).
INTAKE_SECTIONS: list[tuple[str, str, list[str]]] = [
    (
        "project",
        "Project & IRB",
        [
            "title",
            "research_question",
            "pi",
            "institution",
            "irb_status",
            "irb_protocol_id",
            "intended_uses",
        ],
    ),
    ("people", "People in the data", ["includes_minors", "regions"]),
    (
        "sources",
        "Platforms & fields",
        [
            "platforms",
            "targets",
            "window_start",
            "window_end",
            "access_program",
            "collect_type",
            "fields",
            "need_identifiers",
            "expected_items",
            "expected_children",
        ],
    ),
    (
        "privacy",
        "Privacy & retention",
        ["retain_raw", "raw_justification", "delete_after_days", "honor_deletions"],
    ),
    ("storage", "Storage", ["sink", "output_path"]),
]
_SECTION_OF = {qid: sec for sec, _, ids in INTAKE_SECTIONS for qid in ids}

QUESTION_LABELS: dict[str, str] = {
    "title": "Title",
    "research_question": "Research question",
    "pi": "Principal investigator",
    "institution": "Institution",
    "irb_status": "IRB status",
    "irb_protocol_id": "IRB protocol",
    "intended_uses": "Intended uses",
    "includes_minors": "May include minors",
    "regions": "Regions",
    "platforms": "Platforms",
    "targets": "targets",
    "window_start": "Window start",
    "window_end": "Window end",
    "access_program": "Access program",
    "collect_type": "collect",
    "fields": "fields",
    "need_identifiers": "account identifiers needed",
    "expected_items": "Items per target",
    "expected_children": "Comments per item",
    "retain_raw": "Keep raw identifiers",
    "raw_justification": "Justification",
    "delete_after_days": "Delete after (days)",
    "honor_deletions": "Honor platform deletions",
    "sink": "Storage",
    "output_path": "Output path",
}

TYPE_HINTS: dict[str, str] = {
    "bool": "Choose yes or no.",
    "choice": "Choose one.",
    "multi": "Tick all that apply, or type them separated by commas.",
    "list": "Separate several entries with commas.",
    "date": "A date, written YYYY-MM-DD.",
    "int": "A whole number.",
    "text": "",
}


def _platform_label(name: str) -> str:
    col = COLLECTORS.get(name)
    if col is None:
        return name.replace("_", " ").title()
    return str(col.display_name)


def _answer_label(key: str) -> str:
    """'youtube.comment.fields' -> 'YouTube · comment fields'."""
    *scope, qid = key.split(".")
    label = QUESTION_LABELS.get(qid, qid.replace("_", " "))
    if not scope:
        return label
    head = _platform_label(scope[0])
    rest = " ".join([*scope[1:], label]) if len(scope) > 1 else label
    return f"{head} · {rest[:1].upper() + rest[1:] if len(scope) == 1 else rest}"


def _answer_groups(state: ChatState) -> list[tuple[str, list[tuple[str, str, Any]]]]:
    """Recorded answers grouped by intake section: [(title, [(key, label, value)])]."""
    groups: dict[str, list[tuple[str, str, Any]]] = {sec: [] for sec, _, _ in INTAKE_SECTIONS}
    for key in state.order:
        qid = key.rsplit(".", 1)[-1]
        groups[_SECTION_OF.get(qid, "project")].append(
            (key, _answer_label(key), state.answers.get(key))
        )
    return [(title, groups[sec]) for sec, title, _ in INTAKE_SECTIONS if groups[sec]]


def _intake_steps(state: ChatState, current_id: str | None) -> list[dict[str, Any]]:
    """Stepper data: each section is done, current or upcoming."""
    done_secs = {_SECTION_OF.get(k.rsplit(".", 1)[-1], "project") for k in state.order}
    finished = state.spec is not None
    current = _SECTION_OF.get(current_id or "", "") if not finished else "review"
    order = [sec for sec, _, _ in INTAKE_SECTIONS] + ["review"]
    cur_idx = order.index(current) if current in order else -1
    steps = []
    for i, (sec, title) in enumerate(
        [(s, t) for s, t, _ in INTAKE_SECTIONS] + [("review", "Review & check")]
    ):
        if sec == current:
            st = "current"
        elif finished or (sec in done_secs and (cur_idx == -1 or i < cur_idx)):
            st = "done"
        else:
            st = "todo"
        steps.append({"key": sec, "title": title, "state": st})
    return steps


templates.env.filters["display"] = display
templates.env.filters["platform_label"] = _platform_label
templates.env.globals.update(
    glossary=GLOSSARY, stage_help=STAGE_HELP, code_labels=CODE_LABELS, type_hints=TYPE_HINTS
)


@dataclass
class PlatformCard:
    name: str
    display: str
    kind: str  # "api" | "import" | "rules-only"
    status: str
    age_days: int
    review_state: str  # ok | due | stale
    record_types: list[str]
    data_on_people: bool
    has_demo: bool
    rules: PlatformRules


def _ago(days: int) -> str:
    return "today" if days == 0 else f"{days} day{'s' if days != 1 else ''} ago"


templates.env.filters["ago"] = _ago


def _review_state(age: int) -> str:
    if age > REVIEW_FAIL_DAYS:
        return "stale"
    if age > REVIEW_WARN_DAYS:
        return "due"
    return "ok"


def _cards() -> list[PlatformCard]:
    rules = load_all_platform_rules()
    scenarios = load_scenarios()
    today = _today()
    cards: list[PlatformCard] = []
    for name, r in rules.items():
        col = COLLECTORS.get(name)
        if col is None:
            kind, display = "rules-only", name.replace("_", " ").title()
        else:
            display = col.display_name.replace(" (Zeeschuimer import)", "")
            kind = "import" if name.endswith("_import") else "api"
        age = r.age_days(today)
        cards.append(
            PlatformCard(
                name=name,
                display=display,
                kind=kind,
                status=r.status,
                age_days=age,
                review_state=_review_state(age),
                record_types=list(r.record_types),
                data_on_people=r.data_on_people,
                has_demo=name in scenarios,
                rules=r,
            )
        )
    order = {"api": 0, "import": 1, "rules-only": 2}
    cards.sort(key=lambda c: (order[c.kind], c.status != "active", c.display.lower()))
    return cards


def _spec_examples() -> dict[str, str]:
    """Example specs: passing ones by name, then known-bad ones as `blocked/<name>`."""
    if not EXAMPLES.exists():
        return {}
    out = {p.stem: p.read_text(encoding="utf-8") for p in sorted(EXAMPLES.glob("*.yaml"))}
    for p in sorted((EXAMPLES / "blocked").glob("*.yaml")):
        out[f"blocked/{p.stem}"] = p.read_text(encoding="utf-8")
    return out


def _evaluate(spec: ProjectSpec) -> dict[str, Any]:
    """Compliance report, build preview (if it passes) and draft docs for a spec."""
    rules = load_all_platform_rules()
    policy = find_policy(spec.project.institution)
    report: Report = check(spec, rules, policy, _today())
    result: dict[str, Any] = {"report": report, "policy": policy, "spec": spec}
    if report.ok:
        result["config"] = build(spec, rules, policy, _today())
    result["docs"] = render_documents(spec, rules, policy, report, _today())
    return result


def _spec_yaml(spec: ProjectSpec) -> str:
    return yaml.safe_dump(spec.model_dump(mode="json", exclude_none=True), sort_keys=False)


# ------------------------------------------------------------------------------ routes
def _stats(cards: list[PlatformCard]) -> dict[str, int]:
    return {
        "platforms": len(cards),
        "collectors": sum(c.kind != "rules-only" for c in cards),
        "active": sum(c.status == "active" for c in cards),
        "review": sum(c.status != "active" for c in cards),
        "demos": sum(c.has_demo for c in cards),
    }


@app.get("/", response_class=HTMLResponse)
def home(request: Request) -> HTMLResponse:
    cards = _cards()
    return templates.TemplateResponse(
        request,
        "home.html",
        {
            "stats": _stats(cards),
            "active": [c for c in cards if c.status == "active"],
            "stages": STAGE_ORDER,
        },
    )


@app.get("/catalog", response_class=HTMLResponse)
def catalog(request: Request) -> HTMLResponse:
    cards = _cards()
    return templates.TemplateResponse(
        request, "catalog.html", {"cards": cards, "stats": _stats(cards), "stages": STAGE_ORDER}
    )


@app.get("/platforms/{name}", response_class=HTMLResponse)
def platform(request: Request, name: str) -> HTMLResponse:
    card = next((c for c in _cards() if c.name == name), None)
    if card is None:
        raise HTTPException(404, f"unknown platform {name}")
    col = COLLECTORS.get(name)
    scenario = load_scenarios().get(name)
    return templates.TemplateResponse(
        request,
        "platform.html",
        {
            "card": card,
            "r": card.rules,
            "collector": col,
            "scenario": scenario,
            "demo": _DEMO_CACHE.get(name),
            "limits": card.rules.limits.model_dump(exclude_defaults=True),
            "retention": card.rules.retention.model_dump(exclude_defaults=True),
        },
    )


@app.post("/demo/{name}")
async def demo_run(name: str) -> RedirectResponse:
    scenario = load_scenarios().get(name)
    if scenario is None:
        raise HTTPException(404, f"no demo for {name}")
    _DEMO_CACHE[name] = await run_demo(scenario)
    return RedirectResponse(f"/demo/{name}", status_code=303)


@app.get("/demo/{name}", response_class=HTMLResponse)
async def demo_view(request: Request, name: str) -> HTMLResponse:
    scenario = load_scenarios().get(name)
    if scenario is None:
        raise HTTPException(404, f"no demo for {name}")
    result = _DEMO_CACHE.get(name)
    if result is None:
        result = _DEMO_CACHE[name] = await run_demo(scenario)
    rules = load_all_platform_rules()[name]
    pseudo = set(result.spec.privacy.pseudonymize)
    columns = {
        rtype: [c for c in (rows[0].keys() if rows else []) if c not in RESERVED]
        for rtype, rows in result.records.items()
    }
    return templates.TemplateResponse(
        request,
        "demo.html",
        {
            "res": result,
            "r": rules,
            "collector": COLLECTORS[name],
            "pseudo": pseudo,
            "columns": columns,
            "manifest_json": result.manifest.model_dump_json(indent=2) if result.manifest else "",
            "spec_yaml": yaml.safe_dump(
                result.spec.model_dump(mode="json", exclude_none=True), sort_keys=False
            ),
        },
    )


@app.get("/demos", response_class=HTMLResponse)
def demos(request: Request) -> HTMLResponse:
    cards = {c.name: c for c in _cards()}
    rows = [
        (cards[name], sc, _DEMO_CACHE.get(name))
        for name, sc in sorted(
            load_scenarios().items(), key=lambda kv: cards[kv[0]].display.lower()
        )
        if name in cards
    ]
    rows.sort(key=lambda r: (r[0].kind != "api", r[0].display.lower()))
    ran = [res for _, _, res in rows if res is not None]
    summary = {
        "ran": len(ran),
        "total": len(rows),
        "pass": sum(res.real_report.ok for res in ran),
        "blocked": sum(not res.real_report.ok for res in ran),
        "errors": sum(res.error is not None for res in ran),
        "needs_review": sum(
            any(e.code == "platform_needs_review" for e in res.real_report.errors) for res in ran
        ),
    }
    return templates.TemplateResponse(request, "demos.html", {"rows": rows, "summary": summary})


@app.post("/demos/run-all")
async def demos_run_all() -> RedirectResponse:
    for name, sc in load_scenarios().items():
        _DEMO_CACHE[name] = await run_demo(sc)
    return RedirectResponse("/demos", status_code=303)


# One-click examples on /check in demo mode: (example name, button label).
DEMO_EXAMPLES: list[tuple[str, str]] = [
    ("blocked/demo_blocked", "Load example: blocked spec"),
    ("demo_fixed", "Load example: fixed spec"),
]


@app.get("/check", response_class=HTMLResponse)
def check_form(request: Request, example: str | None = None, run: int = 0) -> HTMLResponse:
    """`run=1` (used by the demo buttons) loads the example and checks it in one step."""
    examples = _spec_examples()
    selected = example if example in examples else next(iter(examples), None)
    text = examples.get(selected or "", "")
    result: dict[str, Any] | None = None
    if run and example in examples:
        try:
            result = _evaluate(ProjectSpec.model_validate(yaml.safe_load(text) or {}))
        except (yaml.YAMLError, ValidationError) as exc:
            result = {"invalid": str(exc)}
    demo_examples = [(k, label) for k, label in DEMO_EXAMPLES if k in examples]
    return templates.TemplateResponse(
        request,
        "check.html",
        {
            "examples": examples,
            "selected": selected,
            "text": text,
            "result": result,
            "demo_examples": demo_examples if demo_enabled() else [],
        },
    )


@app.post("/check", response_class=HTMLResponse)
def check_submit(request: Request, spec_text: str = Form(...)) -> HTMLResponse:
    result: dict[str, Any] = {}
    try:
        spec = ProjectSpec.model_validate(yaml.safe_load(spec_text) or {})
    except (yaml.YAMLError, ValidationError) as exc:
        result["invalid"] = str(exc)
    else:
        result = _evaluate(spec)
    return templates.TemplateResponse(
        request,
        "check.html",
        {
            "examples": _spec_examples(),
            "selected": None,
            "text": spec_text,
            "result": result,
            "demo_examples": [],
        },
    )


@app.get("/how", response_class=HTMLResponse)
def how(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(request, "how.html", {"stages": STAGE_ORDER})


# ------------------------------------------------------------------------ chat intake
def _chat_redirect(state_id: str) -> RedirectResponse:
    resp = RedirectResponse("/intake", status_code=303)
    resp.set_cookie(CHAT_COOKIE, state_id, httponly=True, samesite="strict")
    return resp


@app.get("/intake", response_class=HTMLResponse)
def intake_page(request: Request) -> HTMLResponse:
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    prompt = CHAT.current(state)
    available, why = assistant_status()
    ctx: dict[str, Any] = {
        "state": state,
        "prompt": prompt,
        "answered": CHAT.progress(state),
        "groups": _answer_groups(state),
        "steps": _intake_steps(state, prompt.id if prompt else None),
        "section_ids": _SECTION_OF,
        "assist_available": available,
        "assist_why": why,
        "result": None,
    }
    if state.spec is not None:
        ctx["result"] = _evaluate(state.spec)
        ctx["spec_yaml"] = _spec_yaml(state.spec)
    resp = templates.TemplateResponse(request, "intake.html", ctx)
    resp.set_cookie(CHAT_COOKIE, state.id, httponly=True, samesite="strict")
    return resp


@app.post("/intake/reply")
def intake_reply(
    request: Request,
    text: str = Form(""),
    exact: str = Form(""),
    pick: Annotated[list[str] | None, Form()] = None,
) -> RedirectResponse:
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    if pick:
        text, exact = ", ".join(pick), "1"
    CHAT.reply(state, text, exact=bool(exact))
    return _chat_redirect(state.id)


@app.post("/intake/confirm")
def intake_confirm(request: Request, accept: str = Form(...)) -> RedirectResponse:
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    CHAT.confirm(state, accept == "yes")
    return _chat_redirect(state.id)


@app.post("/intake/undo")
def intake_undo(request: Request) -> RedirectResponse:
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    CHAT.undo(state)
    return _chat_redirect(state.id)


@app.post("/intake/revise")
def intake_revise(request: Request, key: str = Form(...)) -> RedirectResponse:
    """Go back to an earlier answer: it and every later answer are cleared, then re-asked."""
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    if key in state.order:
        cleared = 0
        while len(state.order) > state.order.index(key) + 1:
            later = state.order.pop()
            state.answers.pop(later, None)
            cleared += 1
        if cleared:
            state.messages.append(
                Message(
                    "note",
                    f"Cleared {cleared} later answer{'s' if cleared != 1 else ''} "
                    f"to revise {_answer_label(key)}.",
                )
            )
        CHAT.undo(state)
    return _chat_redirect(state.id)


@app.post("/intake/reset")
def intake_reset(request: Request) -> RedirectResponse:
    state = CHAT.reset(request.cookies.get(CHAT_COOKIE))
    return _chat_redirect(state.id)


@app.post("/intake/assist")
def intake_assist(request: Request, on: str = Form("")) -> RedirectResponse:
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    CHAT.set_assist(state, on == "1")
    return _chat_redirect(state.id)


@app.get("/intake/spec.yaml", response_class=PlainTextResponse)
def intake_spec(request: Request) -> PlainTextResponse:
    state = CHAT.get(request.cookies.get(CHAT_COOKIE))
    if state.spec is None:
        raise HTTPException(404, "the intake is not finished")
    return PlainTextResponse(
        _spec_yaml(state.spec),
        media_type="application/x-yaml",
        headers={"Content-Disposition": 'attachment; filename="spec.yaml"'},
    )


# ------------------------------------------------------------------------ live study
def _studies_dir() -> Path:
    env = os.environ.get("CCT_STUDIES_DIR")
    return Path(env) if env else study_runner.default_studies_dir()


def _rules_dir() -> Path | None:
    env = os.environ.get("CCT_RULES_DIR")
    return Path(env) if env else None


def _fmt_num(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and not v.is_integer():
        return f"{v:,.1f}"
    return f"{int(v):,}"


templates.env.filters["num"] = _fmt_num


@app.get("/study", response_class=HTMLResponse)
def study_page(request: Request, preset: str = DEFAULT_PRESET) -> HTMLResponse:
    if preset not in PRESETS:
        raise HTTPException(404, f"unknown study preset {preset}")
    plan = study_runner.plan_study(PRESETS[preset], rules_dir=_rules_dir(), today=_today())
    return templates.TemplateResponse(
        request,
        "study.html",
        {
            "presets": PRESETS,
            "plan": plan,
            "spec_yaml": _spec_yaml(plan.spec),
            "recent": study_persist.list_studies(_studies_dir())[:10],
            "pilot_label": study_runner.PILOT_LABEL,
        },
    )


@app.post("/study/run")
async def study_run(preset: str = Form(...)) -> RedirectResponse:
    if preset not in PRESETS:
        raise HTTPException(404, f"unknown study preset {preset}")
    result = await study_runner.run_study(
        PRESETS[preset],
        rules_dir=_rules_dir(),
        today=_today(),
        studies_dir=_studies_dir(),
        collector_factory=STUDY_COLLECTOR_FACTORY,
    )
    _STUDY_CACHE[result.id] = result
    return RedirectResponse(f"/study/results/{result.id}", status_code=303)


def _study(study_id: str) -> study_runner.StudyResult:
    """A study from this session, or reloaded from its directory under the studies dir."""
    result = _STUDY_CACHE.get(study_id)
    if result is None and study_persist.valid_study_id(study_id):
        workdir = _studies_dir() / study_id
        if workdir.is_dir():
            result = study_persist.load_study(workdir, _rules_dir())
            if result is not None:
                _STUDY_CACHE[study_id] = result
    if result is None:
        raise HTTPException(404, "no such study; run one from /study")
    return result


@app.get("/study/results/{study_id}", response_class=HTMLResponse)
def study_results(request: Request, study_id: str) -> HTMLResponse:
    res = _study(study_id)
    plan = res.plan
    labels = plan.preset.target_labels()
    charts = {}
    if res.analysis:
        for p in res.analysis.platforms:
            charts[p.platform] = timeline_svg(
                p, _platform_label(p.platform), res.analysis.bin_hours
            )
    return templates.TemplateResponse(
        request,
        "study_result.html",
        {
            "res": res,
            "plan": plan,
            "a": res.analysis,
            "charts": charts,
            "labels": labels,
            "pseudo": set(plan.spec.privacy.pseudonymize),
            "pilot_label": study_runner.PILOT_LABEL,
            "colors": {"on_topic": CHART_ON_TOPIC, "other": CHART_OTHER},
            "spec_yaml": _spec_yaml(plan.spec),
        },
    )


@app.get("/study/results/{study_id}/spec.yaml")
def study_spec_download(study_id: str) -> FileResponse:
    path = _study(study_id).paths.get("spec")
    if not path or not Path(path).exists():
        raise HTTPException(404, "spec not found")
    return FileResponse(path, media_type="application/x-yaml", filename="spec.yaml")


@app.get("/study/results/{study_id}/manifest.json")
def study_manifest_download(study_id: str) -> FileResponse:
    path = _study(study_id).paths.get("manifest")
    if not path or not Path(path).exists():
        raise HTTPException(404, "this study has no run manifest (nothing was collected)")
    return FileResponse(path, media_type="application/json", filename="manifest.json")


# ------------------------------------------------------------------- demo terminal
_TERMINAL_BUSY = False


def _require_demo() -> None:
    if not demo_enabled():
        raise HTTPException(404, "Not Found")


@app.get("/terminal", response_class=HTMLResponse)
def terminal_page(request: Request) -> HTMLResponse:
    _require_demo()
    study = terminal.latest_study(_studies_dir())
    return templates.TemplateResponse(
        request,
        "terminal.html",
        {"scenes": SCENE_INFO, "study_id": study.name if study else None},
    )


# Titles and one-line descriptions shown on /terminal; the commands live in cct.web.terminal.
SCENE_INFO: list[tuple[str, str, str]] = [
    (
        "export",
        "Replication package",
        "Export the latest study at the public tier, verify it, and list what is inside.",
    ),
    (
        "tamper",
        "Tamper check",
        "Change one byte in a copy of the package; verification must fail and name the file.",
    ),
    (
        "governance",
        "Rules governance",
        "Edit one number in a copy of the rules; the human "
        "sign-off no longer covers it, so the check fails closed.",
    ),
]


@app.post("/terminal/run")
async def terminal_run(request: Request, scene: str = Form(...)) -> StreamingResponse:
    """Run a named scene from the server-side allowlist; stream NDJSON events."""
    _require_demo()
    origin = request.headers.get("origin")
    if origin and origin.split("://", 1)[-1] != request.headers.get("host"):
        raise HTTPException(403, "cross-origin request refused")
    if scene not in terminal.SCENE_NAMES:
        raise HTTPException(404, "unknown scene")
    if _TERMINAL_BUSY:
        raise HTTPException(409, "another scene is running")
    ctx = terminal.default_context(_studies_dir(), _rules_dir())

    async def events() -> Any:
        global _TERMINAL_BUSY
        _TERMINAL_BUSY = True
        try:
            async for ev in terminal.run_scene(scene, ctx):
                yield json.dumps(ev, ensure_ascii=False) + "\n"
        finally:
            _TERMINAL_BUSY = False

    return StreamingResponse(
        events(),
        media_type="application/x-ndjson",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
