# CLAUDE.md — Compliant Collection Toolkit (working name: `cct`)

## What we're building

An ecosystem that lets computational social scientists stand up **compliant, reproducible data collection in days instead of months**, without a central center having to host everyone's data.

Three layers:

1. **Catalog**: pre-built, vetted, tested components. Platform collectors (Python first; R and other SDK wrappers later), plus shared pipeline stages (rate limiting, checkpointing, deduplication, pseudonymization, retention, validation, provenance). Each platform ships with a machine-readable **rules file**: rate limits, quotas, retention and deletion obligations, allowed fields, terms-of-service notes.
2. **Spec + compliance engine**: a researcher's project is captured as a versioned **project spec** (YAML). Before anything is built, the spec is checked against platform rules and institutional policy. Conflicts block or warn.
3. **Assembler + intake**: the assembler turns a valid spec into a runnable pipeline made **only from catalog components**, plus generated paperwork (IRB-ready protocol language, data-management plan, draft methods section). An intake interview (CLI first, web/LLM-guided later) produces the spec by asking what a senior data engineer and an IRB reviewer would ask.

Pipelines run wherever the researcher works: laptop, lab cloud, or a hosted environment.

**Pilot scope:** Telegram and YouTube, one research team, written up as a methods paper.

## Non-negotiable design principles

- **Assemble, don't generate.** The assembler selects and configures vetted catalog components. It must never write new collection code at runtime. LLMs may help with intake questions and draft prose (docs, methods text), never with collection logic.
- **Compliance is data, not prose.** Platform rules live in versioned YAML under `rules/`, with a source URL and a `last_reviewed` date for every rule. Code reads rules; rules are never hard-coded.
- **Privacy at the point of collection.** Pseudonymize identifiers before anything touches disk. Raw identifiers never persist unless the spec explicitly allows it and the compliance check passes.
- **Provenance on every record and every run.** Spec hash, catalog version, collector version, collection timestamps, API/version info, and known gaps.
- **Fail closed.** Unknown platform, missing rule, expired rule review, or failed compliance check means no pipeline is built.
- **Our tool helps researchers get IRB-ready; it does not approve anything.** Generated documents carry a "draft for IRB review" header. Never claim approval.
- **No secrets in the repo.** Credentials come from env vars or a local secrets file listed in `.gitignore`. Never log tokens.

## Tech stack

- Python 3.12, `uv` for env and dependency management
- Pydantic v2 for spec and rules schemas
- Typer for the CLI
- `httpx` (async) for HTTP collectors; Telethon for Telegram (MTProto); Google API client for YouTube Data API v3
- Storage: Parquet via `pyarrow`, local filesystem by default; pluggable sinks (S3, Azure Blob/ADLS) behind an interface
- State/checkpoints: SQLite locally (pluggable)
- Jinja2 for document templates
- pytest, `respx`/VCR-style cassettes for API tests, ruff, mypy (strict on `core/`)
- GitHub Actions CI: lint, typecheck, tests, rules-file validation

## Repo layout

```
cct/
  core/
    spec.py            # ProjectSpec pydantic model + versioning/hash
    rules.py           # PlatformRules + InstitutionPolicy models, loader
    compliance.py      # check(spec, rules, policy) -> Report (errors/warnings)
    provenance.py      # run manifest + per-record provenance fields
    pipeline.py        # Stage interface, Pipeline runner
  stages/
    ratelimit.py       # token bucket, per-account/per-key budgets
    checkpoint.py      # resumable cursors (channel, last_id, page token)
    dedupe.py
    pseudonymize.py    # keyed HMAC on identifiers; key held outside output
    retention.py       # retention timers + deletion sweeps
    validate.py        # schema + data-quality checks, gap detection
  collectors/
    base.py            # Collector protocol
    telegram/          # Telethon-based; FloodWait-aware; account pool
    youtube/           # Data API v3; quota-aware; playlistItems polling
  sinks/               # local parquet, s3, azure
  assembler/
    build.py           # spec -> Pipeline from catalog only
  docs_gen/
    templates/         # irb_protocol.md.j2, dmp.md.j2, methods.md.j2
    render.py
  intake/
    cli.py             # guided questionnaire -> spec.yaml
    questions.yaml     # question bank incl. follow-up triggers
  cli.py               # `cct intake|check|build|run|docs|status`
rules/
  platforms/telegram.yaml
  platforms/youtube.yaml
  institutions/example.yaml
examples/
  specs/telegram_channels_pilot.yaml
  specs/youtube_comments_pilot.yaml
tests/
```

## Core schemas (start here)

### ProjectSpec (`spec.yaml`)

```yaml
spec_version: 1
project:
  title: ""
  research_question: ""
  pi: ""
  institution: ""
  irb: { status: none|pending|approved|exempt, protocol_id: null }
sources:
  - platform: telegram
    targets: { channels: ["@example"] }
    fields: [message_id, date, text, views, forwards, author_id]
    window: { start: 2026-01-01, end: 2026-03-31 }
population:
  includes_minors: unknown   # true|false|unknown -> unknown triggers a question
  regions: []
privacy:
  pseudonymize: [author_id, user_handle]
  retain_raw_identifiers: false
retention:
  delete_after_days: 730
  honor_platform_deletions: true
outputs:
  sink: local_parquet
  path: ./data
```

### PlatformRules (`rules/platforms/*.yaml`)

```yaml
platform: youtube
last_reviewed: 2026-12-01
sources: ["https://developers.google.com/youtube/v3/determine_quota_cost"]
limits:
  daily_quota_units: 10000
  method_costs: { videos.list: 1, playlistItems.list: 1, commentThreads.list: 1 }
  separate_buckets: { search.list: 100 }   # calls/day; verify against current docs
retention:
  max_days: null
  must_refresh_or_delete_days: null      # fill from current ToS review
allowed_fields: [...]
prohibited: ["downloading video files"]
notes: "Researcher Program quota extensions available to approved academics."
```

Every numeric limit must cite a source and be re-verified when `last_reviewed` is over 90 days old (CI warns; compliance check fails at 180 days).

## Compliance check behavior

`cct check spec.yaml` returns a report with:
- **errors** (block the build): field not allowed by platform, raw identifiers retained without justification, rules file stale past 180 days, retention longer than the platform permits, IRB status `none` for data on people
- **warnings**: `includes_minors: unknown`, free text that may contain PII, window that exceeds the quota budget, rules nearing review date
- **questions**: prompts to feed back into intake (for example, "You're collecting comments with user handles. Do you need pseudonymization?")

## Build plan

### Phase 0: skeleton (week 1)
- [x] Repo, `uv`, ruff, mypy, pytest, CI
- [x] `ProjectSpec`, `PlatformRules`, `InstitutionPolicy` models with JSON Schema export
- [x] `cct check` with three or four real rules and tests

### Phase 1: catalog MVP (weeks 2–5)
- [x] Stage interface + runner; ratelimit, checkpoint, dedupe, pseudonymize, validate, provenance
- [x] YouTube collector: channel uploads via `playlistItems`, video metadata, comments; quota accounting from the rules file
- [x] Telegram collector: channel history via Telethon; FloodWait backoff per session; resume from `(channel, last_message_id)`
- [x] Local Parquet sink; run manifest (`manifest.json`) per run
- [x] Recorded-response tests for both collectors (no live API calls in CI)

### Phase 2: assembler + docs (weeks 6–8)
- [x] `cct build spec.yaml` produces a pipeline config + run script using catalog parts only
- [x] `cct docs spec.yaml` renders a draft IRB protocol section, DMP, methods paragraph
- [x] Retention sweeps and platform-deletion handling

### Phase 3: intake (weeks 9–12)
- [x] `cct intake` CLI questionnaire driven by `questions.yaml` with follow-up triggers
- [x] Optional LLM-assisted intake that only fills spec fields and asks questions; output is still validated by `cct check`
- [ ] Pilot with one research team; collect friction notes for the methods paper

## Conventions

- Small, typed, tested modules. Every stage has unit tests; every collector has recorded-response tests.
- Collectors are pure in terms of side effects: they yield records; stages handle storage, privacy and provenance.
- All timestamps UTC, ISO 8601.
- Record schema always includes `_provenance` fields: `spec_hash`, `catalog_version`, `collector`, `collected_at`, `source_api_version`.
- Commit messages: imperative, scoped (`collectors/youtube: add quota accounting`).
- Before adding or changing a rule value, cite the source URL in the rules file and update `last_reviewed`.

## What not to do

- Don't add scraping that violates a platform's terms; if unsure, add the platform as `status: needs_review` and block builds.
- Don't use the Telegram Bot API for bulk collection.
- Don't download video files from YouTube.
- Don't write raw identifiers to disk outside `pseudonymize` unless `retain_raw_identifiers: true` passed compliance.
- Don't let LLM output change collection logic, rules files, or compliance results.

## First task for Claude

1. Scaffold the repo layout above with `uv`, ruff, mypy, pytest and a CI workflow.
2. Implement `core/spec.py` and `core/rules.py` with Pydantic models matching the YAML examples.
3. Implement `core/compliance.py` with the error/warning/question categories and tests for each rule.
4. Add `examples/specs/youtube_comments_pilot.yaml` and make `cct check` pass/fail it correctly.
Stop and summarize before starting collectors.
