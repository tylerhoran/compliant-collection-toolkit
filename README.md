# cct: Compliant Collection Toolkit

cct helps computational social scientists set up compliant, reproducible collection of
social-media data in days rather than months. A versioned **project spec** is checked against
machine-readable **platform rules** and **institutional policy**. A pipeline is then
assembled **only from vetted catalog components**, and the tool drafts IRB-ready paperwork.

> cct helps you get ready for IRB review. It does not approve anything. Every generated
> document is marked *DRAFT FOR IRB REVIEW*.

Pilot platforms: **YouTube** (Data API v3) and **Telegram** (MTProto via Telethon).

## Install

```bash
uv sync                 # core
uv sync --extra llm     # + optional LLM-assisted intake
uv run cct --help
```

## Workflow

```bash
cct intake -o spec.yaml          # guided questionnaire (add --assist for LLM help)
cct check spec.yaml              # errors block the build; warnings and questions are advisory
cct docs spec.yaml -o docs/      # draft IRB protocol section, DMP, methods paragraph
cct build spec.yaml -o build/    # pipeline.json + run_pipeline.py (catalog parts only)
cct run spec.yaml --config build/pipeline.json
cct status spec.yaml             # runs, checkpoints, stored files
cct retention spec.yaml --check-deletions   # expiry sweep + remove platform-deleted content
cct rules validate               # rules files: schema, citations, review dates (runs in CI)
cct schema -o schemas/           # JSON Schemas for spec, rules, policy
```

Try it on the examples:

```bash
uv run cct check examples/specs/youtube_comments_pilot.yaml
uv run cct docs  examples/specs/telegram_channels_pilot.yaml -o /tmp/docs
```

## Web UI and offline demos

```bash
uv sync --extra web
uv run cct web            # http://127.0.0.1:8765 (local only)
uv run cct demo           # list demos; `uv run cct demo youtube` replays one in the terminal
uv run cct web --demo     # presentation mode: adds /terminal and one-click examples on /check
```

`--demo` adds a **Terminal** page that runs three fixed, server-side scenes (export a
replication package, tamper with it, edit a rules copy) and streams the real output; the
browser can only name a scene. A scripted walkthrough for screen recording lives in
`scripts/demo/walkthrough.py` (`uv sync --extra demo`, uses the installed Google Chrome); the
narration and pre-flight checklist are in `docs/demo/SCRIPT.md`.

Every catalog collector (25) has an offline demo. It runs the **real** collector and the real
pipeline (validate → project_fields → pseudonymize → dedupe → provenance → sink) against
synthetic API responses bundled in `cct/demo/data/`. There's no network access and no
credentials are needed. An unanswered request fails the demo instead of going online. Each
demo shows:
- the records written, with pseudonymized columns highlighted;
- the API calls with secrets redacted, and the known gaps;
- the assembled pipeline and the run manifest;
- the draft IRB, DMP and methods text;
- the **real** compliance verdict from the shipped rules.

For platforms still marked `needs_review`, the replay alone treats the platform as active, so
you can watch the collector work. The verdict still shows the platform as blocked for real use.

The UI pages:

| Page | What it shows |
|---|---|
| Home `/` | What cct is, who it's for, the four-step workflow (intake → check → assemble and draft paperwork → run), today's platform status, and what cct will not do |
| Platform catalog `/catalog` | Every platform's status, rules age and record types, linked to a page with each rules file's limits, obligations, field classes, citations and reviewer notes |
| Demos `/demos` | A matrix of every collector. **Run all demos** replays all 25 in about 2 seconds |
| Project intake `/intake` | The `cct intake` questionnaire as a conversation: a section progress bar, quick-reply chips, Back, Start over and **Change** on any earlier answer, a running answers table grouped by section, then the draft spec with its compliance check, pipeline preview and paperwork. Works offline; with `ANTHROPIC_API_KEY` set (and `uv sync --extra llm`), an optional assistant turns free-text replies into suggested answers that you confirm |
| Spec checker `/check` | Edit a spec and see errors, warnings and questions, the pipeline the assembler would build, and the generated paperwork |
| How it works `/how` | The workflow, the pipeline stages, the non-negotiables and a glossary |

**Suggested 10-minute walkthrough**
1. **Catalog:** one rules file per platform, every number cited. Open YouTube and point out
   the 30-day storage cap and the identifier and free-text field classes.
2. **Project intake:** answer a few questions, type an invalid IRB status to show it being
   re-asked, pick YouTube and note that the field choices come from its rules file. At the end,
   the spec is checked and **Edit in spec checker** carries it over to the next step.
3. **Spec checker** with `youtube_comments_pilot`: it passes. Then change
   `delete_after_days` to 365, or add `author_display_name` without pseudonymizing it, and
   re-check to show fail-closed errors with fixes. Open the draft paperwork tabs.
4. **Demos → Run all:** 25 collectors in one table, and the honest verdict column (4 pass;
   the rest are blocked until a human reviews the terms).
5. Open **YouTube** (quota ledger, pagination stopping at the window, a gap), **Bluesky**
   (pseudonymized URIs plus the deletion-lookup vault), **Telegram** (FloodWait handed to a
   second session) and **Instagram import** (media URLs stripped, `needs_review`).
6. Close on the **run manifest**: spec hash, rules hashes, gaps, and provenance on every
   record.

## Live verification against the real platforms

```bash
uv run cct live                     # every collector; reports what's missing
uv run cct live youtube telegram -v # field coverage and gaps
uv run cct live --include-needs-review   # also platforms whose terms aren't reviewed yet
```

Each run uses your own credentials and public, institutional targets (for example `@NASA` on
YouTube, `bsky.app` on Bluesky, `staff` on Tumblr). It collects a short window ending
yesterday, stops after 50 records, and runs the real pipeline in a temporary directory that is
deleted afterwards (`--keep` keeps it). The report gives each collector's status (`works`,
`no_records`, `failed`, `missing_credentials` or `skipped`), the record counts, and any requested
field that came back empty in every record, which usually means the platform changed its
response format. Zeeschuimer imports are verified against a real export: set
`CCT_LIVE_<PLATFORM>_FILE`, for example `CCT_LIVE_INSTAGRAM_IMPORT_FILE`, to a `.ndjson`
capture.

Bluesky needs no account for author feeds: without credentials it reads Bluesky's public
AppView. Search still needs a login.

## Live study: research question to dataset

```bash
uv run cct study --list             # presets
uv run cct study ukraine_news       # check, build, collect, analyse
uv run cct study ukraine_news --check-only
uv run cct study state_amplification   # Telegram forward network of official state channels
```

A preset is a research question plus public institutional accounts. It becomes an ordinary
spec, goes through the real compliance check (nothing is collected if it fails), and runs
the catalog pipeline with a per-account record cap (a per-day budget set above each account's
measured posting rate, so every day of the window is covered; a capped account is flagged on
the results page). Output goes to `~/.cct/studies/<run>/`
(override with `CCT_STUDIES_DIR`): pseudonymized Parquet, `manifest.json`, the draft
IRB/DMP/methods text, and a counts-only `study.json`. The web UI's **Live study** page
shows the verdict before running and, afterwards, timelines, signals shared across platforms,
top items and provenance. Topic matching is a keyword filter, not a classifier; results are
descriptive counts. Preset studies run with IRB status `pending` and are labelled pilot runs.

## Replication packages

```bash
uv run cct export ~/.cct/studies/<run> --tier public -o ./pkg [--zip]
uv run cct export verify ./pkg
```

| Tier | Contains |
|---|---|
| `public` | Per platform, only what its rules file's `sharing:` section allows (`ids_only`, `aggregates_only`, listed `fields`, or `none`). No sharing rule means excluded. |
| `controlled` | Full pseudonymized data for platforms with `sharing.controlled_access: true`, for a controlled-access archive under a data-use agreement. |
| `team` | Everything the spec stored, for internal handoff. |

Every package has the spec and its hash, snapshots of the rules files with their sign-offs,
run manifests, the environment (`uv.lock`, catalog version), `replicate.sh`, draft docs, a
codebook and `CHECKSUMS.sha256`. Pseudonymization keys and raw identifiers are never
included. Export refuses if the spec now fails compliance or deletion checks are overdue.
`verify` re-checks checksums, the spec hash, key leakage and the tier rules. Public and
controlled tiers require sign-offs pinned to the current rules content.

## Rules sign-off

```bash
uv run cct rules approve youtube telegram --reviewer "Full Name" --note "What you read and concluded"
uv run cct rules revoke vk --reviewer "Full Name" --note "Why"
```

An `active` platform blocks builds until a person signs off. Sign-offs are appended to the
rules file's `reviews:` list with a hash of the file content; if the file changes afterwards
the sign-off is stale and compliance fails (`platform_review_stale`) until someone
re-approves. Placeholder names and notes are rejected.

## Credentials (environment only; never committed or logged)

| Purpose | Variables |
|---|---|
| YouTube | `CCT_YOUTUBE_API_KEY` (sent only in the `X-Goog-Api-Key` header, never in URLs) |
| Telegram | `CCT_TELEGRAM_API_ID`, `CCT_TELEGRAM_API_HASH`, `CCT_TELEGRAM_SESSIONS=acct1,acct2`; log in once with `cct telegram-login acct1` (sessions are stored in `~/.cct/telegram/`) |
| Bluesky | `CCT_BLUESKY_HANDLE`, `CCT_BLUESKY_APP_PASSWORD` (an app password, not the account password); optional `CCT_BLUESKY_SERVICE` (https login host, default `https://bsky.social`) |
| Reddit | `CCT_REDDIT_CLIENT_ID`, `CCT_REDDIT_CLIENT_SECRET`, `CCT_REDDIT_USER_AGENT` (required, in Reddit's `<platform>:<app ID>:<version> (by /u/<username>)` format) |
| Tumblr | `CCT_TUMBLR_API_KEY` (Tumblr only accepts it as a query parameter; cct redacts it from every error and gap message) |
| X | `CCT_X_BEARER_TOKEN` |
| TikTok Research API | `CCT_TIKTOK_CLIENT_KEY`, `CCT_TIKTOK_CLIENT_SECRET` (approved research projects only) |
| VK | `CCT_VK_ACCESS_TOKEN` (sent in the `Authorization` header) |
| Media Cloud | `CCT_MEDIACLOUD_API_KEY` |
| Wikimedia pageviews | `CCT_WIKIMEDIA_USER_AGENT` (required by Wikimedia's User-Agent policy: a descriptive name plus your contact details) |
| Zeeschuimer imports | None; reads local NDJSON exports listed under `targets.files` |
| Pseudonymization key | Created automatically at `~/.cct/keys/<project>.key` (mode 0600), or set `CCT_PSEUDONYM_KEY` (hex, ≥32 bytes). Stored outside the data directory. |
| S3 / Azure sinks | Standard AWS credential chain; `AZURE_STORAGE_ACCOUNT_NAME` / `AZURE_STORAGE_ACCOUNT_KEY` |
| Assisted intake | `ANTHROPIC_API_KEY` (or `ant auth login`) |

## What the engine enforces

**Fail closed.** No pipeline is built if any of these apply:
- the platform is unknown or its rules are marked `needs_review`
- a rules file or institution policy was reviewed more than 180 days ago
- a field or target kind isn't allowed
- an identifier is neither pseudonymized nor justified for raw retention
- retention is longer than the platform or the institution permits
- the platform's refresh-or-delete or deletion-honoring obligations aren't met
- the IRB status is `none`
- an intended use is prohibited (for example, Telegram bans ML training)
- the sink isn't allowed
- there is no institution policy

**Run time.** `cct run` checks compliance again. It refuses to run if the spec, a rules file
or the catalog version has changed since `cct build`. It also refuses while the IRB status is
`pending`, unless you pass `--allow-pending-irb`, for example for a pipeline test your IRB
allows.

**Privacy at the point of collection.** Stages run in this order:
`validate → project_fields → pseudonymize → dedupe → provenance → sink`.
- Fields you didn't request are dropped in memory.
- Identifiers are replaced with keyed HMAC pseudonyms before anything is written.
- Pseudonyms are namespaced per platform, so the same account links across fields.
- When a record's key embeds an identifier (a Bluesky post URI contains the author's DID; a
  Tumblr key contains the blog name; a VK key contains the wall owner), the key is
  pseudonymized too, so the record can no longer be looked up on the platform. If the
  platform requires honoring deletions, `cct check` blocks the build
  (`deletion_check_unavailable`) unless one of these holds:
  - **Deletion-lookup vault** (`privacy.deletion_lookup_vault: true`, and the institution
    policy sets `allow_deletion_lookup_vault: true`). The original keys are kept in
    `<key>.vault.sqlite` beside the pseudonymization key: outside the output directory (cct
    refuses a path inside it), mode 0600, written only after the sink write succeeds, and used
    only for deletion checks. Entries are removed when their records are deleted or expire.
    The generated IRB text, DMP and methods paragraph describe it. Destroy it with the key.
  - **Deletion by expiry:** `delete_after_days` is within the platform's deletion or refresh
    deadline.
- Weekly and monthly API caps (`limits.period_quotas`) are counted locally alongside daily
  quotas, so a run stops before the platform starts refusing requests.

**Provenance.** Every record carries `_provenance`: spec hash, catalog version, collector,
`collected_at`, source API version and run ID. Each run writes `_manifests/<run_id>.json`,
which records counts, **known gaps** (quota exhaustion, unavailable content, missing message
IDs, FLOOD_WAIT give-ups), errors and the hashes of the rules files used.

**Resumability.** Cursors and dedupe keys are committed only after the sink write succeeds.
A crash re-collects at most one batch, and dedupe then drops the repeats. YouTube resumes
from per-video and comment-page checkpoints. Telegram resumes from `(channel, last_message_id)`.

## Platform rules (as of 2026-12-19)

The rules files live in `rules/platforms/*.yaml`. Every numeric limit and obligation has a
citation (`citations:` maps each key path to its URL).

**YouTube**
- 10,000 units/day, plus a separate bucket of 100 `search.list` calls. cct never uses search;
  it enumerates channels through their uploads playlist.
- Public (Non-Authorized) data may be stored for **at most 30 days**, and must be refreshed
  or deleted every 30 days.
- Video files are never downloaded.
- Researcher Program retention terms are not encoded yet, so the program is marked
  `needs_review` and specs that use it are blocked.

**Telegram**
- Uses user sessions only. The Bot API can't read channel history.
- Every FLOOD_WAIT is honoured per session, and the session pool rotates between accounts.
- The API terms (§1.5) prohibit using the data for ML training.

**Other platforms** (from 4CAT and minet, official routes only)

| Platform | Status | Route and main obligations |
|---|---|---|
| Bluesky | active | AT Protocol API with an app password. Deleted content must be removed; see the deletion note above. |
| Wikimedia pageviews | active | Wikimedia REST pageviews API; aggregate counts (CC0), no data on people. |
| Reddit | needs_review | Official Data API (OAuth). Reddit says academic research must go through Reddit for Researchers, which delivers data via BigQuery, not this API. Delete within 48 h of platform deletion; no ML training. |
| Tumblr | needs_review | API v2. The API agreement is written for apps and caps storage at 3 days; confirm research use with Tumblr. |
| X | needs_review | API v2 (pay-per-use or Enterprise). Deletions within 24 h; no model training; share IDs only. The monthly post-read cap is not enforced locally. |
| TikTok Research API | needs_review | Approved researchers only; refresh data at least every 30 days; no commercial use or profiling. |
| VK | needs_review | The platform rules appear to require VK's written consent for analytics; institutions may require sanctions and legal review. |
| Media Cloud | needs_review | Story metadata only (no full text); confirm storing titles and URLs is acceptable. |
| `*_import` (15 platforms) | needs_review | Zeeschuimer browser-capture exports. Capturing your own browsing may still breach a platform's terms; each rules file names the official route where one exists (e.g. Meta Content Library, TikTok Research API). Deletions cannot be detected for imports. |
| Douban | needs_review | No collector: no official API exists, and the terms require written permission. |

Not built, because they work by scraping, private APIs or emulated logins against the platform's
terms: minet's Instagram, Facebook, X/Twitter, TikTok, Reddit (old.reddit) and Telegram (t.me)
scrapers, and 4CAT's Douban scraper.

**Changing a rule.** Cite the source URL in the rules file and update `last_reviewed`. CI
warns after 90 days and `cct check` fails after 180.

## Development

```bash
uv run pytest -q        # recorded responses only; no live API calls
uv run ruff check . && uv run ruff format --check .
uv run mypy cct         # strict on cct/core
```

### Layout

| Path | What it holds |
|---|---|
| `cct/core/` | Spec, rules, compliance, provenance, pipeline, state (SQLite) |
| `cct/stages/` | Rate limit and quota ledger, checkpoint, dedupe, project, pseudonymize, validate, provenance, retention |
| `cct/collectors/` | YouTube, Bluesky, Reddit, Tumblr, X, TikTok Research, VK, Media Cloud, Wikimedia pageviews (all `httpx`), Telegram (Telethon, session pool), Zeeschuimer imports (local files) |
| `cct/sinks/` | Parquet over pyarrow filesystems: local, S3, Azure |
| `cct/demo/` | Offline demo scenarios and their synthetic response data |
| `cct/web/` | Local web UI (FastAPI, server-rendered, no external assets) |
| `cct/catalog.py` | The only components the assembler may select |
| `cct/assembler/` | `build` (spec → config) and `runtime` (config → run) |
| `cct/docs_gen/` | Jinja templates for the IRB draft, DMP and methods text |
| `cct/intake/` | `questions.yaml`, the engine, and CLI/LLM askers |

To add a platform:
1. Write `rules/platforms/<name>.yaml`. Start it with `status: needs_review` and cite every value.
2. Add a collector that implements `cct.collectors.base.Collector`.
3. Register the collector in `cct/catalog.py` and the runtime factory.
4. Add recorded-response tests.
5. Flip the status to `active` only after review.
