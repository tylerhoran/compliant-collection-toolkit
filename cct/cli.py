"""`cct` command line: intake | check | build | run | docs | status | retention | rules | schema."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import date
from pathlib import Path
from typing import Annotated, Any

import typer
import yaml

from cct import CATALOG_VERSION
from cct.core.compliance import Report, check
from cct.core.rules import (
    InstitutionPolicy,
    PlatformRules,
    default_rules_dir,
    find_policy,
    load_all_platform_rules,
    load_policy,
    validate_rules_file,
)
from cct.core.spec import ProjectSpec, dump_spec, load_spec

app = typer.Typer(no_args_is_help=True, add_completion=False, help=__doc__)


@app.callback()
def _main() -> None:
    """Load credentials from ./.env (gitignored) before any command runs."""
    from cct.secrets import load_dotenv

    load_dotenv()


rules_app = typer.Typer(no_args_is_help=True, help="Inspect and validate rules files.")
app.add_typer(rules_app, name="rules")

SpecArg = Annotated[Path, typer.Argument(exists=True, dir_okay=False, help="Project spec YAML")]
PolicyOpt = Annotated[
    Path | None, typer.Option("--policy", help="Institution policy YAML (default: match by name)")
]
RulesOpt = Annotated[Path | None, typer.Option("--rules-dir", help="Rules directory")]


def _load(
    spec_path: Path, policy: Path | None, rules_dir: Path | None
) -> tuple[ProjectSpec, dict[str, PlatformRules], InstitutionPolicy | None]:
    try:
        spec = load_spec(spec_path)
    except Exception as exc:
        typer.secho(f"Invalid spec {spec_path}:\n{exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(2) from exc
    rules = load_all_platform_rules(rules_dir)
    pol = load_policy(policy) if policy else find_policy(spec.project.institution, rules_dir)
    return spec, rules, pol


def print_report(report: Report) -> None:
    status = "PASS" if report.ok else "FAIL"
    color = typer.colors.GREEN if report.ok else typer.colors.RED
    typer.secho(f"Compliance check: {status}  (spec {report.spec_hash[:12]})", fg=color, bold=True)
    for title, items, c in (
        ("Errors (block the build)", report.errors, typer.colors.RED),
        ("Warnings", report.warnings, typer.colors.YELLOW),
        ("Questions", report.questions, typer.colors.CYAN),
    ):
        if items:
            typer.secho(f"\n{title}:", fg=c, bold=True)
            for f in items:
                where = f" ({f.path})" if f.path else ""
                typer.echo(f"  - [{f.code}]{where} {f.message}")


# --------------------------------------------------------------------------- intake
@app.command()
def intake(
    out: Annotated[Path, typer.Option("--out", "-o", help="Where to write the spec")] = Path(
        "spec.yaml"
    ),
    answers: Annotated[
        Path | None,
        typer.Option("--answers", help="YAML of pre-filled answers keyed by prompt key"),
    ] = None,
    assist: Annotated[
        bool, typer.Option("--assist", help="LLM-assisted intake (needs ANTHROPIC_API_KEY)")
    ] = False,
    rules_dir: RulesOpt = None,
    force: Annotated[bool, typer.Option("--force", help="Overwrite an existing spec")] = False,
) -> None:
    """Guided questionnaire that writes a project spec, then checks it."""
    from cct.intake.cli import answers_asker, interactive_asker
    from cct.intake.engine import IntakeSession, load_question_bank

    if out.exists() and not force:
        typer.secho(f"{out} exists; pass --force to overwrite", fg=typer.colors.RED, err=True)
        raise typer.Exit(2)
    rules = load_all_platform_rules(rules_dir)
    if assist:
        from cct.intake.assist import llm_asker

        asker = llm_asker(rules)
    else:
        asker = interactive_asker()
    if answers:
        asker = answers_asker(yaml.safe_load(answers.read_text()) or {}, fallback=asker)
    session = IntakeSession(
        rules=rules,
        bank=load_question_bank(),
        asker=asker,
        policy_lookup=lambda name: find_policy(name, rules_dir),
    )
    spec = session.run()
    dump_spec(spec, out)
    typer.secho(f"Wrote {out}", fg=typer.colors.GREEN)
    report = check(spec, rules, find_policy(spec.project.institution, rules_dir))
    print_report(report)
    if report.questions or report.errors:
        typer.echo(f"\nEdit {out} to address the items above, then run `cct check {out}`.")


# --------------------------------------------------------------------------- check
@app.command("check")
def check_cmd(
    spec_path: SpecArg,
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
    as_json: Annotated[bool, typer.Option("--json", help="Emit the report as JSON")] = False,
) -> None:
    """Check a spec against platform rules and institutional policy."""
    spec, rules, pol = _load(spec_path, policy, rules_dir)
    report = check(spec, rules, pol)
    if as_json:
        typer.echo(report.model_dump_json(indent=2))
    else:
        print_report(report)
    raise typer.Exit(0 if report.ok else 1)


# --------------------------------------------------------------------------- build
@app.command()
def build(
    spec_path: SpecArg,
    out: Annotated[Path, typer.Option("--out", "-o")] = Path("build"),
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
) -> None:
    """Assemble a pipeline config + run script from catalog components (after compliance)."""
    from cct.assembler.build import BuildBlocked, write_build
    from cct.assembler.build import build as do_build

    spec, rules, pol = _load(spec_path, policy, rules_dir)
    try:
        config = do_build(spec, rules, pol)
    except BuildBlocked as exc:
        print_report(exc.report)
        typer.secho("\nBuild blocked.", fg=typer.colors.RED, bold=True)
        raise typer.Exit(1) from exc
    cfg, script = write_build(config, spec_path, out)
    typer.secho(f"Wrote {cfg} and {script}", fg=typer.colors.GREEN)
    for src in config.sources:
        typer.echo(
            f"  {src.platform}: {src.collector}@{src.collector_version} -> "
            + " -> ".join(s.name for s in src.stages)
        )


# --------------------------------------------------------------------------- run
@app.command()
def run(
    spec_path: SpecArg,
    config_path: Annotated[
        Path | None, typer.Option("--config", help="pipeline.json from `cct build`")
    ] = None,
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
    allow_pending_irb: Annotated[
        bool,
        typer.Option(
            "--allow-pending-irb",
            help="Permit a run while IRB review is pending (e.g. a pipeline test your IRB allows)",
        ),
    ] = False,
) -> None:
    """Run collection. Re-checks compliance and refuses stale builds."""
    from cct.assembler.build import BuildBlocked, PipelineConfig
    from cct.assembler.build import build as do_build
    from cct.assembler.runtime import IRBNotCleared, StaleBuild
    from cct.assembler.runtime import run as do_run

    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    spec, rules, pol = _load(spec_path, policy, rules_dir)
    try:
        config = (
            PipelineConfig.model_validate_json(config_path.read_text())
            if config_path
            else do_build(spec, rules, pol)
        )
        manifest = asyncio.run(
            do_run(
                spec,
                config,
                rules,
                pol,
                base_dir=spec_path.resolve().parent,
                allow_pending_irb=allow_pending_irb,
            )
        )
    except BuildBlocked as exc:
        print_report(exc.report)
        raise typer.Exit(1) from exc
    except (StaleBuild, IRBNotCleared) as exc:
        typer.secho(str(exc), fg=typer.colors.RED, err=True)
        raise typer.Exit(1) from exc
    typer.echo(json.dumps(manifest.summary(), indent=2))
    for gap in manifest.gaps:
        typer.secho(
            f"  gap: {gap.platform} {gap.target}: {gap.reason} {gap.detail}", fg=typer.colors.YELLOW
        )
    for err in manifest.errors:
        typer.secho(f"  error: {err}", fg=typer.colors.RED)
    raise typer.Exit(1 if manifest.status == "failed" else 0)


# --------------------------------------------------------------------------- docs
@app.command()
def docs(
    spec_path: SpecArg,
    out: Annotated[Path, typer.Option("--out", "-o")] = Path("docs"),
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
) -> None:
    """Render a draft IRB protocol section, DMP, and methods paragraph (drafts for IRB review)."""
    from cct.docs_gen.render import render_documents, write_documents

    spec, rules, pol = _load(spec_path, policy, rules_dir)
    report = check(spec, rules, pol)
    unknown = [s.platform for s in spec.sources if s.platform not in rules]
    if unknown:
        print_report(report)
        raise typer.Exit(1)
    paths = write_documents(render_documents(spec, rules, pol, report), out)
    for p in paths:
        typer.echo(f"Wrote {p}")
    if not report.ok:
        typer.secho(
            "Note: the spec does not yet pass `cct check`; documents list open items.",
            fg=typer.colors.YELLOW,
        )


# --------------------------------------------------------------------------- status
@app.command()
def status(
    spec_path: SpecArg,
    config_path: Annotated[Path | None, typer.Option("--config")] = None,
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
) -> None:
    """Show runs, checkpoints, quota use, and stored files for a project."""
    from cct.assembler.build import project_slug
    from cct.core.state import StateStore

    spec, _, _ = _load(spec_path, policy, rules_dir)
    if config_path:
        state_dir = json.loads(config_path.read_text())["state_dir"]
    else:
        state_dir = str(Path(".cct") / "state" / project_slug(spec))
    db = spec_path.resolve().parent / state_dir / "state.sqlite"
    if not db.exists():
        typer.echo("No runs yet.")
        return
    st = StateStore(db)
    typer.secho("Runs:", bold=True)
    for r in st.runs():
        typer.echo(f"  {r['run_id']}  {r['status']:<20} {r['started_at']} -> {r['finished_at']}")
    typer.secho("Checkpoints:", bold=True)
    for scope, key, value, updated in st.list_checkpoints()[:50]:
        typer.echo(f"  {scope} {key} = {value}  ({updated})")
    typer.secho("Files:", bold=True)
    files = st.files()
    total = sum(f["n_records"] for f in files)
    typer.echo(f"  {len(files)} files, {total} records")
    for f in files[:20]:
        typer.echo(f"  {f['uri']}  n={f['n_records']}  delete_after={f['delete_after']}")
    st.close()


# --------------------------------------------------------------------------- retention
@app.command()
def retention(
    spec_path: SpecArg,
    config_path: Annotated[Path | None, typer.Option("--config")] = None,
    check_deletions: Annotated[
        bool, typer.Option("--check-deletions", help="Ask the platform which records still exist")
    ] = False,
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
) -> None:
    """Delete expired data and (optionally) records deleted on the platform."""
    from cct.assembler.build import PipelineConfig
    from cct.assembler.build import build as do_build
    from cct.assembler.runtime import retention_maintenance

    spec, rules, pol = _load(spec_path, policy, rules_dir)
    config = (
        PipelineConfig.model_validate_json(config_path.read_text())
        if config_path
        else do_build(spec, rules, pol)
    )
    results = asyncio.run(
        retention_maintenance(
            spec,
            config,
            rules,
            base_dir=spec_path.resolve().parent,
            check_deletions=check_deletions,
        )
    )
    for name, r in results.items():
        typer.echo(
            f"{name}: deleted {len(r.deleted_files)} files, rewrote {len(r.rewritten_files)}, "
            f"removed {r.removed_records} records"
        )
        if r.unverifiable_records:
            typer.secho(
                f"{name}: {r.unverifiable_records} records have pseudonymized keys and could not "
                "be checked against the platform; deletions for them are not detected.",
                fg=typer.colors.YELLOW,
                err=True,
            )


# --------------------------------------------------------------------------- rules
@rules_app.command("validate")
def rules_validate(rules_dir: RulesOpt = None) -> None:
    """Validate every rules file: schema, citations, review dates. Used in CI."""
    base = rules_dir or default_rules_dir()
    problems: list[str] = []
    warnings: list[str] = []
    today = date.today()
    try:
        rules = load_all_platform_rules(base)
    except Exception as exc:
        typer.secho(f"Cannot load platform rules: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(1) from exc
    for r in rules.values():
        problems += validate_rules_file(r, today)
        if 90 < r.age_days(today) <= 180:
            warnings.append(f"{r.platform}: last_reviewed {r.age_days(today)} days ago; re-verify")
        from cct.core.rules import rules_file_warnings

        warnings += rules_file_warnings(r)
    for path in sorted((base / "institutions").glob("*.yaml")):
        try:
            load_policy(path)
        except Exception as exc:
            problems.append(f"{path.name}: {exc}")
    for w in warnings:
        typer.secho(f"warning: {w}", fg=typer.colors.YELLOW)
    for p in problems:
        typer.secho(f"error: {p}", fg=typer.colors.RED)
    if problems:
        raise typer.Exit(1)
    typer.secho(f"{len(rules)} platform rules files OK", fg=typer.colors.GREEN)


@rules_app.command("approve")
def rules_approve(
    platforms: Annotated[list[str], typer.Argument(help="Platforms to approve.")],
    reviewer: Annotated[str, typer.Option(help="Full name of the person who reviewed.")],
    note: Annotated[
        str, typer.Option(help="What you reviewed and concluded (terms, IRB, sampling).")
    ],
    rules_dir: RulesOpt = None,
) -> None:
    """Sign off a platform's rules and terms (sets status: active). Run by a person."""
    _record_reviews(platforms, "approved", reviewer, note, rules_dir)


@rules_app.command("revoke")
def rules_revoke(
    platforms: Annotated[list[str], typer.Argument(help="Platforms to block again.")],
    reviewer: Annotated[str, typer.Option(help="Full name of the person revoking.")],
    note: Annotated[str, typer.Option(help="Why the sign-off is withdrawn.")],
    rules_dir: RulesOpt = None,
) -> None:
    """Withdraw a sign-off (sets status: needs_review, blocking builds)."""
    _record_reviews(platforms, "revoked", reviewer, note, rules_dir)


def _record_reviews(
    platforms: list[str], decision: Any, reviewer: str, note: str, rules_dir: Path | None
) -> None:
    from cct.core.review import ReviewError, record_review

    base = (rules_dir or default_rules_dir()) / "platforms"
    missing = [p for p in platforms if not (base / f"{p}.yaml").exists()]
    if missing:
        typer.secho(f"No rules file for: {', '.join(missing)}", fg=typer.colors.RED, err=True)
        raise typer.Exit(2)
    if decision == "approved":
        from cct.catalog import COLLECTORS

        orphans = [p for p in platforms if p not in COLLECTORS]
        if orphans:
            typer.secho(
                f"No collector in the catalog for: {', '.join(orphans)}; nothing to approve.",
                fg=typer.colors.RED,
                err=True,
            )
            raise typer.Exit(2)
    for p in platforms:
        try:
            record_review(base / f"{p}.yaml", decision, reviewer, note, date.today())
        except ReviewError as exc:
            typer.secho(f"{p}: {exc}", fg=typer.colors.RED, err=True)
            raise typer.Exit(2) from None
        typer.secho(f"{p}: {decision} by {reviewer}", fg=typer.colors.GREEN)


@rules_app.command("show")
def rules_show(platform: str, rules_dir: RulesOpt = None) -> None:
    """Print the effective rules for a platform."""
    rules = load_all_platform_rules(rules_dir)
    if platform not in rules:
        typer.secho(f"no rules for {platform!r}", fg=typer.colors.RED)
        raise typer.Exit(1)
    typer.echo(yaml.safe_dump(rules[platform].model_dump(mode="json"), sort_keys=False))


# --------------------------------------------------------------------------- misc
@app.command()
def schema(out: Annotated[Path, typer.Option("--out", "-o")] = Path("schemas")) -> None:
    """Export JSON Schemas for the spec, platform rules, and institution policy."""
    from cct.core.rules import InstitutionPolicy as IP
    from cct.core.rules import PlatformRules as PR

    out.mkdir(parents=True, exist_ok=True)
    models: dict[str, Any] = {
        "project_spec": ProjectSpec,
        "platform_rules": PR,
        "institution_policy": IP,
    }
    for name, model in models.items():
        p = out / f"{name}.schema.json"
        p.write_text(json.dumps(model.model_json_schema(), indent=2))
        typer.echo(f"Wrote {p}")


@app.command("telegram-login")
def telegram_login(name: str) -> None:
    """Log a Telegram research account into a named session (~/.cct/telegram/<name>.session)."""
    from cct.collectors.telegram.collector import make_client

    async def _login() -> None:
        client = make_client(name)
        await client.start()  # prompts for phone and code; secrets never touch the repo
        me = await client.get_me()
        typer.echo(f"Session {name!r} ready (user id {getattr(me, 'id', '?')}).")
        await client.disconnect()

    asyncio.run(_login())


@app.command()
def demo(
    platform: Annotated[str, typer.Argument(help="Platform to replay; omit to list.")] = "",
    out: Annotated[Path | None, typer.Option(help="Keep outputs here (default: temp dir).")] = None,
) -> None:
    """Replay an offline demo: real collector and pipeline, synthetic responses, no network."""
    import asyncio

    from cct.demo.runner import run_demo
    from cct.demo.scenarios import load_scenarios

    scenarios = load_scenarios()
    if not platform:
        for name, sc in sorted(scenarios.items()):
            typer.echo(f"{name:30} {sc.title}")
        return
    if platform not in scenarios:
        typer.echo(f"No demo for {platform!r}. Run `cct demo` to list them.", err=True)
        raise typer.Exit(2)
    res = asyncio.run(run_demo(scenarios[platform], out))
    verdict = (
        "PASS"
        if res.real_report.ok
        else "BLOCKED for real use: " + ", ".join(f.code for f in res.real_report.errors)
    )
    typer.echo(f"{res.title}  [offline replay, synthetic data]")
    typer.echo(f"  real compliance verdict: {verdict}")
    typer.echo(f"  pipeline: {platform} -> " + " -> ".join(res.stages))
    typer.echo(f"  records: {res.record_counts}  api calls: {len(res.calls)}")
    if res.manifest:
        for g in res.manifest.gaps:
            typer.echo(f"  gap: {g.reason} ({g.target})")
        typer.echo(f"  run status: {res.manifest.status}")
    typer.echo(f"  outputs: {res.workdir}")
    if res.error:
        typer.echo(f"  error: {res.error}", err=True)
        raise typer.Exit(1)


@app.command()
def live(
    platforms: Annotated[
        list[str] | None, typer.Argument(help="Platforms to verify (default: all).")
    ] = None,
    include_needs_review: Annotated[
        bool,
        typer.Option(
            "--include-needs-review",
            help="Also verify platforms whose rules are not yet reviewed. You confirm your "
            "credentials were issued under that platform's developer terms.",
        ),
    ] = False,
    max_records: Annotated[int, typer.Option(help="Stop each collector after N records.")] = 50,
    keep: Annotated[bool, typer.Option(help="Keep the temporary outputs.")] = False,
    verbose: Annotated[bool, typer.Option("-v", help="Show field coverage and gaps.")] = False,
    rules_dir: RulesOpt = None,
    all_fields: Annotated[
        bool,
        typer.Option(
            "--all-fields", help="Request every allowed field (identifiers pseudonymized)."
        ),
    ] = False,
) -> None:
    """Verify collectors against the LIVE platforms (real network calls, your credentials)."""
    import asyncio

    from cct.live.runner import live_platforms, run_live

    names = platforms or live_platforms()
    unknown = [p for p in names if p not in live_platforms()]
    if unknown:
        typer.echo(f"Unknown platform(s): {', '.join(unknown)}", err=True)
        raise typer.Exit(2)
    colors = {
        "works": typer.colors.GREEN,
        "no_records": typer.colors.YELLOW,
        "failed": typer.colors.RED,
        "missing_credentials": typer.colors.BRIGHT_BLACK,
        "skipped": typer.colors.BRIGHT_BLACK,
    }
    failed = False
    for name in names:
        res = asyncio.run(
            run_live(
                name,
                include_needs_review=include_needs_review,
                max_records=max_records,
                keep=keep,
                rules_dir=rules_dir,
                all_fields=all_fields,
            )
        )
        counts = ", ".join(f"{k}={v}" for k, v in res.record_counts.items())
        line = f"{name:28} {res.status:20} {counts}"
        if res.detail:
            line += f"  {res.detail}"
        typer.secho(line, fg=colors[res.status])
        empty = {k: v for k, v in res.empty_fields.items() if v}
        if empty:
            typer.secho(f"{'':28} always-empty fields: {empty}", fg=typer.colors.YELLOW)
        if verbose:
            for rtype, cov in res.coverage.items():
                pct = ", ".join(f"{f} {c:.0%}" for f, c in cov.items())
                typer.echo(f"{'':28} {rtype}: {pct}")
            for g in res.gaps:
                typer.echo(f"{'':28} gap: {g}")
        if res.workdir:
            typer.echo(f"{'':28} outputs: {res.workdir}")
        failed |= res.status == "failed"
    if failed:
        raise typer.Exit(1)


@app.command()
def study(
    preset: Annotated[str, typer.Argument(help="Study preset (default: ukraine_news).")] = "",
    list_presets: Annotated[bool, typer.Option("--list", help="List the presets.")] = False,
    rules_dir: RulesOpt = None,
    out_dir: Annotated[
        Path | None, typer.Option("--out-dir", help="Studies directory (default ~/.cct/studies).")
    ] = None,
    cap: Annotated[
        int | None, typer.Option(help="Records per platform (split across its targets).")
    ] = None,
    check_only: Annotated[
        bool, typer.Option("--check-only", help="Show the spec's verdict; collect nothing.")
    ] = False,
) -> None:
    """Run a LIVE cross-platform study from a preset (real APIs, your credentials).

    The preset becomes a spec, is checked for compliance (a failed check collects nothing),
    built from catalog components and run as a pilot under a pending IRB submission. Prints
    counts only; record text stays in the pseudonymized Parquet output.
    """
    import asyncio

    from cct.study.presets import DEFAULT_PRESET, PRESETS
    from cct.study.runner import plan_study, run_study

    if list_presets:
        for key, p in PRESETS.items():
            mark = "*" if key == DEFAULT_PRESET else " "
            typer.echo(f"{mark} {key:20} {', '.join(p.platforms):40} {p.research_question}")
        return
    key = preset or DEFAULT_PRESET
    if key not in PRESETS:
        typer.echo(f"Unknown preset {key!r}. Run `cct study --list`.", err=True)
        raise typer.Exit(2)
    if check_only:
        plan = plan_study(PRESETS[key], rules_dir=rules_dir)
        print_report(plan.report)
        raise typer.Exit(0 if plan.ok else 1)

    res = asyncio.run(run_study(PRESETS[key], rules_dir=rules_dir, studies_dir=out_dir, cap=cap))
    plan = res.plan
    typer.echo(
        f"{plan.preset.title}  [pilot run under a pending IRB submission; real data, pseudonymized]"
    )
    if not plan.report.ok:
        typer.secho("Compliance check FAILED; nothing was collected.", fg=typer.colors.RED)
        print_report(plan.report)
        typer.echo(f"  spec: {res.paths.get('spec')}")
        raise typer.Exit(1)
    typer.secho(
        f"  compliance: PASS ({len(plan.report.warnings)} warnings)  "
        f"spec {plan.spec.spec_hash()[:12]}",
        fg=typer.colors.GREEN,
    )
    for s in plan.signoffs:
        typer.echo(f"  rules {s.platform}: signed off by {s.reviewer or 'NOBODY'} on {s.date}")
    typer.echo(f"  status: {res.status}  ({res.seconds:.0f}s)")
    if res.analysis:
        for ps in res.analysis.platforms:
            typer.echo(
                f"  {ps.platform:22} {ps.records:5} {ps.record_type} records, "
                f"{ps.on_topic} match the topic keywords"
            )
        for t in res.targets:
            flag = "  (cap reached)" if t.cap_hit else ""
            typer.echo(f"    {t.platform}:{t.target:28} {t.records:4} / cap {t.cap}{flag}")
        for label, sigs in (
            ("shared link domains", res.analysis.domains),
            ("shared hashtags", res.analysis.hashtags),
        ):
            top = ", ".join(f"{s.term} ({s.n_platforms} platforms, {s.total})" for s in sigs[:5])
            typer.echo(f"  {label}: {top or 'none'}")
        a = res.analysis
        typer.echo(f"  links on 2+ platforms: {len(a.url_spread)}")
        if a.forwards:
            fw = a.forwards
            typer.echo(
                f"  telegram forwards: {fw.total_forwards} (kinds {fw.by_kind}); from study "
                f"channels {fw.from_study_targets}, other named {fw.from_outside_named}, coded "
                f"{fw.from_outside_coded}"
            )
        if a.bluesky_sharing:
            sh = a.bluesky_sharing
            typer.echo(f"  bluesky: {sh.posts} posts, {sh.quotes} quotes, {sh.reposts} reposts")
    for platform, buckets in res.quota.items():
        typer.echo(f"  quota charged ({platform}): {buckets}")
    if res.manifest:
        typer.echo(f"  gaps: {len(res.manifest.gaps)}")
    typer.echo(f"  output: {res.workdir}")
    if res.error:
        typer.secho(f"  error: {res.error}", fg=typer.colors.RED, err=True)
        raise typer.Exit(1)


@app.command()
def web(
    host: Annotated[str, typer.Option(help="Bind address (local only by default).")] = "127.0.0.1",
    port: Annotated[int, typer.Option(help="Port.")] = 8765,
    demo: Annotated[
        bool,
        typer.Option(
            "--demo",
            help="Presentation mode: adds the scripted /terminal page and one-click examples.",
        ),
    ] = False,
) -> None:
    """Start the local web UI: catalog, spec checker and offline collector demos."""
    import os

    # Only the flag turns demo mode on; an inherited variable does not.
    if demo:
        os.environ["CCT_WEB_DEMO"] = "1"
    else:
        os.environ.pop("CCT_WEB_DEMO", None)
    try:
        import uvicorn
    except ImportError:
        typer.echo("The web UI needs the 'web' extra: uv sync --extra web", err=True)
        raise typer.Exit(2) from None
    typer.echo(
        f"cct web UI on http://{host}:{port}{'  [demo mode: /terminal]' if demo else ''}"
        "  (Ctrl-C to stop)"
    )
    uvicorn.run("cct.web.app:app", host=host, port=port, log_level="warning")


# --------------------------------------------------------------------------- export
@app.command("export")
def export_cmd(
    target: Annotated[
        str, typer.Argument(help="Run directory or spec.yaml; or `verify` to check a package")
    ],
    package: Annotated[
        Path | None, typer.Argument(help="With `verify`: the package directory or .zip")
    ] = None,
    tier: Annotated[str, typer.Option(help="public | controlled | team")] = "public",
    out: Annotated[Path | None, typer.Option("--out", "-o", help="Package directory")] = None,
    make_zip: Annotated[bool, typer.Option("--zip", help="Also write <out>.zip")] = False,
    sweep: Annotated[
        bool, typer.Option("--sweep", help="Delete expired files first (retention sweep)")
    ] = False,
    config_path: Annotated[Path | None, typer.Option("--config", help="pipeline.json")] = None,
    key_path: Annotated[
        Path | None, typer.Option("--key", help="With `verify`: key file to search for")
    ] = None,
    policy: PolicyOpt = None,
    rules_dir: RulesOpt = None,
) -> None:
    """Build a replication package from a run, or `cct export verify <dir>` to check one.

    The package follows each platform's `sharing` rule for the tier and is refused if
    compliance fails now, retention deadlines have passed or platform deletions are overdue.
    """
    from cct.export import TIERS, ExportRefused, build_package, verify_package

    if target == "verify":
        if package is None:
            typer.secho("usage: cct export verify <package>", fg=typer.colors.RED, err=True)
            raise typer.Exit(2)
        res = verify_package(package, rules_dir, key_path)
        typer.echo(f"{package}: {res.tier or '?'} tier, {res.checked_files} files checked")
        for p in res.problems:
            typer.secho(f"  problem: {p}", fg=typer.colors.RED)
        typer.secho(
            "VERIFIED" if res.ok else "FAILED",
            fg=typer.colors.GREEN if res.ok else typer.colors.RED,
            bold=True,
        )
        raise typer.Exit(0 if res.ok else 1)
    if tier not in TIERS:
        typer.secho(f"--tier must be one of {', '.join(TIERS)}", fg=typer.colors.RED, err=True)
        raise typer.Exit(2)
    if out is None:
        typer.secho("--out is required", fg=typer.colors.RED, err=True)
        raise typer.Exit(2)
    try:
        result = build_package(
            Path(target),
            out,
            tier,
            config_path=config_path,
            rules_dir=rules_dir,
            policy_path=policy,
            sweep=sweep,
            make_zip=make_zip,
        )
    except ExportRefused as exc:
        typer.secho("Export refused:", fg=typer.colors.RED, bold=True, err=True)
        for r in exc.reasons:
            typer.secho(f"  - {r}", fg=typer.colors.RED, err=True)
        raise typer.Exit(1) from exc
    typer.secho(f"Wrote {result.tier} package {result.path}", fg=typer.colors.GREEN, bold=True)
    for d in result.decisions:
        mark = "included" if d.included else "excluded"
        typer.echo(f"  {d.platform}: {mark} ({d.mode.replace('_', ' ')}): {d.reason}")
        for f in result.files:
            if f["platform"] != d.platform:
                continue
            if f.get("path"):
                typer.echo(f"      {f['path']}: {f['rows']} rows")
            else:
                typer.echo(f"      {f['record_type']}: left out ({f.get('excluded')})")
    for n in result.notes:
        typer.echo(f"  note: {n}")
    typer.echo(f"  {result.n_files} files, {result.size_bytes / 1024:.1f} KiB")
    if result.zip_path:
        typer.echo(f"  zip: {result.zip_path}")


@app.command()
def version() -> None:
    """Print the catalog version."""
    typer.echo(CATALOG_VERSION)


if __name__ == "__main__":  # pragma: no cover
    app()
