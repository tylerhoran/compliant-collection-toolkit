"""Scripted terminal scenes for the web UI's demo mode (`cct web --demo`, page `/terminal`).

The browser can only name a scene. Each scene is a fixed, server-side list of argv arrays,
run with `asyncio.create_subprocess_exec` (no shell) in the repository directory, with a
minimal environment: no credentials, no `.env` (CCT_NO_DOTENV=1), nothing echoed back.

All files a scene writes go under the demo scratch directory (`~/.cct/demo`, or
$CCT_DEMO_DIR); each scene wipes its own subdirectory first, so reruns start clean. Scenes
read the newest collected study and copy the real rules/, but never modify either.

Each step declares what it must show (exit status and text). The stream reports whether
those expectations held, so a passing demo is evidence, not choreography.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from cct.study import persist

REPO = Path(__file__).resolve().parents[2]
STEP_TIMEOUT = 180.0
SCENE_NAMES = ("export", "tamper", "governance")
# The youtube example spec the governance scene checks.
YOUTUBE_SPEC = "examples/specs/youtube_comments_pilot.yaml"

Expect = Literal["zero", "nonzero"]


@dataclass(frozen=True)
class Step:
    argv: tuple[str, ...]
    note: str = ""
    expect_exit: Expect = "zero"
    expect_text: tuple[str, ...] = ()
    marker: str = ""  # reported when the expectations hold


@dataclass
class SceneContext:
    repo: Path
    scratch: Path
    studies_dir: Path
    rules_dir: Path
    cct: tuple[str, ...]
    python: str = sys.executable
    extra_env: dict[str, str] = field(default_factory=dict)


def default_scratch() -> Path:
    env = os.environ.get("CCT_DEMO_DIR")
    return Path(env) if env else Path.home() / ".cct" / "demo"


def _cct_argv() -> tuple[str, ...]:
    exe = Path(sys.executable).parent / "cct"
    return (str(exe),) if exe.exists() else (sys.executable, "-m", "cct.cli")


def default_rules_override() -> Path | None:
    """$CCT_RULES_DIR, if set (the web app's and the CLI's rules-dir override)."""
    env = os.environ.get("CCT_RULES_DIR")
    return Path(env) if env else None


def default_context(studies_dir: Path, rules_dir: Path | None = None) -> SceneContext:
    return SceneContext(
        repo=REPO,
        scratch=default_scratch(),
        studies_dir=studies_dir,
        rules_dir=rules_dir or REPO / "rules",
        cct=_cct_argv(),
    )


def latest_study(studies_dir: Path) -> Path | None:
    return persist.latest_collected(studies_dir, "ukraine_news") or persist.latest_collected(
        studies_dir
    )


def _tools(ctx: SceneContext, *args: str) -> tuple[str, ...]:
    return (ctx.python, "-m", "cct.web.demo_tools", *args)


def build_scene(name: str, ctx: SceneContext) -> list[Step] | None:
    """The steps of a named scene, or None for any name not on the allowlist."""
    if name not in SCENE_NAMES:
        return None
    study = latest_study(ctx.studies_dir)
    # The repo's rules/ is the default; another rules dir (CCT_RULES_DIR) is passed explicitly.
    rd: tuple[str, ...] = (
        () if ctx.rules_dir == REPO / "rules" else ("--rules-dir", str(ctx.rules_dir))
    )
    pkg = ctx.scratch / "export" / "pkg-public"
    export = Step(
        (*ctx.cct, "export", str(study), "--tier", "public", "-o", str(pkg), *rd),
        note="Build a public replication package from the latest live study.",
        expect_text=("Wrote public package",),
        marker="EXPORT_OK",
    )
    if name == "export":
        return [
            export,
            Step(
                _tools(
                    ctx,
                    "sharing",
                    str(ctx.rules_dir),
                    str(study) + "/spec.yaml",
                    "x",
                    "youtube",
                    "telegram",
                    "bluesky",
                ),
                note="Why: each platform's rules file says what a public package may hold.",
            ),
            Step(
                (*ctx.cct, "export", "verify", str(pkg), *rd),
                note="Anyone who receives the package can re-check it.",
                expect_text=("VERIFIED",),
                marker="VERIFIED",
            ),
            Step(_tools(ctx, "tree", str(pkg)), note="What is inside."),
        ]
    if name == "tamper":
        tampered = ctx.scratch / "tamper" / "pkg-tampered"
        steps = [] if (pkg / "CHECKSUMS.sha256").exists() else [export]
        return [
            *steps,
            Step(("cp", "-R", str(pkg), str(tampered)), note="Copy the package."),
            Step(
                _tools(ctx, "flip-byte", str(tampered / "data")),
                note="Change a single byte in one data file.",
            ),
            Step(
                (*ctx.cct, "export", "verify", str(tampered), *rd),
                note="Verify again. This must fail, and name the file.",
                expect_exit="nonzero",
                expect_text=("checksum mismatch", "FAILED"),
                marker="TAMPER_DETECTED",
            ),
        ]
    # governance
    rules_copy = ctx.scratch / "governance" / "rules"
    yt = rules_copy / "platforms" / "youtube.yaml"
    return [
        Step(
            ("cp", "-R", str(ctx.rules_dir), str(rules_copy)),
            note="Copy the rules directory. The real rules/ is never touched.",
        ),
        Step(
            _tools(ctx, "set-number", str(yt), "daily_quota_units", "100000"),
            note="Change one number in the copy, without a new human sign-off.",
        ),
        Step(
            (*ctx.cct, "check", YOUTUBE_SPEC, "--rules-dir", str(rules_copy)),
            note="Check a YouTube spec against the edited copy.",
            expect_exit="nonzero",
            expect_text=("platform_review_stale",),
            marker="STALE_BLOCKED",
        ),
        Step(
            _tools(ctx, "pins", str(ctx.rules_dir), str(rules_copy), "youtube"),
            note="Why: a sign-off is pinned to a hash of the exact file content it approved. "
            "Any edit, even one digit, voids it until a person re-reads and re-approves.",
        ),
        Step(
            (*ctx.cct, "check", YOUTUBE_SPEC, *rd),
            note="The same spec against the real, signed rules still passes.",
            expect_text=("Compliance check: PASS",),
            marker="REAL_RULES_PASS",
        ),
    ]


def reset_scratch(name: str, ctx: SceneContext) -> Path:
    """Wipe and recreate this scene's own scratch subdirectory (never anything else)."""
    root = ctx.scratch.resolve()
    sub = (root / name).resolve()
    if sub.parent != root or name not in SCENE_NAMES:
        raise ValueError("refusing to clean outside the demo scratch directory")
    if sub.exists():
        shutil.rmtree(sub)
    sub.mkdir(parents=True)
    return sub


def _env(ctx: SceneContext) -> dict[str, str]:
    """Minimal environment: no credentials and no .env loading."""
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR") if k in os.environ}
    env.update(
        {
            "CCT_NO_DOTENV": "1",
            "CCT_STUDIES_DIR": str(ctx.studies_dir),
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUNBUFFERED": "1",
            "NO_COLOR": "1",
            "TERM": "dumb",
            "COLUMNS": "110",
        }
    )
    env.update(ctx.extra_env)
    return env


def display(argv: tuple[str, ...], ctx: SceneContext) -> str:
    """The command as a reader would type it: short program names, ~ for home, repo-relative."""
    parts = list(argv)
    if parts[: len(ctx.cct)] == list(ctx.cct):
        parts = ["cct", *parts[len(ctx.cct) :]]
    elif parts and parts[0] == ctx.python:
        parts[0] = "python"
    home = str(Path.home())
    out = []
    for p in parts:
        if p.startswith(str(ctx.repo) + "/"):
            p = p[len(str(ctx.repo)) + 1 :]
        elif p == str(ctx.repo / "rules"):
            p = "rules"
        if p.startswith(home):
            p = "~" + p[len(home) :]
        out.append(p)
    return " ".join(out)


def scrub(line: str, ctx: SceneContext) -> str:
    home = str(Path.home())
    return line.replace(str(ctx.repo) + "/", "").replace(home, "~")


def _met(step: Step, code: int, text: str) -> bool:
    exit_ok = code == 0 if step.expect_exit == "zero" else code != 0
    return exit_ok and all(t in text for t in step.expect_text)


async def run_scene(name: str, ctx: SceneContext) -> AsyncIterator[dict[str, Any]]:
    """Yield events: scene, cmd, out, exit, end. Unknown names yield a single error event."""
    steps = build_scene(name, ctx)
    if steps is None:
        yield {"t": "error", "text": "unknown scene"}
        return
    if latest_study(ctx.studies_dir) is None and name != "governance":
        yield {
            "t": "error",
            "text": "No collected study found. Run one from the Live study page first.",
        }
        yield {"t": "end", "ok": False, "markers": []}
        return
    reset_scratch(name, ctx)
    yield {"t": "scene", "name": name, "steps": len(steps)}
    markers: list[str] = []
    all_ok = True
    for step in steps:
        yield {"t": "cmd", "display": display(step.argv, ctx), "note": step.note}
        proc = await asyncio.create_subprocess_exec(
            *step.argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            stdin=asyncio.subprocess.DEVNULL,
            cwd=str(ctx.repo),
            env=_env(ctx),
        )
        assert proc.stdout is not None
        seen: list[str] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + STEP_TIMEOUT
        timed_out = False
        while True:
            try:
                raw = await asyncio.wait_for(proc.stdout.readline(), deadline - loop.time())
            except TimeoutError:
                proc.kill()
                timed_out = True
                break
            if not raw:
                break
            line = scrub(raw.decode("utf-8", errors="replace").rstrip("\n"), ctx)
            seen.append(line)
            yield {"t": "out", "text": line}
        code = await proc.wait()
        if timed_out:
            yield {"t": "out", "text": f"(stopped after {STEP_TIMEOUT:.0f} s)"}
        ok = not timed_out and _met(step, code, "\n".join(seen))
        all_ok = all_ok and ok
        if ok and step.marker:
            markers.append(step.marker)
        yield {
            "t": "exit",
            "code": code,
            "ok": ok,
            "expected": step.expect_exit,
            "marker": step.marker if ok else "",
        }
        if not ok:
            break
    yield {"t": "end", "ok": all_ok, "markers": markers}
