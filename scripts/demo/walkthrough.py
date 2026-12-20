"""Scripted, repeatable walkthrough of the cct web UI, for screen recording.

Drives the installed Google Chrome with Playwright (no Playwright browser download) against a
running `cct web --demo` server, with a lower-third caption bar for narration.

    uv sync --extra web --extra llm --extra demo
    uv run cct web --demo &
    uv run python scripts/demo/walkthrough.py                    # headed, all scenes
    uv run python scripts/demo/walkthrough.py --step             # pause for Enter between scenes
    uv run python scripts/demo/walkthrough.py --scene 2          # one scene
    uv run python scripts/demo/walkthrough.py --offline          # study scene: latest saved run
    uv run python scripts/demo/walkthrough.py --headless --record /tmp/cct-demo/walkthrough.mp4

Everything shown is real: the intake calls the Anthropic API when the assistant is available
(otherwise it answers directly and says so), the checker runs the real compliance engine, and
the study either runs live or, with --offline (or if the live run fails), opens the newest saved
run, which the results page rebuilds from its own files on disk. The script never reads or
prints credentials.

Narration lines are in docs/demo/SCRIPT.md; the captions here are their short on-screen form.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

try:
    from playwright.sync_api import Browser, Page, sync_playwright
    from playwright.sync_api import TimeoutError as PWTimeout
except ImportError:  # pragma: no cover - depends on the demo extra
    sys.exit("Install the demo extra first: uv sync --extra demo  (no `playwright install`)")

BASE = "http://127.0.0.1:8765"
OUT_DIR = Path("/tmp/cct-demo")
VIEWPORT = {"width": 1536, "height": 864}  # recorded at 1920x1080: a 125% zoom, legible
VIDEO = {"width": 1920, "height": 1080}

# --------------------------------------------------------------------------- overlay
# Lower-third caption bar and full-screen cards, styled to the site (serif headings, orange
# accent, near-black panel). Captions persist across page loads via sessionStorage.
OVERLAY_JS = r"""
(() => {
  if (window.__cctOverlay) return;
  window.__cctOverlay = true;
  const css = `
  #cct-cap { position: fixed; left: 50%; bottom: 28px; transform: translateX(-50%);
    width: min(1180px, calc(100vw - 96px)); z-index: 2147483000; pointer-events: none;
    background: rgba(21,21,21,0.94); color: #f6f5f2; border-left: 6px solid #e77500;
    border-radius: 6px; padding: 14px 22px 15px; box-shadow: 0 8px 30px rgba(0,0,0,0.25);
    font: 500 22px/1.38 "Iowan Old Style", Charter, Palatino, Georgia, serif;
    transition: opacity .35s ease; opacity: 0; }
  #cct-cap.on { opacity: 1; }
  #cct-cap .k { display: block; font: 600 11px/1.2 -apple-system, "Segoe UI", sans-serif;
    letter-spacing: .1em; text-transform: uppercase; color: #f2a85b; margin-bottom: 5px; }
  #cct-cap.wait .k::after { content: " ·"; animation: cctdots 1.2s steps(3) infinite; }
  @keyframes cctdots { 0% { content: " ·"; } 33% { content: " ··"; } 66% { content: " ···"; } }
  #cct-card { position: fixed; inset: 0; z-index: 2147483001; display: grid; place-items: center;
    background: #f6f5f2; border-top: 6px solid #e77500; opacity: 0; transition: opacity .6s ease;
    pointer-events: none; }
  #cct-card.on { opacity: 1; }
  #cct-card .in { max-width: 1050px; padding: 0 64px; }
  #cct-card .logo { display: inline-block; background: #151515; color: #fff; font: 600 20px
    ui-monospace, Menlo, monospace; padding: 4px 12px; border-radius: 5px; margin-bottom: 28px; }
  #cct-card h1 { font: 600 52px/1.15 "Iowan Old Style", Charter, Palatino, Georgia, serif;
    color: #151515; margin: 0 0 22px; letter-spacing: -.01em; }
  #cct-card p { font: 400 22px/1.5 -apple-system, "Segoe UI", sans-serif; color: #3a3a3a;
    margin: 0 0 10px; }
  #cct-card ol { margin: 0 0 26px; padding: 0; list-style: none; }
  #cct-card li { font: 600 32px/1.3 "Iowan Old Style", Charter, Palatino, Georgia, serif;
    color: #151515; padding: 10px 0 10px 22px; border-left: 5px solid #e77500; margin: 0 0 14px; }
  #cct-card .small { font-size: 18px; color: #5d5d5d; }
  body { padding-bottom: 150px !important; }
  `;
  const add = () => {
    if (document.getElementById('cct-cap')) return;
    const st = document.createElement('style'); st.textContent = css; document.head.appendChild(st);
    const cap = document.createElement('div'); cap.id = 'cct-cap';
    cap.setAttribute('aria-hidden', 'true');
    document.body.appendChild(cap);
    const card = document.createElement('div'); card.id = 'cct-card';
    card.setAttribute('aria-hidden', 'true');
    document.body.appendChild(card);
    const saved = sessionStorage.getItem('cct-cap');
    if (saved) { const s = JSON.parse(saved); window.__cctCaption(s.text, s.kicker, s.wait, true); }
  };
  window.__cctCaption = (text, kicker, wait, instant) => {
    const cap = document.getElementById('cct-cap'); if (!cap) return;
    sessionStorage.setItem('cct-cap', JSON.stringify({ text, kicker, wait }));
    if (!text) { cap.classList.remove('on'); return; }
    cap.innerHTML = '';
    if (kicker) {
      const k = document.createElement('span'); k.className = 'k'; k.textContent = kicker;
      cap.appendChild(k);
    }
    cap.appendChild(document.createTextNode(text));
    cap.classList.toggle('wait', !!wait);
    if (instant) {
      cap.style.transition = 'none'; cap.classList.add('on'); cap.offsetHeight;
      cap.style.transition = '';
    }
    else cap.classList.add('on');
  };
  window.__cctCard = (html) => {
    const card = document.getElementById('cct-card'); if (!card) return;
    if (!html) { card.classList.remove('on'); return; }
    card.innerHTML = '<div class="in">' + html + '</div>'; card.classList.add('on');
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', add);
  else add();
})();
"""


class Walkthrough:
    def __init__(self, page: Page, args: argparse.Namespace) -> None:
        self.page = page
        self.args = args
        self.speed = args.speed
        self.frames = OUT_DIR / "frames"
        self.timings: dict[str, float] = {}
        self.notes: list[str] = []
        self.assist = False
        self._shots: set[str] = set()

    # ------------------------------------------------------------------ primitives
    def wait(self, seconds: float) -> None:
        self.page.wait_for_timeout(int(seconds * 1000 / self.speed))

    def caption(self, text: str, kicker: str = "", hold: float = 0.0, wait: bool = False) -> None:
        self.page.evaluate("([t, k, w]) => window.__cctCaption(t, k, w)", [text, kicker, wait])
        if hold:
            self.wait(hold)

    def say(self, text: str, kicker: str = "", hold: float | None = None, shot: str = "") -> None:
        """Caption held long enough to read aloud: ~2.9 words per second, at least 3 s.
        `shot` saves a frame once the caption is showing."""
        words = len(text.split())
        self.caption(text, kicker)
        if shot:
            self.wait(0.5)
            self.shot(shot)
        self.wait(hold if hold is not None else max(2.6, words / 2.9))

    def park_mouse(self) -> None:
        """Move the pointer to the empty right margin so no tooltip or hover state shows."""
        self.page.mouse.move(VIEWPORT["width"] - 6, VIEWPORT["height"] // 2)

    def card(self, html: str, hold: float) -> None:
        self.caption("")
        self.page.evaluate("h => window.__cctCard(h)", html)
        self.wait(hold)

    def uncard(self) -> None:
        self.page.evaluate("() => window.__cctCard('')")
        self.wait(0.7)

    def goto(self, path: str) -> None:
        self.page.goto(BASE + path, wait_until="domcontentloaded")
        self.park_mouse()
        self.frame_intake()
        self.wait(0.6)

    def scroll_to(self, selector: str, block: str = "start", pause: float = 1.3) -> None:
        loc = self.page.locator(selector).first
        loc.wait_for(state="attached", timeout=15000)
        loc.evaluate(
            """(el, block) => {
                const r = el.getBoundingClientRect();
                const top = block === 'center'
                  ? window.scrollY + r.top - (window.innerHeight - 150 - r.height) / 2
                  : window.scrollY + r.top - 76;
                window.scrollTo({ top: Math.max(0, top), behavior: 'smooth' });
            }""",
            block,
        )
        self.wait(pause)

    def scroll_by(self, dy: int, pause: float = 1.0) -> None:
        self.page.evaluate("dy => window.scrollBy({ top: dy, behavior: 'smooth' })", dy)
        self.wait(pause)

    def top(self) -> None:
        self.page.evaluate("() => window.scrollTo({ top: 0, behavior: 'smooth' })")
        self.wait(0.8)

    def shot(self, name: str) -> None:
        self.frames.mkdir(parents=True, exist_ok=True)
        self.page.screenshot(path=str(self.frames / f"{name}.png"))

    def submit(self, click: Callable[[], None], timeout: float = 120) -> None:
        """Click something that posts a form, and wait for the redirect to load."""
        with self.page.expect_navigation(timeout=timeout * 1000, wait_until="domcontentloaded"):
            click()
        self.park_mouse()
        self.frame_intake()
        self.wait(0.4)

    def frame_intake(self) -> None:
        """On /intake, keep the progress bar and the whole chat (with its reply box) above the
        caption bar. Instant, because every reply reloads the page."""
        if "/intake" in self.page.url and self.page.locator(".stepper").count():
            self.page.evaluate(
                """() => { const el = document.querySelector('.stepper');
                   window.scrollTo({ top: window.scrollY + el.getBoundingClientRect().top - 14,
                                     behavior: 'instant' }); }"""
            )

    # ------------------------------------------------------------------- scene 0
    def scene_title(self) -> None:
        self.goto("/")
        self.card(
            '<span class="logo">cct</span>'
            "<h1>From research question to a compliant, replicable dataset, in minutes.</h1>"
            '<p class="small">Assembled from vetted components. Drafts for IRB review; '
            "approves nothing.</p>",
            hold=6.5,
        )
        self.shot("00-title")
        self.uncard()

    # ------------------------------------------------------------- overview
    def scene_overview(self) -> None:
        k = "What it is"
        self.goto("/")
        self.say(
            "cct turns a short description of a study into a spec, checks it against each "
            "platform's published terms and the institution's policy, and only then builds a "
            "pipeline from vetted parts.",
            k,
            shot="00b-home",
        )
        self.scroll_to("#flow-h", "start", pause=1.2)
        self.say("Four steps: describe, check, assemble and draft the paperwork, run.", k)
        self.scroll_to("#limits-h", "start", pause=1.2)
        self.say(
            "And three limits it holds to: it never writes collection code at run time, it "
            "pseudonymizes before anything touches disk, and it drafts but never approves.",
            k,
        )
        self.goto("/how")
        self.scroll_to("#stages-h", "start", pause=1.2)
        self.say(
            "Every collector runs through the same stages. Identifiers are replaced with keyed "
            "one-way codes in memory, and every record is stamped with its provenance.",
            k,
            shot="00c-how",
        )
        self.scroll_to("#nn-h", "start", pause=1.2)
        self.say("These are enforced in code and tests, not promised in prose.", k)

    # ------------------------------------------------------------------- scene 1
    def _q(self) -> str:
        loc = self.page.locator("[data-demo=composer]")
        return loc.get_attribute("data-demo-q") or "" if loc.count() else ""

    def _last_bot(self) -> str:
        bots = self.page.locator(".chat-log .msg.bot .bubble")
        return bots.nth(bots.count() - 1).inner_text() if bots.count() else ""

    def _type_and_send(self, text: str) -> None:
        box = self.page.locator("#reply")
        box.click()
        box.press_sequentially(text, delay=int(32 / self.speed))
        self.wait(0.5)
        self.submit(lambda: self.page.locator("form.composer button[type=submit]").click())

    def _answer(self, free: str, exact: str, follow_up: str = "", kicker: str = "Intake") -> None:
        q = self._q()
        if not self.assist:
            self._type_and_send(exact)
            return
        self.caption("Claude is reading the reply and proposing a field value", kicker, wait=True)
        self._type_and_send(free)
        for _ in range(3):
            if self.page.locator("[data-demo=confirm]").count():
                proposal = self._last_bot()
                self.caption(
                    "The assistant proposes; the researcher confirms. "
                    "Nothing is recorded without a click.",
                    kicker,
                )
                self.shot_once("01-intake-proposal")
                self.wait(min(4.5, max(2.8, len(proposal.split()) / 3.2)))
                self.submit(
                    lambda: self.page.locator("[data-demo=confirm] button[value=yes]").click()
                )
                return
            if self._q() != q:
                return  # an exact, valid answer was recorded directly
            last = self._last_bot()
            if "type it exactly" in last or "type the answer" in last.lower() or "failed" in last:
                self.notes.append(f"assistant fell back to direct entry on {q}")
                self.caption("Assistant declined; answering directly instead", kicker)
                self._type_and_send(exact)
                return
            # A clarifying follow-up from the assistant.
            self.caption("A clarifying follow-up instead of a guess", kicker)
            self.shot_once("01-intake-followup")
            self.wait(3.2)
            self.caption(
                "Claude is reading the reply and proposing a field value", kicker, wait=True
            )
            self._type_and_send(follow_up or exact)
        self.notes.append(f"intake: no proposal after follow-ups on {q}")

    def shot_once(self, name: str) -> None:
        if name not in self._shots:
            self._shots.add(name)
            self.shot(name)

    def _fast_forward(self, until: Callable[[str], bool]) -> str:
        """Record answers exactly as typed (no assistant) via the same form endpoint, until
        `until(question_key)` is true. Returns the question key it stopped at ('' = done)."""
        today = date.today()
        answers = {
            "regions": "UA, RU, EU",
            "platforms": "telegram",
            "window_start": (today - timedelta(days=14)).isoformat(),
            "window_end": (today - timedelta(days=1)).isoformat(),
        }
        req = self.page.context.request
        for _ in range(60):
            html = req.get(BASE + "/intake").text()
            m = re.search(r'data-demo-q="([^"]+)"', html)
            if not m:
                return ""
            key = m.group(1)
            if until(key):
                return key
            qid = key.rsplit(".", 1)[-1]
            if qid == "targets":
                text = (
                    "@KyivIndependent_official, @bbcrussian, @dwglavnoe"
                    if key.endswith("channels.targets")
                    else ""
                )
            elif qid == "collect_type":
                text = "yes" if ".message." in key else "no"
            else:
                text = answers.get(qid, "")  # "" = the suggested default
            req.post(BASE + "/intake/reply", form={"text": text, "exact": "1"})
        return ""

    def scene_intake(self) -> None:
        k = "1 · Intake"
        # Reset and switch the assistant on through this browser's own session (both controls
        # sit above the chat), then open the chat already framed: no jumping between captions.
        req = self.page.context.request
        req.post(BASE + "/intake/reset")
        html = req.get(BASE + "/intake").text()
        m = re.search(r'<button[^>]*data-demo="assist-on"[^>]*>', html)
        self.assist = bool(m and "disabled" not in m.group(0))
        if self.assist:
            req.post(BASE + "/intake/assist", form={"on": "1"})
        self.goto("/intake#progress")
        self.say(
            "Intake asks what a data engineer and an IRB reviewer would ask, "
            "then writes the answers into a versioned spec.",
            k,
        )
        if self.assist:
            self.say(
                "Optional AI assistant on: it maps plain English to fields. It can't "
                "touch rules, collection code or the compliance result.",
                k,
            )
        else:
            self.notes.append("assistant unavailable: intake answered directly")
            self.say(
                "The AI assistant isn't available on this machine, so answers are typed "
                "directly. Intake works fully offline.",
                k,
            )
        self._answer(
            "Russian vs Ukrainian news coverage of the war on Telegram",
            "Russian vs Ukrainian news coverage of the war on Telegram",
            kicker=k,
        )
        self._answer(
            "I want to compare how Russian-language and Ukrainian-language news outlets cover "
            "the war, and whether the same stories show up on several channels at once.",
            "How do Russian- and Ukrainian-language news outlets cover the war on Telegram, "
            "and do the same stories appear across outlets at the same time?",
            kicker=k,
        )
        self._answer("me", "Dr. Example PI", follow_up="Dr. Example PI", kicker=k)
        self._answer("We're at Example University", "Example University", kicker=k)
        self._answer(
            "We submitted the protocol last week and are waiting to hear back",
            "pending",
            kicker=k,
        )
        if self._q().endswith("irb_protocol_id"):
            self.submit(lambda: self.page.locator(".composer-foot button.linkish").click())
        self._answer(
            "count posts over time, and hand-code how a sample of them frames the war",
            "descriptive_analysis, qualitative_coding",
            kicker=k,
        )
        self.say("An IRB question: could the data include minors?", k, hold=3.0)
        self._answer(
            "No, these are official channels of news organizations, not individuals",
            "no",
            kicker=k,
        )
        self.caption("Skipping ahead: platform, channels and dates, typed in exactly", k, wait=True)
        stop = self._fast_forward(lambda key: key.endswith("need_identifiers"))
        self.goto("/intake")
        if stop:
            self.say(
                "The privacy question. If identifiers are needed, they are pseudonymized "
                "with a keyed hash, in memory, before anything is written.",
                k,
            )
            self.shot("01-intake-pseudonymize")
            self.submit(lambda: self.page.locator("form.quick button[value=yes]").first.click())
            if self._q().endswith("retain_raw"):
                self.say("Then: keep raw identifiers? Most studies shouldn't. No.", k, hold=3.2)
                self.submit(lambda: self.page.locator("form.quick button[value=no]").first.click())
        self.caption("Accepting the suggested defaults for retention and storage", k, wait=True)
        self._fast_forward(lambda key: False)
        self.goto("/intake")
        if self.page.locator(".done-card").count():
            self.scroll_to(".done-card .verdict", "center")
            self.say(
                "The finished spec is checked at once against the platform rules and the "
                "institution's policy. A pass is not IRB approval.",
                k,
            )
            self.shot("01-intake-verdict")
        else:
            self.notes.append("intake did not reach the finished spec")

    # ------------------------------------------------------------------- scene 2
    def scene_check(self) -> None:
        k = "2 · Spec checker"
        self.goto("/check")
        self.say("A realistic first draft of the same study. Load it and check it.", k)
        self.page.locator("[data-demo=example-demo_blocked]").click()
        self.page.wait_for_load_state("domcontentloaded")
        self.park_mouse()
        self.wait(0.6)
        self.scroll_to(".verdict", "start", pause=1.5)
        self.say(
            "Blocked, in plain language: IRB status none; raw identifiers kept with no "
            "justification; a field Telegram's rules don't allow; YouTube data kept two "
            "years when the policy allows thirty days.",
            k,
            shot="02-check-blocked",
        )
        self.scroll_to("#find-h", "start", pause=1.2)
        self.say("Every finding names the spec path to fix. Nothing is built until it is.", k)
        self.top()
        self.say("The fixed version: pending IRB, identifiers pseudonymized, 30 days.", k)
        self.page.locator("[data-demo=example-demo_fixed]").click()
        self.page.wait_for_load_state("domcontentloaded")
        self.park_mouse()
        self.wait(0.6)
        self.scroll_to(".verdict", "start", pause=1.5)
        self.say("Pass, with warnings the IRB draft will address.", k, shot="02-check-pass")
        self.scroll_to("#pipe-h", "start", pause=1.2)
        self.say("And the pipeline the assembler would build: catalog components only.", k)

    # ------------------------------------------------------------------- scene 3
    def scene_platform(self) -> None:
        k = "3 · Platform rules"
        self.goto("/catalog")
        self.say(
            "The catalog: 26 platforms, each with a machine-readable rules file. Ten official "
            "APIs and fifteen browser-capture imports. Douban has no compliant route, so specs "
            "that name it fail closed.",
            k,
            shot="03a-catalog",
        )
        self.scroll_to("#g-import", "start", pause=1.2)
        self.scroll_to("#g-api", "start", pause=1.0)
        self.say("Every one was reviewed and signed off by a named person. Let's open X.", k)
        self.submit(lambda: self.page.locator('a[href="/platforms/x"]').first.click())
        k = "3 · Platform rules: X"
        self.scroll_to("[data-demo=sources]", "center", pause=1.5)
        self.say("Every limit and obligation cites the platform's own documentation.", k)
        self.scroll_to("[data-demo=signoff]", "start", pause=1.5)
        self.say(
            "A named person signed off these rules. The sign-off is pinned to a hash of the "
            "exact file content: edit one character and it no longer counts.",
            k,
            shot="03-x-signoff-sharing",
        )
        self.say(
            "Sharing tier: a public package may contain post IDs only, per the cited clause "
            "of X's Developer Policy.",
            k,
        )

    # ------------------------------------------------------------------- scene 4
    def _latest_saved(self, preset: str = "ukraine_news") -> str | None:
        html = self.page.context.request.get(BASE + "/study").text()
        ids = re.findall(r'href="/study/results/([^"]+)"[^<]*</a> · [^·]+ · completed', html)
        ids = [i for i in ids if i.endswith("-" + preset)]
        return ids[0] if ids else None

    def scene_study(self) -> None:
        k = "4 · Live study"
        self.goto("/study")
        self.say("A preset study: news organizations' public accounts on three platforms.", k)
        self.scroll_to("h2:has-text('Compliance verdict')", "start", pause=1.4)
        self.say(
            "The verdict comes before anything runs. If it fails, nothing is collected.",
            k,
            shot="04-study-verdict",
        )
        ran_live = False
        if not self.args.offline:
            self.scroll_to(".run-panel", "center", pause=1.0)
            self.caption(
                "Collecting live from Telegram, YouTube and Bluesky, through the catalog pipeline",
                k,
                wait=True,
            )
            t0 = time.monotonic()
            try:
                self.submit(
                    lambda: self.page.locator(".run-panel button[type=submit]").click(),
                    timeout=300,
                )
                ran_live = "/study/results/" in self.page.url
            except PWTimeout:
                self.notes.append("live study timed out; used the latest saved run")
            self.notes.append(f"live study took {time.monotonic() - t0:.0f} s")
            if ran_live and self.page.locator(".banner.bad").count():
                self.notes.append("live study reported a problem; used the latest saved run")
                ran_live = False
        if not ran_live:
            sid = self._latest_saved()
            if sid is None:
                self.say("No saved run on this machine. Run one from the Live study page.", k)
                return
            self.say(
                "Offline take: opening the most recent saved run. The page is rebuilt from "
                "that run's files on disk; nothing is re-collected.",
                k,
            )
            self.goto(f"/study/results/{sid}")
        self.wait(0.8)
        self.say(
            "Counts and time; real data, pseudonymized before it touched disk, labelled a "
            "pilot under a pending IRB submission.",
            k,
            shot="04-study-results-top",
        )
        self.scroll_to("[aria-labelledby=run-h]", "start", pause=1.2)
        self.say("Records per platform, run time, known gaps and quota units used.", k)
        self.scroll_to(".chart-grid", "start", pause=1.4)
        self.say(
            "Timelines: orange matches the topic keywords. A keyword filter, not a "
            "classifier; descriptive counts, not findings.",
            k,
            shot="04-study-timelines",
        )
        self.scroll_to("[aria-label='Cross-platform signals']", "start", pause=1.4)
        self.say(
            "Signals on two or more platforms, with first-seen times within this sample.",
            k,
            shot="04-study-signals",
        )
        if self.page.locator("#urls-h").count():
            self.scroll_to("#urls-h", "start", pause=1.4)
            self.say(
                "The same link on two or more platforms, after stripping tracking parameters, "
                "with when each platform first carried it.",
                k,
                shot="04-study-urls",
            )
        self.caption("Post text appears only on this local screen; it is never logged", k)
        self.scroll_to("#prov-h", "start", pause=1.6)
        self.say("Provenance: spec hash, run ID, and the rules sign-offs this run used.", k)
        tab = "button[role=tab][data-tab$='-methods']"
        if self.page.locator(tab).count():
            self.scroll_to(f".panel[data-tabs]:has({tab})", "start", pause=1.2)
            self.page.locator(tab).first.click()
            self.park_mouse()
            self.wait(0.8)
            self.say(
                "A draft methods paragraph for this exact spec, marked a draft for IRB review.",
                k,
                shot="04-study-methods",
            )

        self._amplification()

    def _amplification(self) -> None:
        """A second, saved study: official channels that forward each other heavily."""
        k = "4 · Second study: amplification"
        sid = self._latest_saved("state_amplification")
        if sid is None:
            self.notes.append("no saved state_amplification run; skipped the forward network")
            return
        self.goto(f"/study/results/{sid}")
        self.say(
            "A second study, run earlier today: official Russian state and Ukrainian "
            "government Telegram channels. They are listed as named accounts, with a written "
            "justification, so the outlets appear by name.",
            k,
            shot="04b-amplification-top",
        )
        if self.page.locator("#fwd-h").count():
            self.scroll_to("#fwd-h", "start", pause=1.4)
            self.say(
                "The forward network: who relays whom. Forwards from channels in the study "
                "show by name; every other source stays a pseudonymized code, still usable as "
                "a node in the network.",
                k,
                shot="04b-forward-network",
            )

    # ------------------------------------------------------------------- scene 5
    def _terminal(
        self, scene: str, frame: str, before: str, beats: list[tuple[str, str]], k: str
    ) -> None:
        """Run a scene, then scroll the terminal back to each checked step and caption it, so
        the result isn't lost when later output scrolls past."""
        self.caption(before, k)
        self.page.locator(f"[data-demo=scene-{scene}]").click()
        self.park_mouse()
        self.page.wait_for_function(
            "() => (document.getElementById('term').dataset.state || '').startsWith('done')",
            timeout=240000,
        )
        state = self.page.locator("#term").get_attribute("data-state")
        if state != "done-ok":
            self.notes.append(f"terminal scene {scene} did not meet its expectations")
        self.wait(0.8)
        for i, (marker, text) in enumerate(beats):
            self.page.evaluate(
                """m => { const t = document.getElementById('term');
                   const el = t.querySelector('[data-marker="' + m + '"]');
                   if (el) t.scrollTo({ top: Math.max(0, el.offsetTop - 48), behavior: 'smooth' });
                }""",
                marker,
            )
            self.wait(0.9)
            self.say(text, k, shot=frame if i == 0 else "")

    def scene_terminal(self) -> None:
        k = "5 · Terminal"
        self.goto("/terminal")
        self.say("The same steps from the command line, with real output.", k, hold=3.0)
        self.scroll_to(".tty-cols", "start", pause=1.0)
        self.page.evaluate("() => { document.getElementById('term').style.height = '30rem'; }")
        self._terminal(
            "export",
            "05-terminal-export",
            "Export a public replication package from the latest study",
            [
                (
                    "EXPORT_OK",
                    "YouTube and Telegram: daily counts only. Bluesky: excluded, no cited "
                    "sharing clause. X wasn't in this run; its rule says IDs only.",
                ),
                ("VERIFIED", "Anyone who receives the package can verify it."),
            ],
            k,
        )
        self._terminal(
            "tamper",
            "05-terminal-tamper",
            "Copy the package and change a single byte in one data file",
            [("TAMPER_DETECTED", "Verification fails, and names the file.")],
            k,
        )
        self._terminal(
            "governance",
            "05-terminal-governance",
            "Edit one number in a copy of the YouTube rules, without a new sign-off",
            [
                (
                    "STALE_BLOCKED",
                    "The check fails closed: the sign-off no longer covers the edited file.",
                ),
                ("REAL_RULES_PASS", "The real, signed rules still pass."),
            ],
            k,
        )

    # ------------------------------------------------------------------- scene 6
    def scene_close(self) -> None:
        self.card(
            '<span class="logo">cct</span>'
            "<ol><li>Compliance as data: cited, signed, hash-pinned rules.</li>"
            "<li>Privacy at collection: pseudonymized before anything touches disk.</li>"
            "<li>Replication packages that obey each platform's terms.</li></ol>"
            "<p><b>What's next:</b> multi-week runs at scale; outside pilot with time-saved "
            "numbers.</p>",
            hold=8.0,
        )
        self.shot("06-close")


SCENES: list[tuple[str, str]] = [
    ("title", "scene_title"),
    ("overview", "scene_overview"),
    ("intake", "scene_intake"),
    ("check", "scene_check"),
    ("platform", "scene_platform"),
    ("study", "scene_study"),
    ("terminal", "scene_terminal"),
    ("close", "scene_close"),
]


# --------------------------------------------------------------------------- recorder
class ScreencastRecorder:
    """High-quality recording: Chrome's DevTools screencast streams full-resolution JPEG frames
    (rendered at 2x device scale, so text is crisp), which are encoded to H.264 with the ffmpeg
    bundled in imageio-ffmpeg. Playwright's own recorder is fixed at a low VP8 bitrate."""

    FPS = 30

    def __init__(self, page: Page, out: Path, size: dict[str, int]) -> None:
        self.page, self.out, self.size = page, out, size
        self.dir = OUT_DIR / "frames-hq"
        shutil.rmtree(self.dir, ignore_errors=True)
        self.dir.mkdir(parents=True)
        self.frames: list[tuple[Path, float]] = []
        self.cdp = page.context.new_cdp_session(page)
        self.cdp.on("Page.screencastFrame", self._on_frame)

    def _on_frame(self, ev: dict[str, Any]) -> None:
        path = self.dir / f"{len(self.frames):07d}.jpg"
        path.write_bytes(base64.b64decode(ev["data"]))
        self.frames.append((path, float(ev["metadata"]["timestamp"])))
        with contextlib.suppress(Exception):  # the session may close mid-ack at the end
            self.cdp.send("Page.screencastFrameAck", {"sessionId": ev["sessionId"]})

    def start(self) -> None:
        self.cdp.send(
            "Page.startScreencast",
            {
                "format": "jpeg",
                "quality": 95,
                "everyNthFrame": 1,
                "maxWidth": self.size["width"] * 2,
                "maxHeight": self.size["height"] * 2,
            },
        )

    def stop(self) -> None:
        end = time.time()
        with contextlib.suppress(Exception):
            self.cdp.send("Page.stopScreencast")
        if not self.frames:
            print("recorder: no frames captured", file=sys.stderr)
            return
        # Screencast frames arrive only when the page changes: give each its real duration.
        lines = []
        for i, (path, ts) in enumerate(self.frames):
            nxt = self.frames[i + 1][1] if i + 1 < len(self.frames) else end
            lines += [f"file '{path}'", f"duration {max(nxt - ts, 1 / self.FPS):.4f}"]
        lines.append(f"file '{self.frames[-1][0]}'")
        listing = self.dir / "frames.txt"
        listing.write_text("\n".join(lines) + "\n")
        import imageio_ffmpeg

        w, h = self.size["width"], self.size["height"]
        self.out.parent.mkdir(parents=True, exist_ok=True)
        cmd = [
            imageio_ffmpeg.get_ffmpeg_exe(),
            "-y",
            "-loglevel",
            "error",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(listing),
            "-vf",
            f"scale={w}:{h}:flags=lanczos,fps={self.FPS},format=yuv420p",
            "-c:v",
            "libx264",
            "-preset",
            "slow",
            "-crf",
            "14",
            "-tune",
            "stillimage",
            "-movflags",
            "+faststart",
            str(self.out),
        ]
        subprocess.run(cmd, check=True)
        shutil.rmtree(self.dir, ignore_errors=True)
        mb = self.out.stat().st_size / 1e6
        print(f"video: {self.out} ({w}x{h} H.264, {len(self.frames)} frames, {mb:.0f} MB)")


def main() -> int:
    global BASE
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--record", type=Path, help="save a video of the run here (.mp4: high quality)")
    ap.add_argument(
        "--size", default="1920x1080", help="video size for .mp4 recordings (default %(default)s)"
    )
    ap.add_argument("--step", action="store_true", help="pause for Enter between scenes")
    ap.add_argument("--scene", type=int, choices=range(len(SCENES)), help="run one scene")
    ap.add_argument("--offline", action="store_true", help="study scene: latest saved run")
    ap.add_argument("--headless", action="store_true", help="no visible window")
    ap.add_argument("--speed", type=float, default=1.0, help="pacing multiplier (2 = faster)")
    ap.add_argument("--base", default=BASE, help="server URL (default %(default)s)")
    args = ap.parse_args()
    BASE = args.base.rstrip("/")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    picked = [SCENES[args.scene]] if args.scene is not None else SCENES

    with sync_playwright() as pw:
        browser: Browser = pw.chromium.launch(
            channel="chrome",
            headless=args.headless,
            args=[f"--window-size={VIEWPORT['width']},{VIEWPORT['height'] + 90}"],
        )
        ctx_kw: dict[str, Any] = {"viewport": VIEWPORT, "locale": "en-US"}
        video_dir = OUT_DIR / "video-tmp"
        hq = args.record is not None and args.record.suffix.lower() != ".webm"
        if hq:
            ctx_kw["device_scale_factor"] = 2  # render at 2x so text stays sharp when encoded
        if args.record and not hq:
            shutil.rmtree(video_dir, ignore_errors=True)
            ctx_kw.update(record_video_dir=str(video_dir), record_video_size=VIDEO)
        context = browser.new_context(**ctx_kw)
        context.add_init_script(OVERLAY_JS)
        page = context.new_page()
        page.set_default_timeout(30000)
        w = Walkthrough(page, args)
        recorder: ScreencastRecorder | None = None
        if hq:
            vw, vh = (int(x) for x in args.size.lower().split("x"))
            recorder = ScreencastRecorder(page, args.record, {"width": vw, "height": vh})
        try:
            page.goto(BASE + "/", wait_until="domcontentloaded")
        except Exception:
            print(f"Can't reach {BASE}. Start it first: uv run cct web --demo", file=sys.stderr)
            browser.close()
            return 2
        if page.context.request.get(BASE + "/terminal").status != 200:
            print(
                "The server is not in demo mode. Restart it with: uv run cct web --demo",
                file=sys.stderr,
            )
            browser.close()
            return 2
        if recorder:
            recorder.start()
        for i, (name, method) in enumerate(picked):
            if args.step and not args.headless:
                input(f"\n[scene {SCENES.index((name, method))}: {name}] press Enter to start...")
            t0 = time.monotonic()
            getattr(w, method)()
            w.timings[name] = round(time.monotonic() - t0, 1)
            print(f"scene {name}: {w.timings[name]} s", flush=True)
            if i < len(picked) - 1:
                w.caption("")
        w.caption("")
        if recorder:
            page.wait_for_timeout(1000)
            recorder.stop()
        video = page.video
        context.close()
        if args.record and not hq and video is not None:
            args.record.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(video.path(), args.record)
            shutil.rmtree(video_dir, ignore_errors=True)
            print(f"video: {args.record}")
        browser.close()
    total = sum(w.timings.values())
    report = {"timings_s": w.timings, "total_s": round(total, 1), "notes": w.notes}
    (OUT_DIR / "walkthrough.json").write_text(json.dumps(report, indent=2))
    print(f"total: {total:.0f} s ({total / 60:.1f} min); frames: {w.frames}")
    for n in w.notes:
        print(f"note: {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
