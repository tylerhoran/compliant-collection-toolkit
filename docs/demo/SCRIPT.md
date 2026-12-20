# cct demo: narration script

About 5 minutes, seven scenes. The on-screen captions are short versions of these lines;
read these. Everything on screen is real: real compliance engine, real Anthropic API in
intake, real platform APIs in the study (or a saved real run, if the network misbehaves),
real `cct` commands in the terminal.

Automated: `uv run python scripts/demo/walkthrough.py` (headed Chrome, 1536×864 viewport,
captions on). `--step` pauses for Enter between scenes, so you can record with your own
screen recorder and narrate live. `--scene N` runs one scene. `--offline` uses the newest
saved study instead of a live run. `--headless --record out.mp4` records a high-quality
video: Chrome renders at 2x and streams frames, encoded to 1920×1080 H.264 (`--size 2560x1440`
for larger). A `.webm` path uses Playwright's built-in recorder instead (low bitrate, quick
review only). Narration is recorded separately and laid over the video.

## Pre-flight checklist (10 minutes before)

1. **Sign-offs pinned.** `uv run cct rules validate` must be clean for telegram, youtube,
   bluesky and x (no "stale" or "legacy"). If a rules file was edited, a person re-reads it
   and runs `uv run cct rules approve <platform> --reviewer "Full Name" --note "what you
   re-read and concluded"`. The X page shows the note verbatim, so write a real one.
2. **Keys in `.env`** (never shown on screen): `ANTHROPIC_API_KEY` for the intake assistant;
   `CCT_YOUTUBE_API_KEY`, `CCT_TELEGRAM_API_ID`, `CCT_TELEGRAM_API_HASH`,
   `CCT_TELEGRAM_SESSIONS`, and optionally the Bluesky pair for the live study. Check names
   only: `cut -d= -f1 .env`. Don't `cat` it.
3. **Server in demo mode.** `pkill -f "cct web"; nohup uv run cct web --demo > /tmp/cct-web.log 2>&1 &`
   The nav must show **Terminal**.
4. **One warm-up live run.** Open Live study, press Run once. It should finish in under a
   minute with "completed" or "completed with gaps". That run becomes the fallback for
   `--offline` and the study the terminal scenes export.
5. **Terminal scenes green.** On /terminal, run all three once; each must end "all
   expectations met".
6. **Browser.** Zoom 100% in the walkthrough's own window (it already renders at 125% of a
   1080p frame). For a manual take, use 125% zoom on a 1920×1080 screen. Close other tabs;
   turn on Do Not Disturb.
7. **Intake.** Press **Start over** on /intake so the chat is empty.

## Scene 0: title card (~7 s)

On screen: "From research question to a compliant, replicable dataset, in minutes."

> This is cct. It turns a research question into a data collection that is compliant by
> construction and replicable by someone else. It assembles vetted parts; it doesn't write
> new code, and it drafts paperwork for your IRB. It approves nothing.

## Scene 1: what it is: homepage and "How it works" (~45 s)

> Here's the idea on one page. A short description of a study becomes a spec. The spec is
> checked against each platform's published terms and the institution's policy, and only then
> is a pipeline built, from vetted parts. Three limits: it never writes collection code at run
> time, it pseudonymizes before anything touches disk, and it drafts but never approves.
> Every collector runs through the same stages, so identifiers become keyed one-way codes in
> memory and every record carries its provenance. These rules are enforced in code and tests.

## Scene 2: intake with the AI assistant (~100 s)

> Intake asks what a data engineer and an IRB reviewer would ask. I'll turn on the
> assistant. It only maps my plain English to a field, and I confirm every proposal. It
> can't touch the rules, the collection code, or the compliance result.

While the "thinking" caption shows (Claude is called live; a few seconds per reply):

> My research question is about Russian- and Ukrainian-language news coverage of the war.
> I answer in my own words; it proposes a value; I click to accept.

At the PI question (I type "me"):

> A vague answer gets a clarifying question, not a guess.

At "could the data include minors?":

> This is the IRB's question. Here, the accounts are news organizations, so: no.

Skip-ahead caption, then the identifier question:

> I've skipped ahead through platform, channels and dates. Now the privacy question: if I
> need account identifiers, they are pseudonymized with a keyed hash in memory, before
> anything is written. Raw identifiers? Most studies shouldn't keep them. No.

At the verdict:

> The finished spec is checked immediately against the platform rules and my institution's
> policy. A pass here is not IRB approval; it means a pipeline can be built.

If the assistant is unavailable, the script answers directly and says so on screen. Say:
"The assistant is optional; intake works offline."

## Scene 3: spec checker (~40 s)

> Here's a realistic first draft of the same study. It fails, and says why in plain
> language: IRB status "none" for data about people; raw identifiers kept with no
> justification; Telegram sender phone numbers, a field the rules file doesn't allow; and
> YouTube data kept for two years when YouTube's policy allows thirty days.
> Nothing is built until these are fixed.

Load the fixed version:

> Fixed: IRB submitted, identifiers pseudonymized, thirty-day retention. It passes, with
> warnings that go into the IRB draft, and here is the pipeline the assembler would build.
> Catalog components only.

## Scene 4: platform catalog, then X (~40 s)

> The catalog: twenty-six platforms, ten official APIs and fifteen browser-capture imports,
> each with a machine-readable rules file signed off by a named person. Douban has no
> compliant route, so a spec naming it fails closed. Let's open X.
>
> Every platform has a rules file. Each number cites the platform's own documentation.
> A named person signed off this file, and the sign-off is pinned to a hash of its exact
> content. Change one character and the sign-off stops counting. The sharing tier comes from
> the same file: for X, a public package may contain post IDs only, under this clause of the
> Developer Policy.

## Scene 5: live study (~70 s, including about 10 s of collection)

> A preset study: official accounts of news organizations on Telegram, YouTube and
> Bluesky. The verdict comes first; if it failed, nothing would be collected. Run.

While collecting:

> This calls the live APIs through the same pipeline. Identifiers are pseudonymized before
> they touch disk, and each account has a record cap so a demo stays small.

Results:

> Counts, run time, known gaps and quota used. Timelines per platform; orange is a keyword
> match, a filter and not a classifier, so these are descriptive counts, not findings.
> Cross-platform signals, with first-seen times within this sample only.
> (Scroll past post text.) Post text stays on this local screen; it isn't logged or
> exported. Provenance: spec hash, run ID, and the sign-offs this run used. And a draft
> methods paragraph for this exact spec, marked as a draft for IRB review.

If `--offline` (or the live run failed), the caption says it is opening the most recent
saved run. Say: "This is yesterday's real run, rebuilt from its own files on disk."

## Scene 6: web terminal (~60 s)

> The same steps from the command line. The page can only name a scene; the commands are
> fixed on the server.

Export:

> A public replication package from that study. Each platform's rules decide what goes in:
> YouTube and Telegram, daily counts only; Bluesky is excluded because its rules file has no
> cited sharing clause; and X, which wasn't in this run, would be IDs only. The package
> verifies.

Tamper:

> Change a single byte in one data file. Verification fails and names the file.

Governance:

> Now edit one number in a copy of the YouTube rules, the daily quota, without a new
> sign-off. The check fails closed: the sign-off no longer covers the file. Here are the
> hashes. The real, signed rules still pass.

## Scene 7: close card (~9 s)

> Compliance as data. Privacy at collection. Replication packages that obey each
> platform's terms. Next: multi-week runs at scale, and an outside pilot with time-saved
> numbers.

## Fallback plan

| Problem | Do this |
|---|---|
| Anthropic API slow or down | Let it run: the "thinking" caption covers waits. On failure the app says so and the script types answers directly. Or turn the assistant off; intake works offline. |
| Live study fails or hangs (network, FloodWait, quota) | The script falls back to the newest saved run and says so on screen. Manually: `--offline`, or open /study, scroll to "Earlier runs on this machine". |
| Live study shows FAIL | A rules file changed after sign-off. Stop; re-run pre-flight step 1. Don't record around it. |
| A terminal scene ends "expectation not met" | Read the red line. Usually a stale sign-off (step 1) or no collected study (step 4). |
| Server restarted mid-take | Results pages reload from `~/.cct/studies/`; nothing is lost. |
| Need one scene again | `--scene N` (0 title, 1 overview, 2 intake, 3 checker, 4 catalog and X, 5 study, 6 terminal, 7 close). |

## Honest limits to say if asked

- Topic matching is a keyword filter, not a classifier; results are descriptive.
- Record caps mean timelines cover a sample of the window, not totals.
- Bluesky is excluded from packages until someone cites a sharing clause; that is the
  fail-closed default, not a judgment about Bluesky's terms.
- X is not in the live study: no X credentials on this machine.
- cct drafts IRB language; the IRB decides.
