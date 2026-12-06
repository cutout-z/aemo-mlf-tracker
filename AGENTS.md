# Repo contract: AEMO MLF Tracker (`cutout-z/aemo-mlf-tracker`)

Read this before touching anything, for a design pass or a logic/integrity pass. It says how work
here is allowed to happen; a task brief says what to do. The family conventions and shared AEMO facts
below are generated from the `agent-contracts` repo; where this file's repo-specific rules are
stricter, they win.

<!-- BEGIN agent-contracts:family -->
<!-- source: family/AGENTS.family.md sha256:38f7d7ed6209 — edit in cutout-z/agent-contracts, not here -->
## Family conventions (every repo, every agent)

*Generated from `agent-contracts/family/AGENTS.family.md`. Edit it there, never here: a drift check
reports any local edit.* These apply to every agent (Hermes, Claude Code, Codex or any other),
whatever app drives it. Where this repo's own rules (above or below this block) are stricter, they
win. Machine-specific conventions (which checkout is which, the lane runtime, where memory lives)
are in the owner's private contract, which reaches agents through their user-level instructions
where a harness supports it.

### Branches, concurrency, cleanup

- Work in a working clone, on a branch, never in a live or serving checkout: a live checkout is what
  serves or publishes, so an edit there goes out unreviewed. Merge to `main` only if this repo's
  contract says the agent may; otherwise push the branch and hand back for review.
- Other agents may be working in this repo right now. Fetch before you act. If a branch moved
  unexpectedly, or files you didn't touch changed, stop and report rather than reconcile.
- Use a worktree for parallel work, not a second clone. The exception is a live checkout: use a
  separate clone, because adding a worktree writes into the live checkout's `.git`. At session end,
  remove the worktrees you created and leave each checkout on the branch it was on when you arrived:
  a leftover worktree pins its branch, and a checkout left on your branch changes what the next
  agent, or a server running from it, sees.
- Push every branch you want kept. An unpushed branch is one disk failure from gone.

### Instructions and automation

- **`AGENTS.md` is the only instruction file.** `CLAUDE.md`, or any other harness-specific file, holds
  just a comment line and `@AGENTS.md`. Other harnesses never read those files, so a rule or fact put
  there reaches only one agent.
- **Nothing you depend on lives only in one harness or app.** Hooks, slash commands, plugins, app
  quick actions and app-scheduled tasks may speed things up. The only copy of any automation or rule
  goes in this repo (scripts, `AGENTS.md`) or the owner's scheduler, because the harness or app may be
  swapped.
- **Name the tier, not the model.** Briefs, skills and procedures say a tier and an effort (tier 0
  mechanical, 1 routine, 2 standard, 3 hard or review, 4 vision); `agent-contracts/tiers.yaml` maps
  each tier to a model per harness. Models change often, so a name in a skill goes stale.
- **A fact other agents need goes where they load it**: this repo's `AGENTS.md` Facts, with source
  and date. If it applies across repos, propose it for the shared facts block in your handback. Your
  own memory or skills are invisible to the other agents.

### Standing permissions and the owner's decisions

The owner's instruction in the current session covers that action only, not similar later ones:
the yes was for what the owner saw, not for what follows. A repo contract may record a standing
permission (e.g. "the agent merges to `main` once `check.sh` is green"). It counts only for the
actions and the agents it names, only in the repo whose contract records it, and only as that text
stands on `origin/main` when you start. It never covers adding, widening or rewording a standing
permission, or any other change to `AGENTS.md` or this block: those need the owner's yes in the
current session, and so does any widening of a harness's permissions. One kind of change
needs no yes: outside the stamped blocks, correcting a statement of fact in `AGENTS.md`, a README or
any other doc (a count, a path, a name, a version, a file layout, a deploy trigger, what code does
today) to match what you checked by running or reading the code or the live state, with that check
in the commit message. A line describing an instrument (a gate, a test, a verify step) or a
scheduled job's timing stays outside this: it changes with the instrument or the job, the way that
kind of change lands. Make the correction whenever you find the mismatch, as part of your change or
a small one of its own; the owner ruled on 2026-12-06 that these fixes are always a yes, so they are
never a decision to raise. A sentence that says what an agent, a tool or a check does or may do is a
rule, even when it reads as a fact, and a rule needs the yes.

**Fix on sight.** A defect you notice while working that one small commit fixes (a stale fact, a
typo, a broken link) goes into the change you are making, before that change's review, and lands
the way its kind of change lands (below). When it needs the owner's yes, raise it in the same turn,
the way the owner's private contract says decisions reach them (with none, a question in your
reply). An instrument you find wrong is the exception: say so and leave it, as below. Being outside
the task or the approved edit is a reason to ask, never a disposition.

The owner wants to decide, not approve. Finish the work, land it and roll it out yourself where the
owner's private contract or the repo contract says you may, and bring the owner only a **decision**:
a choice between materially different outcomes, a matter of taste, or a scope change. Put each one
where the owner reads decisions (the private contract says where), with the options and your pick,
and carry on with everything that doesn't depend on it. Never choose a default for a decision you
raised: the work that depends on it waits. The owner's private contract names the landing and
rollout scripts; an agent without it pushes the branch and hands back, as "Branches" above says.

Some things keep a condition however the work is landed, and some stay the owner's. Name each one
you touch in the handback:

- **Publishing**: anything that changes what other people can see (`main` on a published repo,
  Pages, public data files) lands only through the landing script with a reviewer's verdict on
  record.
- **Data and ETL**: data files, pipeline code and data contracts (columns, keys, paths, schemas)
  land only with a reviewer's verdict on record (the landing script takes it, quoted from the review that ran, never written for the flag). Lanes, dashboards
  and other repos read them, and a change breaks them silently.
- **The instruments**: `check.sh`, guard tests, audit and verify scripts. They are how anyone,
  including you, knows a change works. Never weaken one to make something pass. If one is wrong,
  say so and leave it.
- **Another agent's state**: another agent's memory, config or notes, and the vault notes other
  agents are generated from. The owner says which of these any agent may change without asking; the
  rest wait for the owner's yes. The owning agent can't see your edit, so commit it where it's
  visible, and edit the source rather than a generated copy.
- **Backups and the owner's media**: never touched by any agent, and never a target of a cleanup,
  sync or delete.
- **Scheduled jobs and services** change through the rollout script where one covers them; a job the
  script doesn't know waits for the owner.

Never read, quote or commit secrets (`.env`, auth files, keys, tokens): repos, transcripts and
handback notes get copied and published.

### Verification standard

- A change is done when you have seen the evidence yourself, in this turn: name the command that
  proves it, run it, and read its full output and exit code (tests: exact counts, failures named,
  pre-existing failures shown to exist on `main`; UI: a real browser render, or a plain statement that
  it wasn't rendered and why). "Should work" is not a status (adapted from obra/superpowers
  `verification-before-completion`).
- For a fix, show its test fails with the fix reverted and passes with it applied; otherwise nothing
  shows the test exercises the fix. Run the reverted side in a scratch worktree at the base commit
  with only the new test copied in, and leave your working copy as it is: a file swapped behind the
  edit tool makes its next write fail with "File has been modified since read".
- Don't relay another agent's or subagent's numbers. Re-run or read the evidence yourself: a relayed
  number can't be traced, and you are the one signing the handback.
- A repo's **verify recipe** is the end-to-end check its `AGENTS.md` names: the steps that run the
  real app or pipeline and inspect the result. Run it before you call a change done. When a repo has
  none and you worked out how to run it, put those steps in the handback as a proposed recipe.
- Three fix attempts on the same failing check is the limit, unless a narrower one applies (a
  review's round cap). An attempt is a change made as the fix; a diagnostic probe is not one. When the
  third still fails, the cause isn't understood: stop fixing and bring the owner a decision, with
  options and your pick, the failing output and what each attempt changed (the private contract says
  where; with none, a question in your reply).
- A flaky test is a defect to report. Re-run it to show the flake and report every run, green and
  red, on the base as well as on your change: a test that flakes only with your change is your
  change's failure. Then trace the cause. In the code under test, it is a defect to fix like any
  other; in the test itself, it is an instrument found wrong: say so and record it where it will be
  picked up. A failure shown flaky on the base doesn't block your change. A retry, sleep or skip added
  to the code or config hides the failure from every later run.

### Attribution and handback

- **Every commit names its agent** in a trailer, so audits and the owner's digest can tell which agent
  made each change, whatever app drove it: `Co-Authored-By: <Agent> <model> <email>`, e.g.
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. `<Agent>` is one word (`Claude`,
  `Codex`, `Hermes`, …); `<model>` is the model name without a provider prefix (e.g. `Opus 5.5`,
  `deepseek-v4.1-flash`). The email goes in angle brackets: Claude `noreply@anthropic.com`, Hermes
  `noreply@nousresearch.com` (as in existing commits), any other agent `<agent>@agents.invalid`.
  Audits match the key case-insensitively and the first word of the value.
- **Commit with the repo's configured identity.** Never set or override `user.name` or `user.email`,
  and never pass `--author`: on a public repo, author fields are published.
- **End every piece of work with a handback note.** It is the durable record; app session lists and
  an agent's memory are not, and both may be swapped. Use the repo's own path and branch convention
  if it has one; it wins, including whether notes merge. Otherwise use
  `handbacks/<YYYY-MM-DD>-<topic>.md`. On a repo whose `main` is published (a public repo, or one that
  deploys or builds a site from `main`), commit the note on its own branch, `handback/<your-branch>`:
  push it, and never merge or delete it, so the record survives the work branch's merge without
  landing on `main`. On a public repo every pushed branch is public too, so keep notes there free of
  private details. The frontmatter goes above the first line of any repo template:

  ```yaml
  ---
  project: <project name as on the owner's dashboard>
  agent: <the trailer's Agent, lowercase: claude, codex, hermes, …>
  branch: <branch>
  pr: <owner/repo#number, one per PR; or none>
  status: <one line>
  closes: []                      # dashboard To-Do ids (c + 16 hex) this work finishes
  noticed:                        # everything seen and not finished; [] when nothing was
    - "<item> -> done: <evidence>"
    - "<item> -> tracked: <where it will be picked up>"
    - "<item> -> decision: <the card>"          # `-> card:` means the same
    - "<item> -> blocked: <what blocks it>"
  outstanding:                    # only decisions and items blocked outside the session
    - "decision: <the choice, where the card is>"
    - "to-do [mac-local] <item>; blocked on: <what>"   # the words `blocked on:` literally; [mac-local] = the owner's hands or login
  ---
  ```

  **A finished To-Do closes with the work.** When your work finishes a To-Do on the owner's dashboard,
  name its id (`GET /api/capture` lists the open ones): a line `Closes To-Do: <id>` in the PR body, and
  the id in `closes:`. The landing script closes each one when the PR merges; with no PR to land, close
  it yourself (`POST /api/capture/<id>/close` with an `X-Requested-With` header). A To-Do the work only mentions stays open.

  Then cover what changed, the evidence, what's left, and any decision the brief didn't cover. A
  `noticed:` item without one of the four dispositions, or an `outstanding:` item that names no
  blocker, is the mistake the drift scan flags on every note that has no `merged:` line (the field
  this schema replaced).
<!-- END agent-contracts:family -->

<!-- BEGIN agent-contracts:aemo-facts -->
<!-- source: facts/AEMO-FACTS.md sha256:b1d367751e0f — edit in cutout-z/agent-contracts, not here -->
## AEMO shared facts — every agent, every repo

One canonical home for cross-repo AEMO domain facts, so a fact established in one repo is never
invisible to an agent working in another (the battery-MLF lesson, 2026-10-05: the TLF orientation
was established inside one repo's rollout doc while other agents recomputed with the wrong factor).

**Who reads this:** any agent (Hermes, Claude Code, Codex) working in an AEMO repo. It is stamped
into each AEMO repo's `AGENTS.md` between `agent-contracts:aemo-facts` markers, and the logic-pass procedure
points here instead of duplicating facts. A fact here overrides anything remembered or re-derived.

**Read beside it (2026-10-21; paths in the `cutout-z/agent-contracts` checkout on `main`):** for a logic pass,
`agent-contracts/facts/aemo-logic-pass.md`; to pull NEMWEB, MMSDM or nemosis data, `agent-contracts/facts/nem-market-data.md`;
for an ETL publish or health failure, `agent-contracts/docs/data-pipeline-safety.md`.

**Maintenance:** append with date + source; supersede in place (`~~SUPERSEDED~~ <date> <reason>`).
Location: `agent-contracts/facts/AEMO-FACTS.md` (git, `cutout-z/agent-contracts`). Edit here only; `scripts/stamp.py` copies it into each AEMO repo's AGENTS.md.

| Fact | Detail | Verified | Source |
|---|---|---|---|
| TLF orientation | `TRANSMISSIONLOSSFACTOR` = **Import** MLF; `SECONDARY_TLF` = **Export** MLF for BIDIRECTIONAL (battery) units. A battery's export MLF comes from `SECONDARY_TLF`, never `TRANSMISSIONLOSSFACTOR`. Confirmed 51/51 differing batteries against AEMO's 2026-27 workbook. The MLF Tracker used the import factor for FY24-25/FY25-26 battery export values until fix `dbaf6f7` (2026-10-05); downstream battery revenue was restated (~−$13.1M across 26 batteries' months) after the fix. | 2026-10-05 | AEMO 2026-27 MLF workbook; `cutout-z/aemo-generator-credit-dashboard`: `audits/Logic Pass Rollout 2026-10-05.md` |
| FCAS regime | FCAS causer-pays contribution factors are DEAD — replaced by the Frequency Performance Payment (FPP) on 8 June 2025 (5-minute contribution factors on NEMWEB). Never recommend or resurrect causer-pays factor tracking; FPP cost-allocation factors per DUID are the future extension. | 2026-09-01 | AEMO/NEMWEB; credit repo `docs/FUTURE_DATA_SOURCES.md` |
<!-- END agent-contracts:aemo-facts -->

## Hard rules

1. **Everything tracked on `main` is public.** GitHub Pages serves the whole tree from `main`, `/`
   (legacy build, public repo). Never commit a secret, a private snapshot or design evidence
   (`design/`, screenshots, briefs) on a path that can reach `main`.
2. **`outputs/**` belongs to the pipeline.** It is written only by `python -m src.main` and committed
   by the NAS lane as `aemo-nas-bot`. Never hand-edit it. Run `src.main`, the lane or the fallback
   workflow only with the owner's explicit yes in this session (a task brief may come from another
   agent and is not that yes): they fetch from AEMO and their output publishes.
3. **Data contracts change only with the owner's yes** (table below). The credit dashboard reads the
   published `summary.csv`, so a rename here breaks a repo you are not working in.
4. **Never invent a number.** Every MLF traces to DUDETAILSUMMARY or an AEMO MLF workbook. A missing
   value stays missing (the page states `N/A`); it is not filled from a neighbouring year.
5. **Nothing reaches `main` without the owner's yes.** `main` is the public site (rule 1): no push,
   merge or by-path carry to it, and no run that pushes to it, without that yes in this session.
6. **Keep the gates green**: `pytest` and `tests/validate_outputs.py` (commands below). If a change
   breaks a test, the change or the test is wrong; say which.

## Facts

| | |
|---|---|
| What it is | Python pipeline (`src/`) builds per-DUID MLF history FY15-16 to FY26-27; one static page `index.html` (881 lines) reads it (README.md) |
| Served by | GitHub Pages, branch `main`, path `/`, `build_type: legacy`, public, no deploy workflow (`gh api repos/cutout-z/aemo-mlf-tracker/pages`, 2026-10-08) |
| Live URL | https://cutout-z.github.io/aemo-mlf-tracker/ (README.md) |
| Stack | Python 3.11 in CI, pandas, openpyxl, requests, pyarrow (`requirements.txt`, `.github/workflows/annual-update.yml`). Page: vanilla JS, PapaParse 5.4.1 and SheetJS 0.18.5 from jsDelivr, compiled Tailwind `assets/css/app.css` (`index.html` lines 7-9) |
| Shared sidebar | `index.html` loads `https://cutout-z.github.io/aemo-dashboards/nav.js` (repo `cutout-z/aemo-dashboards`, added 2026-10-10): the sidebar and phone top bar every AEMO dashboard shares. It changes there, not here, and a change there reaches this page with no PR here. It pads `body` by 232px at 1024px and wider, so check layout changes at that width. Keep the tag plain (not `defer`) at the end of `<head>` |
| Production lane | NAS runner (QNAP `ai-wif-runner`), `nas-job aemo-mlf-tracker` runs `deploy/run-update.sh` with `--full-refresh`: pipeline, validator, `git add outputs/`, commit as `aemo-nas-bot`, push `main`, then `python -m src.post_publish_check` (deploy/README.md, deploy/run-update.sh) |
| Lane schedule | Monthly, on the 8th at 01:00 AWST. Source: the owner's host crontab `0 1 8 * *` as of 2026-10-08 (unverified: not in this repo; README.md says the schedule lives in the NAS runner configuration). The extra 15 April run was dropped on 2026-10-07 (same crontab read; unverified: not in this repo). The draft column depends on the March run: AEMO publishes the next-FY draft early in March (2 March in 2026) and the final by 1 April (`deploy/README.md`). If the March run's `run_status.json` says the draft was not yet published, trigger a manual run later in March, with the owner's yes (rule 2), or the draft is never shown |
| Fallback | `.github/workflows/annual-update.yml`, `workflow_dispatch` only; it also commits `outputs/` and pushes |
| Gitignored | `data/` (caches, workbooks), `tools/` (Tailwind binary), venvs (`.gitignore`) |
| Downstream | `aemo-generator-credit-dashboard` `src/fetch_mlf.py` fetches `…/aemo-mlf-tracker/outputs/summary.csv` and reads `DUID`, `CONNECTIONPOINTID`, `FYyy-yy`, `FYyy-yy (Draft)` |

### Data contracts (no change without the owner's yes)

| Contract | Defined in | Read by |
|---|---|---|
| `outputs/summary.csv`: 38 columns today (`DUID … DUID_TYPE, STATUS`), 722 rows (2026-10-07 data) | `src/analyse.py` | page, validator, credit dashboard |
| Column patterns `FYyy-yy`, `FYyy-yy Import`, `FYyy-yy (Draft)`, `FYyy-yy (Draft) Import`; `PREVIOUS_DUIDS`, `LATEST_MLF`, `YOY_CHANGE`, `IMPORT_YOY_*` | `src/analyse.py` 164-312 | page (`isDft`, import columns), `src/fetch_mlf.py` draft regex |
| `outputs/{NSW,QLD,VIC,SA,TAS}_mlf.xlsx` | `src/excel_output.py` 53 | page `EXCEL_FILES` |
| `outputs/run_status.json` keys (`run_date`, `mmsdm_month`, `final_workbook`, `draft_workbook.state` …) | `src/main.py`, `src/config.py` | page footer, validator input-age checks, `src/post_publish_check.py` |
| `DUID_TYPE` labels = README "Asset type labels" table | `src/generators.py` | `tests/test_repo.py` pins them equal |
| Validator bounds: 400+ rows, MLF in [0.5, 1.5], 5 regions, YoY within 0.001 | `tests/validate_outputs.py` | lane and fallback gate before commit |

## Local preview and verify

```bash
cd <repo> && python3 -m http.server 9380 --bind 127.0.0.1
# http://127.0.0.1:9380/   serves the repo root, as Pages does; the page fetches outputs/ relatively
```
9380 is this repo's port (branch `design/2026-10`: `scripts/verify-design.py`,
`scripts/verify-interactions.py` and its `AGENTS.md`). Do not take another port: 9360, 9370, 9381 and
9382 belong to sibling AEMO repos (their `AGENTS.md` and design gates). Cloud browsers cannot reach `127.0.0.1`; use
Playwright. Done means a real browser shows the tables filled from `summary.csv`, the footer filled
from `run_status.json`, and no console errors.

```bash
cd <repo> && python3 -m pytest -q tests      # baseline 2026-11-17 at 7a2261f: 110 passed with node; 105 passed + 5 skipped without
cd <repo> && python3 tests/validate_outputs.py  # exit 0 = "All validations passed"
```
- `tests/test_page.py` (5 tests) runs `index.html` functions under `node` and **skips** without it.
- The validator's workbook cross-check needs `data/final_mlf_<fy>.xlsx` (gitignored; only a pipeline
  run creates it). On a fresh clone it prints "skipped workbook cross-check"; that is environmental.
- The validator's input-age checks compare `run_status.json` to today (archive month 75 days, list
  60 days), so a checkout whose `outputs/` is old fails locally without any regression.
- The design gates `scripts/verify-design.py` and `scripts/verify-interactions.py` and
  `scripts/build-css.sh` exist only on branch `design/2026-10`, not on `main`.

## Pitfalls that have bitten

- **Battery MLF orientation** (fixed `dbaf6f7`): see the TLF-orientation fact in the aemo-facts block
  above. Repo-specific guards: orientation is set per record from `DISPATCHTYPE` in `_orient_mlfs`,
  `src/analyse.py` 13-27; `tests/test_analyse.py`
  (`test_bidirectional_export_is_secondary_tlf`, `test_battery_yoy_matches_final_workbook_orientation`),
  `tests/test_validate_outputs.py::test_workbook_cross_check_catches_swapped_batteries`, and the
  validator's `check_against_final_workbook` (≥ 90% battery match, only when the workbook is cached).
- **A re-registered battery is one asset.** AEMO re-registered batteries as bidirectional units under
  new DUIDs in 2024-25 (HPRG1 → HPR1); the new row carries the old history and `PREVIOUS_DUIDS`
  (`e835396`, README). Do not split them back into two rows.
- **AEMO's missing file is a 403, not a 404.** A workbook that does not exist redirects to `/404`, a
  Cloudflare page returning 403. The redirect chain means "not published"; any other 403 or challenge is
  "blocked" (`dc752a9`). A blocked draft in March turns the lane RED after publishing (`ebb93db`).
- **Staging an ignored path kills the commit step.** The fallback ran `git add outputs/ data/*.feather`;
  git exits 1 on an ignored path, so it could never publish (`72b992e`). `tests/test_repo.py` checks
  every `git add` in the runners against `.gitignore`.
- **Docs are tested.** `tests/test_repo.py` fails if README.md or deploy/README.md dates the draft to
  October (AEMO publishes it early in March) or if the README type table drifts from the labels.
- **Merging a design branch by path.** Design work reaches `main` by carrying named files only, and
  only with the owner's yes (rule 5). A carry once took `index.html` but not `assets/css/app.css`
  (`dc35712`: "Carries index.html only"), and `df30df3` had to add the compiled stylesheet. Print the
  carry list and check `app.css` is in it.
- **The lane resets `main`.** If `git pull --ff-only` fails it runs `git reset --hard origin/main`
  (`deploy/run-update.sh`), so whatever is on `origin/main` is what the next run builds and publishes.
- **`FY_END` follows the clock** (`src/config.py`): from April the new FY is expected. A test or
  check that hard-codes the current FY will break each April.

## Working alongside other agents

- The NAS lane (`aemo-nas-bot`) is the only routine writer of `outputs/` and pushes straight to `main`.
  Regenerated data from a logic pass has gone in as an owner-authored commit (`d78af62`, `3b7f102`).
- The credit dashboard depends on this repo's published CSV. A logic fix here publishes first, then the
  credit refresh runs (owner step 2 in `cutout-z/aemo-generator-credit-dashboard` `audits/Logic Pass Rollout 2026-10-05.md`). Say in the handback if its inputs changed.
- Branch `design/2026-10` carries an older design-pass-only `AGENTS.md`/`CLAUDE.md` (736 rows, "draft
  in October"). This file replaces them; do not merge those two files from that branch.
- If you need data that does not exist (e.g. a cached workbook), stop and say so. Do not synthesise it.

## Handback checklist

- [ ] `pytest -q tests` result stated as counts (baseline 2026-11-17 at 7a2261f: 110 passed with node; 105 passed + 5 skipped without); any skip named (node missing?).
- [ ] `tests/validate_outputs.py` exit code stated, and whether the workbook cross-check ran or skipped.
- [ ] `git diff --stat origin/main` shows no `outputs/**` unless the task was a regeneration the owner asked for.
- [ ] Any data-contract change named, with the owner's yes and its effect on `src/fetch_mlf.py` downstream.
- [ ] `src/analyse.py` touched: battery tests pass, and a battery spot check (old and new DUID) against
      AEMO's workbook is reported.
- [ ] Page changed: checked in a real browser at 127.0.0.1:9380 (desktop and phone width), console clean;
      `assets/css/app.css` rebuilt and committed if classes changed.
- [ ] README updated if behaviour, sources or type labels changed (the tests read it).
- [ ] Short report: what changed, what was verified and how, what is unverified or half-done.
