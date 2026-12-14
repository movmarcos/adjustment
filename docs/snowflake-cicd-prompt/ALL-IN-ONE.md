

<!-- ===== FILE: 00-README.md ===== -->

# Snowflake CI/CD Template — Prompt Pack

## What this is

This folder is a complete, self-contained specification for building a reusable
CI/CD template for teams that deliver to Snowflake. It is written to be handed
to an AI coding assistant (or an engineer) who has **no access to the
conversation where it was designed**. Everything needed is in these files.

The template must work for any team that uses any combination of:

- Snowflake **DCM Projects** (declarative objects)
- **dbt Projects on Snowflake** (dbt deployed and executed inside Snowflake via Snowflake CLI — not dbt Core on a server)
- **Streamlit in Snowflake** apps
- **Snowflake App Runtime** apps (Node.js / Next.js, deployed with `snow app`)
- **Python applications** installed on Windows servers and run by a scheduler

CI runs in **GitHub Actions**. CD runs in **Octopus Deploy**. This split is a
hard constraint, not a preference.

## Files and reading order

| File | Content |
|---|---|
| `01-context-and-constraints.md` | The environment, hard constraints, people |
| `02-architecture.md` | The three layers, manifest, component contract, package |
| `03-branching-and-releases.md` | Branch model, release automation, hotfix, calendar |
| `04-task-runner.md` | The PowerShell task runner (single interface) |
| `05-ci-github-actions.md` | Exactly what CI runs, workflow by workflow |
| `06-cd-octopus.md` | Exactly what CD runs, Octopus structure |
| `07-environments-and-databases.md` | Database naming, INT, PR databases, clones, migrations |
| `08-testing.md` | Test layers and where each one runs |
| `09-python-server-apps.md` | Server layout, uv, versioned folders, `current` link, DR |
| `10-developer-guide.md` | The documentation to generate for developers |
| `11-open-decisions.md` | Decisions not yet confirmed, with the default assumed here |
| `12-acceptance-criteria.md` | Delivery phases and how to know each is done |
| `13-glossary.md` | Terms used in this pack |
| `local-values.example.yml` | Placeholders to fill in inside the company |

## Instructions to the AI assistant

You are helping build this template inside a company network. Follow these rules.

1. **Read all files before writing anything.** Then summarise your understanding
   and list anything that conflicts with what you can see in the real
   environment.
2. **Inspect before you create.** A PowerShell task runner already exists
   (Taskfile-inspired, see `04-task-runner.md`). Read it first and extend it.
   Do not rewrite it from scratch unless asked.
3. **Never invent CLI flags.** Snowflake CLI and Octopus CLI change between
   versions. Before using any command, run `<command> --help` on the installed,
   pinned version and use what it reports. The commands in this pack describe
   intent; the installed help output is the authority on syntax.
4. **Work in the phases of `12-acceptance-criteria.md`.** Stop after each phase
   and wait for review. Do not generate everything in one pass.
5. **Use placeholders, never real values.** Anything company-specific comes from
   `local-values.yml` (a copy of `local-values.example.yml` that is filled in
   locally and is git-ignored in any public location). Never hardcode hosts,
   URLs, account names, team names or database names.
6. **Ask when a decision is open.** `11-open-decisions.md` lists defaults. Use
   the default, mark it clearly in the code with a `DECISION:` comment, and
   list it in your phase summary.
7. **Explain every choice a reviewer could question** in a short comment or in
   the phase summary: what you chose, why, and what you rejected.
8. **Assume the developers have little Git experience.** Anything that requires
   Git knowledge must be automated or wrapped in a runner command.

## What must never happen

- A CI job holding credentials for TEST, RLSE or PROD.
- A deployment step that compiles, resolves versions or decides what to ship.
- A person creating a release branch, a tag or a back-merge by hand.
- A database name, host or secret written directly in code.
- A marketplace GitHub Action used without confirming it is mirrored internally.


<!-- ===== FILE: 01-context-and-constraints.md ===== -->

# 01 — Context and constraints

## The situation today

- A data engineering team (about four developers plus a change lead) delivers
  to Snowflake. Other teams in the company do similar work and are expected to
  adopt the same template.
- Deployments are mostly manual.
- Current Git flow: a person opens a release branch from `main`; developers
  branch features from that release branch and merge back into it; after
  production, someone manually merges the release branch back into `main`.
  The manual steps are error-prone: fixes get lost, `main` is often stale.
- Each developer works against a personal clone of the production database.
  Cloning production takes about 15 minutes because ownership has to be
  transferred object by object to the development role.
- Python applications are copied by hand to a network share, one folder per
  environment, and a scheduler (Control-M) runs them from there.
- Production releases are planned (roughly every two weeks) with a defined
  numbering scheme. The date can move, and emergency changes happen.
- The team's version-control knowledge is weak. The design must protect them
  from Git rather than train them in it.

## What the template must deliver

1. A branch and release model where nobody creates release branches, tags or
   back-merges manually.
2. Automated tests at pull request, integration and release level.
3. One reusable template repository that any Snowflake team can adopt by adding
   a small manifest to their own repository.
4. Support for DCM, dbt Projects on Snowflake, Streamlit, Snowflake App Runtime
   (Next.js) and server-side Python applications.
5. Python applications installed on the servers themselves, not on a share.

## Hard constraints

| Area | Constraint |
|---|---|
| Source control | GitHub Enterprise Server, on-premises. Version to be confirmed. |
| CI | GitHub Actions only. Self-hosted runners, assumed Windows. |
| CD | Octopus Deploy only. GitHub Actions must not deploy to named environments. |
| GitHub Actions | No marketplace actions by default. Prefer plain `run:` steps. Any action needed must be listed so it can be mirrored internally. |
| Python packages | Installed only from the internal JFrog Artifactory. JFrog is not used to store release artifacts. |
| Release artifacts | Stored in the Octopus built-in package feed. |
| Scripting | PowerShell. Confirm whether Windows PowerShell 5.1 or PowerShell 7 is available on runners and servers; write for the lowest version present. |
| Snowflake access | Snowflake CLI (`snow`), version pinned per repository. |
| Task tooling | The public Taskfile binary cannot be used. A custom PowerShell runner replaces it. |
| Python tooling | `uv` is permitted. Lock files are resolved against JFrog. |
| Governance | A DevOps team owns the platform and wants to review and control the shared templates. |
| Servers | Windows. All servers, including production and DR, can reach JFrog. |

## Out of scope for now

- The Control-M job definitions repository (job JSON). One one-time path change
  is required there; see `09-python-server-apps.md`.
- Power BI deployment. It lives in a separate repository.
- Snowflake account-level disaster recovery/replication.

Design so that these can be added later as separate Octopus projects without
changing this template.

## Environments

There are four stages. TEST and RLSE have many parallel "slots" because several
projects run at the same time.

| Stage | Purpose | Slots |
|---|---|---|
| DVLP | Development, integration, pull request validation | Free-form suffix |
| TEST | System integration testing (SIT) for projects | 1 to 15 |
| RLSE | QA / release candidate validation | 1 to 15 |
| PROD | Production. Two servers: primary and DR | none |

Business-as-usual (BAU) changes skip TEST: they go DVLP → RLSE → PROD.
Project work goes DVLP → TEST → RLSE → PROD.

Database naming is described in `07-environments-and-databases.md`.

## People and roles

| Role | What they do in the new model |
|---|---|
| Developer | Opens pull requests to `main`. Adds a label when a fix must go to an existing release. Nothing else. |
| Change lead / reviewer | Reviews pull requests, approves, clicks release buttons when needed. |
| Release manager | Maintains the release calendar, finalises a release after QA sign-off, approves production. May be the same person as the change lead. |
| QA | Tests the release candidate in an RLSE slot. |
| DevOps | Owns runners, Octopus, the templates repository review (CODEOWNERS). |
| Bot | A GitHub App or machine identity that cuts branches, cherry-picks, tags. |


<!-- ===== FILE: 02-architecture.md ===== -->

# 02 — Architecture

## The governing rule

> **CI never touches a named environment. CD never builds or decides anything.**

- CI (GitHub Actions) validates a change and produces **one versioned package**.
- CD (Octopus) takes that exact package and promotes it through environments.

The package that was tested is the package that reaches production.

## Three layers

### Layer 1 — Central templates repository

One repository, owned jointly with DevOps (CODEOWNERS review). It contains:

- Reusable GitHub Actions workflows (`on: workflow_call`), versioned by Git tag
  (`@v1`, `@v1.2.0`). Consumer repositories reference a tag, never a branch.
- The PowerShell task runner and its component adapters, versioned the same way.
- The release calendar (`release-calendar.yml`) shared by all teams.
- Octopus process definitions / step scripts (as code where the Octopus version allows).
- A scaffold for a new consumer repository.
- The developer documentation described in `10-developer-guide.md`.

Suggested layout:

```
templates-repo/
├── .github/workflows/        # reusable workflows (workflow_call)
├── runner/
│   ├── run.ps1               # entry point
│   ├── lib/                  # shared functions (logging, naming, snow wrapper)
│   └── adapters/             # one file per component type
├── octopus/                  # deployment process, runbooks, step scripts
├── scaffold/                 # starter files for a consumer repo
├── release-calendar.yml
├── docs/
└── tests/                    # Pester tests for the runner
```

### Layer 2 — The contract in each team repository

Each team repository adds:

- `pipeline.yml` — the manifest: which components exist and where.
- `tasks.yml` (or `.json`) — optional team-specific tasks and overrides.
- Thin caller workflows in `.github/workflows/` that only call the reusable
  workflows from Layer 1.
- `migrations/` — one-off scripts (see `07-environments-and-databases.md`).

Example manifest:

```yaml
# pipeline.yml
team: <TEAM>                     # used to build database names
snowflake_cli_version: "<PINNED_VERSION>"
runner_version: "v1"             # tag of the templates repo

components:
  - name: core_objects
    type: dcm
    path: snowflake/dcm

  - name: transformations
    type: dbt
    path: dbt

  - name: migrations
    type: migrations
    path: migrations

  - name: sample_dashboard
    type: streamlit
    path: apps/sample_dashboard

  - name: sample_portal
    type: nextjs
    path: apps/sample_portal

  - name: sample_loader
    type: python-app
    path: python/sample_loader
    install_root: 'D:\apps\sample_loader'   # same path on every server
    server_role: sample-loader              # Octopus target role
```

### Layer 3 — The runner as the only interface

CI, CD and developers all call the same command:

```
run.ps1 <task> [-Component <name>] [-Env <stage>] [-Slot <slot>] [-Version <v>]
```

Pipeline YAML and Octopus steps never call `snow`, `dbt`, `uv` or `npm`
directly. They call the runner. Consequences:

- A developer can reproduce any pipeline step locally with the same command.
- Adding a new component type means adding one adapter, not editing pipelines.
- Tool syntax changes are fixed in one place.

## Component types and the task contract

Every component type implements the same task names. A task that does not
apply to a type is a successful no-op with a log line.

| Task | Meaning |
|---|---|
| `lint` | Static checks. No Snowflake connection. |
| `unit` | Unit tests. No Snowflake connection. |
| `build` | Produce deployable files into the package staging folder. |
| `plan` | Show what a deployment would change in the target. Read-only. |
| `deploy` | Apply the component to the target. Idempotent. |
| `test` | Post-deployment tests against the target. |
| `rollback` | Return the target to the previous version, where the type supports it. |

Intended behaviour per type (verify exact CLI syntax with `--help`):

| Task | `dcm` | `dbt` | `migrations` | `streamlit` | `nextjs` | `python-app` |
|---|---|---|---|---|---|---|
| lint | SQL lint | SQL lint, project parse | SQL lint, naming and ordering check | Python lint | ESLint | Python lint, `uv lock --check` |
| unit | — | dbt unit tests if defined | — | pytest | project tests | pytest |
| build | copy definitions | copy project | copy scripts | copy app | copy source and manifest | copy source, `pyproject.toml`, `uv.lock` |
| plan | `snow dcm plan` | list `state:modified+` | list pending scripts | — | — | show current vs. new version |
| deploy | `snow dcm deploy` | `snow dbt deploy`, then `snow dbt execute … build` for modified models | apply pending scripts in order | `snow streamlit deploy` | `snow app deploy` | versioned folder + `uv sync` + switch `current` |
| test | plan shows no drift | `snow dbt execute … test` | ledger matches package | app object exists and is healthy | app service is running | self-check entry point, version check |
| rollback | redeploy previous package | redeploy previous project version | not supported (forward-fix only) | redeploy previous package | redeploy previous package | repoint `current` |

## Deployment order inside one deploy

1. `migrations` — `pre/` scripts
2. `dcm`
3. `migrations` — `post/` scripts
4. `dbt` — deploy project object, then build modified models
5. `streamlit`
6. `nextjs`
7. `python-app` — primary server, then DR server

All deploy tasks are idempotent: running the same package twice changes nothing
the second time. Because of that, a deployment always runs every component;
it does not try to work out which components changed.

## The package

CI produces one zip per build, pushed to the Octopus built-in feed.

```
<team>-<repo>.<version>.zip
├── pipeline.yml
├── tasks.yml
├── build-info.json        # version, commit sha, branch, build number, timestamp
├── runner/                # the exact runner version used to build
└── components/
    ├── core_objects/
    ├── transformations/
    ├── migrations/
    ├── sample_dashboard/
    ├── sample_portal/
    └── sample_loader/
```

The runner is included in the package so that Octopus uses the same runner
version that CI tested with.

## Versioning

Release numbering is `YY.NN` (year and release sequence), for example `26.23`.

| Source | Package version | Goes to |
|---|---|---|
| Push to `main` | `26.24.0-dev.<build>` | DVLP integration database only |
| Push to `release/26.23` | `26.23.0-rc.<build>` | RLSE slot (QA) |
| Tag `v26.23.0` on the release branch | `26.23.0` | RLSE verification, then PROD |
| Tag `v26.23.1` (hotfix) | `26.23.1` | RLSE verification, then PROD (expedited) |
| Push to `project/<name>` | `<next>.0-<name>.<build>` | TEST slot (SIT) |

The next release number for `main` comes from the release calendar.

## Credentials

| | CI (GitHub Actions) | CD (Octopus) |
|---|---|---|
| Snowflake | One service identity limited to `DVLP_<TEAM>_*` databases | One service identity per stage, stored as Octopus sensitive variables |
| Servers | None | Octopus Tentacle on each server |
| Git | Read, plus bot identity for branch/tag automation | None |
| Decides what ships | Yes: tests, version, channel | No: promotes only |

Prefer key-pair authentication for service identities, or workload identity
federation (OIDC) if the GitHub Enterprise Server and Snowflake setup allow it.
Never print secrets; mask them in runner output.


<!-- ===== FILE: 03-branching-and-releases.md ===== -->

# 03 — Branching and releases

## One rule for people

> **Everyone opens pull requests to `main`. Always.**
> A label on the pull request decides where else the change goes. A bot does the Git work.

Nobody creates a feature branch from a release branch. Nobody merges a release
branch back. Nobody creates a tag by hand.

## Branches

| Branch | Created by | Lifetime | Who can push |
|---|---|---|---|
| `main` | — | permanent | Nobody directly; pull requests only |
| `feature/<ticket>-<slug>` | Developer, via `run.ps1 start` | Days | The developer |
| `release/<YY.NN>` | Bot, on freeze day | Until two releases later | Bot only (via pull requests it opens) |
| `backport/<pr>-to-<YY.NN>` | Bot | Hours | Bot |
| `project/<name>` (optional) | Change lead | Weeks | Project developers, via pull requests |

## The normal flow

```
main  ──●──●──●──────●──────────●──────▶
         \  \  \      \          (fix merged to main first)
          feature PRs  \                \ bot cherry-pick
                        release/26.23 ──●──────●──▶ tag v26.23.0 ──▶ PROD
                        (bot, freeze day)       rc builds to RLSE
```

1. A developer runs `run.ps1 start <ticket>`. The runner updates `main` and
   creates `feature/<ticket>-<slug>` from it.
2. The developer commits and runs `run.ps1 submit`, which pushes and opens a
   pull request to `main`.
3. CI validates the pull request (see `05-ci-github-actions.md`).
4. After approval the pull request is **squash-merged**. One pull request
   becomes exactly one commit on `main`.
5. Every merge to `main` produces a `-dev` package that Octopus deploys to the
   integration database and tests.
6. On freeze day a scheduled workflow reads the release calendar and creates
   `release/<YY.NN>` from `main`. Builds from it are `-rc` packages deployed to
   an RLSE slot for QA.
7. After QA sign-off the release manager triggers **Finalize release**. The bot
   tags `v<YY.NN>.0` on the release branch head. CI builds the final package
   from that commit.
8. Octopus deploys the final package to RLSE once more (automatic verification)
   and then to PROD in the scheduled window, after manual approval.

### Why squash merge is mandatory

Automated cherry-picks only work reliably when one change is one commit.
Configure the repository to allow squash merge only. Disable merge commits and
rebase merges on `main`.

## Labels

| Situation | What the person does | What the bot does |
|---|---|---|
| Normal change | Pull request to `main` | Nothing extra; it ships in the next release |
| Bug found in QA | Pull request to `main` + label `backport` | After merge, cherry-picks the commit to the release branch that is in QA and opens a pull request there |
| Production emergency | Pull request to `main` + label `hotfix` | After merge, cherry-picks to the release branch that is live in production, opens a pull request; after it merges, tags the next patch version |
| Change must be left out of a release | Asks the change lead | Change lead triggers **Exclude from release**: the bot opens a revert pull request on the release branch only. `main` keeps the change. |

The bot finds "the release in QA" and "the release in production" from the
`status` field in the release calendar; nobody types a branch name.

### When the cherry-pick conflicts

The bot must not resolve conflicts. It:

1. Opens a draft pull request (or an issue if the branch cannot be pushed)
   titled `Backport of #<n> needs manual resolution`.
2. Assigns the change lead and comments on the original pull request.
3. Marks the release as blocked in the workflow summary.

### Exception path: fix cannot go to `main` first

Rarely, the code in `main` has moved so far that the production fix is a
different change. Only maintainers may then open a pull request directly
against the release branch. When it merges, the bot opens a **forward-port**
pull request to `main` so the fix is never lost. This path must be documented
as an exception, not offered to developers as an option.

## The release calendar

`release-calendar.yml` lives in the central templates repository so that all
repositories share numbering and dates.

```yaml
releases:
  - version: "26.22"
    freeze: 2026-12-03
    prod_window: "2026-12-05T18:00"
    status: live            # planned | frozen | live | retired
  - version: "26.23"
    freeze: 2026-12-17
    prod_window: "2026-12-19T18:00"
    status: frozen
  - version: "26.24"
    freeze: 2026-12-31
    prod_window: "2027-01-02T18:00"
    status: planned
```

- Changing a date is a one-line pull request to this file.
- The bot updates `status` itself (frozen at cut, live after production,
  retired when the next one goes live).
- A team may override dates in its own repository only if the central file
  allows it (`allow_team_override: true`).

## Automation workflows (all run by the bot identity)

| Workflow | Trigger | Action |
|---|---|---|
| Cut release | Schedule (daily check against the calendar) and manual button | Create `release/<YY.NN>` from `main`, set status `frozen`, open a tracking issue with the list of included pull requests |
| Backport | Pull request merged with label `backport` or `hotfix` | Cherry-pick (`-x`) to the target release branch, open pull request |
| Finalize release | Manual button (release manager) | Verify the release branch is green, tag `v<YY.NN>.0`, generate release notes from merged pull requests |
| Hotfix tag | Backport pull request with origin label `hotfix` merged | Tag next patch `v<YY.NN>.<P+1>` |
| Exclude from release | Manual button with a pull request number | Open revert pull request on the release branch |
| Forward-port | Pull request merged directly into `release/*` | Open pull request to `main` |
| Project sync | Weekly schedule, per `project/*` branch | Open pull request `main` → `project/<name>` |
| Branch hygiene | Pull request opened | Fail if the branch was not created from `main`, or if the name does not match the pattern |

### Important GitHub behaviour

Pushes and tags created with the default `GITHUB_TOKEN` do **not** trigger
other workflows. The bot must use a GitHub App installation token or a machine
user token for any push or tag that should start a build. Decide this with
DevOps before writing the workflows.

## Protection rules

Use repository rulesets if the GitHub Enterprise Server version supports them;
otherwise classic branch protection.

- `main`: pull request required, all required checks green, code owner review,
  branch must be up to date with `main` before merge, no force push, no delete.
  Enable a merge queue if available.
- `release/*`: same checks; only the bot and maintainers can open pull requests
  into it; no direct push.
- Tags `v*`: only the bot identity can create them. A tag therefore always
  means "built and verified by CI".
- Delete head branches automatically after merge.

## Projects that need SIT before `main`

Default: project work merges to `main` in small pieces that are harmless until
go-live (new objects nothing reads yet, disabled models).

If that is not possible, use a `project/<name>` branch:

- Developers open pull requests to the project branch, with the same CI.
- Builds from it deploy to a TEST slot reserved in `slots.yml`.
- The bot opens a weekly pull request from `main` into the project branch so it
  never drifts far.
- When SIT passes, one pull request merges the project branch to `main`. From
  there it follows the normal release flow.

## Two developers on the same change

| Case | How |
|---|---|
| Part A is harmless on its own | A merges to `main` first; B starts from updated `main` |
| A without B would break something | Both work on the same feature branch (same ticket) and open one pull request; CI validates both parts together |


<!-- ===== FILE: 04-task-runner.md ===== -->

# 04 — The task runner

## Background

The design is inspired by Taskfile (taskfile.dev): a declarative file of named
tasks and one command to run them. The Taskfile binary cannot be used in this
environment, so a PowerShell script reads a task file and executes the
commands, mostly through Snowflake CLI.

**A first version of this runner already exists. Read it before changing
anything**, keep its conventions where they are sound, and report what you
found: how it parses the task file, which PowerShell version it targets, which
tasks exist.

## Goals

- One entry point for developers, CI and CD: `run.ps1`.
- No external binaries beyond what is approved: PowerShell, Git, Snowflake CLI,
  `uv`, Node.js/npm for Next.js components, Octopus CLI in CI.
- Works on the lowest PowerShell version present on runners and servers.
- Deterministic and scriptable: correct exit codes, no interactive prompts when
  `-NonInteractive` or the `CI` environment variable is set.

## Command line

```
run.ps1 <task>
        [-Component <name> | -All]
        [-Env <DVLP|TEST|RLSE|PROD>]
        [-Slot <suffix or number>]
        [-Version <package version>]
        [-DryRun]
        [-NonInteractive]
```

- With no `-Component`, a pipeline task applies to all components in manifest
  order (deployment order from `02-architecture.md`).
- `-DryRun` prints the commands that would run and executes nothing that changes state.
- `run.ps1 --list` prints available tasks with a one-line description.

## Task file parsing

PowerShell has no built-in YAML parser.

- Keep the approach the existing runner uses if it has no external dependency
  problem.
- If it depends on a module (for example `powershell-yaml`), confirm the module
  is available from the internal repository on runners and servers.
- **Fallback rule:** if no approved YAML parser is available, the task file and
  the manifest are JSON (`tasks.json`, `pipeline.json`), parsed with
  `ConvertFrom-Json`. The rest of this pack is unaffected.

## Structure

```
runner/
├── run.ps1
├── lib/
│   ├── Config.ps1        # load manifest, tasks, local values
│   ├── Naming.ps1        # database names from Env/Team/Slot
│   ├── Snow.ps1          # wrapper around the Snowflake CLI
│   ├── Git.ps1           # start / sync / submit helpers
│   ├── Log.ps1           # structured, masked logging
│   └── Changed.ps1       # which components changed in a pull request
└── adapters/
    ├── dcm.ps1
    ├── dbt.ps1
    ├── migrations.ps1
    ├── streamlit.ps1
    ├── nextjs.ps1
    └── python-app.ps1
```

Each adapter exposes the same functions: `Invoke-Lint`, `Invoke-Unit`,
`Invoke-Build`, `Invoke-Plan`, `Invoke-Deploy`, `Invoke-Test`,
`Invoke-Rollback`. An adapter that does not support a task returns success and
logs `not applicable`.

## Database name resolution

All names are built in one function. Nothing else concatenates database names.

```
Resolve-DatabaseName -Env DVLP -Team <TEAM> -Slot INT      -> DVLP_<TEAM>_INT
Resolve-DatabaseName -Env DVLP -Team <TEAM> -Slot PR123    -> DVLP_<TEAM>_PR123
Resolve-DatabaseName -Env TEST -Team <TEAM> -Slot 4        -> TEST_<TEAM>_4
Resolve-DatabaseName -Env RLSE -Team <TEAM> -Slot 2        -> RLSE_<TEAM>_2
Resolve-DatabaseName -Env PROD -Team <TEAM>                -> PROD_<TEAM>
```

Validation:

- `PROD` accepts no slot.
- `TEST` and `RLSE` require an integer slot in the configured range (default 1–15).
- `DVLP` requires a suffix matching `^[A-Z0-9_]+$`.
- The pattern itself is configurable in `local-values.yml`.

The resolved name is passed to tools as a variable: dbt through environment
variables used in `profiles.yml`/`dbt_project.yml`, DCM through `--variable`,
Streamlit and App Runtime through the project definition templating, Python
apps through generated configuration.

## Snowflake CLI wrapper

`Invoke-Snow` is the only place that calls `snow`. It must:

- Check the installed CLI version equals `snowflake_cli_version` in the
  manifest and fail with a clear message if not.
- Enable any feature flag the installed version requires for DCM commands
  (check the documentation for the pinned version).
- Build the connection from environment variables supplied by CI or Octopus.
  Never read a developer's personal connection file in CI/CD.
- Capture output, return a non-zero exit code on failure, and mask secrets.
- Support `-DryRun`.

## Developer convenience tasks

These hide Git and database housekeeping from developers.

| Task | What it does |
|---|---|
| `start <ticket>` | Fetch, switch to `main`, fast-forward, create `feature/<ticket>-<slug>`, create the developer database as a clone of the integration database |
| `sync` | Bring the feature branch up to date with `main` (merge, not rebase, to keep it simple); explain conflicts in plain language and stop |
| `submit` | Run `lint` and `unit` locally, push, open the pull request with the template pre-filled |
| `status` | Show branch, pull request state, CI state, developer database name |
| `db:refresh` | Drop and re-clone the developer database from integration |
| `db:drop` | Drop the developer database |
| `finish` | After merge: delete local branch, drop the developer database |

Rules for these tasks:

- Never run a destructive Git command (`reset --hard`, `push --force`, branch
  deletion with unmerged work) without an explicit confirmation, and never in
  non-interactive mode.
- Refuse to run `start` with uncommitted changes; say what to do instead.
- Print the next step at the end of every command ("Next: run `run.ps1 submit`").

## Logging and errors

- Every line starts with a timestamp, the task and the component.
- On failure print: what was being done, the command, the exit code, and one
  sentence on the most likely cause.
- In GitHub Actions, emit grouping and error annotations; write a job summary
  (Markdown) with the result of each component.
- In Octopus, write highlights/artifacts using Octopus service messages where useful.

## Tests for the runner itself

Pester tests in the templates repository cover at least:

- Name resolution, including every rejected input.
- Manifest and task file loading, with invalid files.
- Changed-component detection for typical diffs.
- `-DryRun` produces commands and changes nothing.
- The junction switch logic of the `python-app` adapter (see `09-python-server-apps.md`).


<!-- ===== FILE: 05-ci-github-actions.md ===== -->

# 05 — CI: GitHub Actions

## Scope of CI

CI validates changes, produces the package, hands it to Octopus, and runs the
Git automation. CI connects to Snowflake only with the DVLP-limited identity
and only to pull request databases and the integration database.

## General rules for every workflow

- Reusable workflows live in the templates repository and are called with
  `uses: <org>/<templates-repo>/.github/workflows/<file>@<tag>`.
- Steps are plain `run:` steps calling `run.ps1`. List any third-party or
  marketplace action you believe is needed so it can be mirrored; do not assume
  it is available. Confirm whether `actions/checkout` is mirrored; if not, check
  out with Git commands.
- Set `shell:` explicitly for the PowerShell version in use.
- Set `permissions:` to the minimum on every workflow.
- Set `concurrency:` so a new commit cancels the previous run of the same pull
  request, and so two runs never write to the same pull request database.
- Pin the templates repository by tag. Lint the workflows themselves
  (for example with `actionlint`, if it can be made available).

## Workflow 1 — Pull request validation

Trigger: `pull_request` to `main`, `release/*`, `project/*`
(opened, synchronize, reopened).

| # | Job | Runner command | Notes |
|---|---|---|---|
| 1 | Guardrails | `run.ps1 ci:guard` | Branch name pattern, branch created from the right base, label validity, no hardcoded database names (`PROD_`, `RLSE_`, `TEST_`, `DVLP_` literals in SQL/Python), migration files are new and correctly ordered, changed-component detection |
| 2 | Lint | `run.ps1 lint` | Only changed components. SQL, PowerShell, Python, JavaScript/TypeScript |
| 3 | Unit tests | `run.ps1 unit` | pytest, Pester, project tests |
| 4 | PR database | `run.ps1 ci:db-create -Slot PR<n>` | Clone of the integration database. See `07-environments-and-databases.md` |
| 5 | Plan | `run.ps1 plan -Env DVLP -Slot PR<n>` | DCM plan output posted as a pull request comment (updated in place, not a new comment each run) |
| 6 | Deploy to PR database | `run.ps1 deploy -Env DVLP -Slot PR<n>` | Migrations, DCM, dbt (modified models and their dependants), Streamlit and Next.js build check |
| 7 | Test | `run.ps1 test -Env DVLP -Slot PR<n>` | Data tests on what was built |
| 8 | Summary | — | Job summary with a table of components and results, and the PR database name for the reviewer |

Details:

- **Changed-component detection** compares the pull request with its merge
  base. Jobs for unchanged components are skipped, but required status checks
  must still report success (use a final aggregating job as the single required check).
- **dbt on pull requests** deploys a temporary dbt project object inside the PR
  database and executes `build` restricted to `state:modified+`, using the
  integration environment's artifacts as state. Follow the Snowflake
  documentation on CI/CD and Slim CI for dbt Projects on Snowflake for the
  pinned version.
- **Server-side Python apps** are not installed anywhere in CI beyond a
  temporary `uv sync --locked` on the runner to prove the lock file resolves
  from the internal package repository and the tests pass.
- **Next.js** runs install and build to prove it compiles. It is not deployed
  from a pull request unless `deploy_preview: true` is set for the component.

## Workflow 2 — Pull request cleanup

Trigger: `pull_request` closed (merged or not).

- `run.ps1 ci:db-drop -Slot PR<n>`

Plus a nightly scheduled sweep that drops any `DVLP_<TEAM>_PR*` database whose
pull request is closed or older than a configured number of days. The sweep
must match that pattern only, so it can never drop a developer's database.

## Workflow 3 — Build and publish

Trigger: `push` to `main`, `release/*`, `project/*`; push of tag `v*`.

1. `run.ps1 lint` and `run.ps1 unit` for all components (fast gate).
2. `run.ps1 ci:version` — compute the package version from the ref and the
   release calendar (see `02-architecture.md`).
3. `run.ps1 build -All -Version <v>` — assemble the package folder and
   `build-info.json`.
4. Zip the package.
5. Push the package to the Octopus built-in feed with the Octopus CLI.
6. Create the Octopus release for that package version in the right channel
   (`dev`, `release`, `project`, `hotfix`). The channel rules in Octopus are a
   second check that the version pattern matches.
7. Write a job summary with the version, the commit and a link to the Octopus release.

Confirm with DevOps whether CI is allowed to create the Octopus release or
whether it only pushes the package and Octopus creates the release from a
package trigger. Implement the allowed one.

Build once per commit. Never rebuild a package version that already exists in
the feed; fail instead.

## Workflow 4 — Release automation

The workflows listed in `03-branching-and-releases.md`: cut release, backport,
finalize, hotfix tag, exclude, forward-port, project sync, branch hygiene.

Implementation notes:

- Use the bot identity token for pushes and tags (see the `GITHUB_TOKEN` note
  in `03-branching-and-releases.md`).
- Call the GitHub REST API with `Invoke-RestMethod` if the `gh` CLI is not on
  the runners.
- Cherry-pick with `git cherry-pick -x <sha>` so the origin is recorded.
- Every automation must be idempotent: running "cut release" twice on the same
  day must not create a second branch or fail noisily.
- Every automation has a manual `workflow_dispatch` button with a `dry_run` input.

## Workflow 5 — Template self-test (templates repository only)

Trigger: pull request to the templates repository.

- Pester tests for the runner.
- Workflow lint.
- A sample consumer repository under `scaffold/` is validated end to end in a
  DVLP database so a template change cannot silently break consumers.
- Templates are released by tag; a moving major tag (`v1`) is updated only
  after the self-test passes.

## Secrets and variables

| Name | Scope | Use |
|---|---|---|
| Snowflake DVLP service identity (key or OIDC config) | Organization or repo secret | PR databases, integration read |
| Octopus API key (package push and release create only) | Organization secret | Workflow 3 |
| Bot identity credentials | Organization secret | Workflow 4 |
| Internal package repository URL and credentials | Organization secret | `uv`, npm |

No secret for TEST, RLSE or PROD exists in GitHub.


<!-- ===== FILE: 06-cd-octopus.md ===== -->

# 06 — CD: Octopus Deploy

## Scope of CD

Octopus receives a finished package and promotes it. It does not compile,
resolve dependencies versions, choose what ships, or touch Git.

## Structure

| Octopus concept | Used for |
|---|---|
| Project | One per team repository |
| Environment | The stage: `DVLP`, `TEST`, `RLSE`, `PROD` |
| Tenant | The slot: `INT` in DVLP; `1`…`15` in TEST and RLSE. PROD is untenanted (or a single `PROD` tenant if the project must be fully tenanted) |
| Channel | Which versions may follow which path |
| Lifecycle | The promotion order per channel |
| Worker | Runs Snowflake steps (needs Snowflake CLI and network access to Snowflake) |
| Deployment target | Each application server, with a role per Python app; primary and DR are both in `PROD` |
| Runbook | Operational actions outside a release |

If tenants are not available under the company's Octopus licence or policy, use
one environment per slot (`TEST_1` … `TEST_15`, `RLSE_1` … `RLSE_15`) with the
same lifecycles. State which option you implemented.

## Channels and lifecycles

| Channel | Version rule | Lifecycle |
|---|---|---|
| `dev` | pre-release tag starts with `dev` | DVLP (tenant `INT`), automatic on release creation |
| `project` | pre-release tag is a project name | DVLP → TEST (chosen slot), manual to TEST |
| `release` | pre-release tag starts with `rc`, or no pre-release tag | RLSE (chosen slot) → PROD. `rc` versions are blocked from PROD by a second channel rule or a guard step |
| `hotfix` | patch number greater than 0, no pre-release tag | RLSE (verification) → PROD, expedited approval |

Rule that must hold: **only a version without a pre-release tag can reach
PROD, and only after the same version was successfully deployed and tested in
an RLSE slot.**

## The deployment process

Every step calls the runner from the extracted package.

| # | Step | Runs on | Command |
|---|---|---|---|
| 1 | Acquire and extract package | Worker and targets | Octopus built-in |
| 2 | Guard | Worker | `run.ps1 cd:guard` — version allowed for this environment, slot allocated to this release in `slots.yml`, target database exists |
| 3 | Plan | Worker | `run.ps1 plan -Env # -Slot #` — output saved as an artifact |
| 4 | Manual approval | — | PROD and hotfix only. The approver sees the plan from step 3 |
| 5 | Wait for window | — | PROD only: scheduled deployment time from the release calendar |
| 6 | Deploy Snowflake components | Worker | `run.ps1 deploy -Env # -Slot #` — migrations (pre), DCM, migrations (post), dbt, Streamlit, Next.js |
| 7 | Deploy Python apps | Targets by role | `run.ps1 deploy -Component <app>` — primary first, then DR |
| 8 | Post-deployment tests | Worker and targets | `run.ps1 test -Env # -Slot #` |
| 9 | Publish production state | Worker | PROD only: `run.ps1 cd:publish-state` — make the production dbt artifacts available as state for Slim CI |
| 10 | Notify | — | Result to the team channel / e-mail |

Variables per environment and tenant (Snowflake account, role, warehouse,
service identity, server paths, application configuration) are Octopus
variables. Sensitive ones are marked sensitive. The runner receives them as
environment variables.

### dbt on deployment

`snow dbt deploy` only updates the dbt project object. To leave the
environment consistent, the deploy task then executes `build` restricted to the
models modified since the state of that environment. Whether production should
materialise at deploy time or wait for the next scheduled run is an open
decision (`11-open-decisions.md`); make it a per-environment variable
`DBT_BUILD_ON_DEPLOY` defaulting to `true`.

## Failure and rollback

- A failed step stops the deployment and blocks promotion.
- Snowflake components: roll back by redeploying the previous package version
  (declarative tools converge to the previous definitions). Data migrations are
  not rolled back automatically; they are forward-fix only, so every migration
  must be reviewed for this.
- dbt project object: previous version can be restored through the dbt project
  versioning in Snowflake or by redeploying the previous package.
- Python apps: repoint `current` to the previous version folder.
- Provide a `Rollback` runbook per project that performs these in the right order.

## Runbooks

| Runbook | Purpose |
|---|---|
| Refresh integration database | Clone production into `DVLP_<TEAM>_INT_NEW`, deploy latest `main` package, test, swap. See `07-environments-and-databases.md` |
| Prepare RLSE slot | Clone production into the RLSE slot database at release cut |
| Prepare TEST slot | Clone production or integration into a TEST slot for a project |
| Rollback | As above |
| Repoint Python app | Switch `current` to a named version on chosen servers |
| DR parity check | Compare versions on primary and DR, report differences |

The clone runbooks need a production read identity with permission to clone.
That identity lives only in Octopus.

## Production and DR servers

- Both servers are deployment targets in `PROD` with the same role.
- The same release deploys to both in one deployment: primary, smoke test, then DR.
- On DR the application is installed but the scheduler does not run it.
- The deployment fails if, at the end, the two servers do not report the same version.

## Scheduling the production window

- The release calendar provides `prod_window`.
- The production deployment is created as a scheduled deployment for that time
  and still requires manual approval.
- If the calendar date changes, the scheduled deployment is cancelled and
  recreated. Provide a small script or runbook for this so nobody edits it by hand.
- Hotfix deployments ignore the window but require approval from the roles
  defined for emergencies.

## What DevOps needs to provide

List these explicitly in your first phase summary so they can be requested early:

- Octopus space/project, environments, tenants or per-slot environments.
- Workers with Snowflake CLI (pinned version), PowerShell, network route to Snowflake.
- Tentacles on every application server, including DR.
- An API key for CI limited to pushing packages and creating releases.
- Service identities in Snowflake for each stage.
- Confirmation of which GitHub Actions are mirrored internally.


<!-- ===== FILE: 07-environments-and-databases.md ===== -->

# 07 — Environments and databases

## Naming pattern

```
DVLP_<TEAM>_<SUFFIX>        SUFFIX is free-form
TEST_<TEAM>_<N>             N = 1..15
RLSE_<TEAM>_<N>             N = 1..15
PROD_<TEAM>
```

The pattern is configurable in `local-values.yml`. The stage codes above are
examples of the company convention.

Reserved DVLP suffixes, owned by the pipeline:

| Database | Purpose |
|---|---|
| `DVLP_<TEAM>_INT` | Integration: production data + everything merged to `main` |
| `DVLP_<TEAM>_INT_NEW` | Temporary, during integration refresh |
| `DVLP_<TEAM>_PR<n>` | One per open pull request |

Developer databases use any other suffix, by convention
`DVLP_<TEAM>_<USER>_<TICKET>`.

Because everything CI creates is under `DVLP_<TEAM>_`, the CI identity needs
privileges only on that prefix and can never reach TEST, RLSE or PROD.

## Three places where code is tested

| Moment | What is tested | Database | State of the database |
|---|---|---|---|
| 1. Pull request | One change, isolated | `DVLP_<TEAM>_PR<n>` | Clone of integration + the changes in the pull request |
| 2. Merge to `main` | Everything from everyone, together | `DVLP_<TEAM>_INT` | Production data (refreshed periodically) + code equal to `main` |
| 3. Release | The exact package going to production | `RLSE_<TEAM>_<N>` | Clone of production taken at release cut + release package |

A green pull request proves the change works on top of current `main`. It does
not prove it works with other open pull requests; that is what moment 2 is for.
Requiring pull requests to be up to date with `main` before merging reduces
surprises at moment 2.

## Pull request database

Default mode — **clone of integration**:

```sql
CREATE DATABASE DVLP_<TEAM>_PR<n> CLONE DVLP_<TEAM>_INT;
```

Why this is fast here: zero-copy cloning copies no data, and because the
integration database is already owned by the development role, the cloned
objects keep that owner. No ownership transfer loop is needed. (The 15-minute
clone in today's process comes from cloning *production* into development and
transferring ownership object by object.)

After cloning, the runner must:

1. Suspend anything that runs on its own in the clone: tasks, dynamic table
   refresh, pipes, alerts. Verify per object type what state a clone starts in
   for the Snowflake version in use.
2. Tag the database (comment or tag) with pull request number, commit and
   creation time, so the nightly sweep can decide what to drop.
3. Apply the pull request: pre-migrations, DCM deploy, post-migrations, dbt
   deploy and build of modified models.

Lifecycle: created when the pull request opens, updated on each commit (apply
the difference again; re-clone if the pull request touched migrations and a
re-run is not safe), dropped when the pull request closes.

Fallback mode — **empty database + defer**, to use only if measurements show
cloning integration takes more than about two minutes:

```sql
CREATE TRANSIENT DATABASE DVLP_<TEAM>_PR<n> DATA_RETENTION_TIME_IN_DAYS = 0;
```

Build only modified dbt models into it and read unmodified ones from
integration (dbt defer). Pull requests that change DCM objects or contain
migrations still use clone mode. The runner chooses the mode from the changed
files.

**Measure clone time of the integration database in the first phase** and
record it; it decides which mode is the default.

If the CI identity cannot be granted `CREATE DATABASE`, the fallback is one
fixed database `DVLP_<TEAM>_CI` with one schema set per pull request. Flag this
early because it changes name resolution.

## Developer database

`run.ps1 start <ticket>` creates `DVLP_<TEAM>_<USER>_<TICKET>` as a clone of
integration, replacing today's clone of production. `run.ps1 finish` drops it.

## Integration database refresh

Applying "production + everything on `main`" is not tracked change by change.
The cloned database carries production's state, and each tool computes the
difference itself:

| Kind of change | What computes the difference |
|---|---|
| Declarative objects (DCM) | Snowflake compares definitions with the actual database and applies only the difference |
| dbt models | `state:modified+` against the production artifacts published after the last production deployment |
| One-off scripts | The migration ledger table, which is cloned together with production |

Refresh runbook (Octopus, scheduled weekly by default, plus a manual button):

1. Clone `PROD_<TEAM>` to `DVLP_<TEAM>_INT_NEW`.
2. Transfer ownership to the development role if required. This is the slow
   step; it happens here once per refresh instead of once per developer per feature.
3. Apply masking or data reduction if required (extension point; see open decisions).
4. Deploy the latest `-dev` package (latest `main`).
5. Run the full test suite.
6. If green: `ALTER DATABASE DVLP_<TEAM>_INT_NEW SWAP WITH DVLP_<TEAM>_INT`,
   then drop the old one. If red: keep the current integration database and
   notify the team.

The swap matters because pull request builds read integration all the time; it
must never be half-built.

Each refresh is also a rehearsal of the next production deployment: production
plus everything on `main`. A change that cannot be applied on top of production
is found days before the release window.

The RLSE slot at release cut follows the same steps with the `-rc` package and
without the swap.

## Migrations (one-off scripts)

Anything imperative that must run exactly once per database: backfills, data
corrections, renames that declarative tools cannot express.

```
migrations/
├── pre/                     # run before declarative deploy
│   └── 2026.12.14.01__rename_legacy_column.sql
└── post/                    # run after declarative deploy
    └── 2026.12.14.02__backfill_new_measure.sql
```

Ledger table in every database, created by the runner if missing:

```
<DB>.<OPS_SCHEMA>.MIGRATION_HISTORY
  SCRIPT_NAME      string   (unique)
  CHECKSUM         string
  PHASE            string   (pre | post)
  PACKAGE_VERSION  string
  APPLIED_AT       timestamp
  APPLIED_BY       string
  DURATION_MS      number
  STATUS           string
```

Rules:

- Scripts are applied in name order, only if not present in the ledger.
- A script already in the ledger whose checksum changed fails the deployment.
  Applied scripts are immutable; corrections are new scripts.
- CI rejects a pull request that edits or deletes an existing migration, or
  adds one that sorts before the latest one on `main`.
- Each script runs in a transaction where the statements allow it and records
  status either way.
- Scripts receive the database name as a variable; no literal database names.
- Because the ledger is cloned with the database, a clone of production "knows"
  exactly what production has received.

## Slot allocation

`slots.yml` in the team repository (or central, if several teams share slots):

```yaml
TEST:
  1: { owner: project-alpha, since: 2026-11-02 }
  2: { owner: free }
RLSE:
  1: { owner: bau, release: "26.23" }
  2: { owner: project-alpha }
```

- The Octopus guard step fails if a deployment targets a slot allocated to
  someone else.
- Changing an allocation is a pull request, so it is reviewed and recorded.

## Rules that make all this work

- Nobody changes objects by hand in integration, RLSE or PROD. Manual changes
  are exactly what the declarative deploy will try to undo next time.
- No literal database names in SQL, Python or configuration. CI enforces it.
- Production clones (integration, RLSE) contain production data: access is
  governed like production read access unless masking is applied.


<!-- ===== FILE: 08-testing.md ===== -->

# 08 — Testing

## Layers

| Layer | When | Where | Blocks |
|---|---|---|---|
| Static | Every pull request | Runner only, no Snowflake | Merge |
| Unit | Every pull request | Runner only | Merge |
| Change validation | Every pull request | `DVLP_<TEAM>_PR<n>` | Merge |
| Integration | Every merge to `main`; every integration refresh | `DVLP_<TEAM>_INT` | Release cut (a red `main` cannot be cut) |
| Release candidate | Every `-rc` and final package | `RLSE_<TEAM>_<N>` | Production |
| Post-deployment | Every deployment, every environment | The target | Promotion; triggers rollback decision in PROD |

## Static checks

| Target | Checks |
|---|---|
| SQL | Linter with the Snowflake dialect (confirm which linter is available internally); no literal database names; no `USE DATABASE` |
| dbt | Project parses; every model has a description and at least a primary-key test (configurable threshold) |
| DCM | Definitions parse; naming convention |
| Migrations | File name pattern, ordering, immutability of existing files |
| PowerShell | PSScriptAnalyzer |
| Python | Linter/formatter available internally; `uv lock --check` |
| Next.js | ESLint, type check |
| Workflows | Workflow linter |
| Secrets | Secret scanning if GitHub Advanced Security is licensed; otherwise a simple pattern check |

## Unit tests

- Python and Streamlit: pytest. Streamlit apps can be tested with Streamlit's
  app testing framework without a browser.
- dbt: dbt unit tests where defined.
- Next.js: the project's test script.
- Runner: Pester.

## Change validation (pull request database)

- DCM plan is produced and posted to the pull request. The reviewer reads the
  plan; a plan containing a `DROP` or a destructive `ALTER` adds a
  `destructive-change` label and requires an extra approval.
- Migrations apply cleanly on the clone.
- dbt builds modified models and their dependants, and runs their tests.
- Optional data diff: row counts and key aggregates of modified models compared
  between the PR database and integration, posted as a table in the pull
  request. Make this opt-in per model through dbt metadata.

## Integration

After each merge, Octopus deploys the `-dev` package to integration and runs:

- All dbt tests.
- DCM plan shows no drift after deployment.
- Smoke tests of every app.

If it fails: notify the team channel, mark `main` red (a commit status), and
block the "cut release" workflow until green. Fixing `main` takes priority over
new work.

## Release candidate

- Automated: the full suite again on the RLSE slot, against a fresh production
  clone.
- Manual: QA executes their test plan. Sign-off is recorded by the "Finalize
  release" button in GitHub (who, when).
- The final package (no pre-release tag) is deployed to the same RLSE slot and
  the automated suite runs once more before production becomes available.

## Post-deployment tests per component

| Component | Test |
|---|---|
| `dcm` | Plan against the target returns no changes |
| `migrations` | Ledger contains every script in the package with status success |
| `dbt` | `snow dbt execute … test` (in PROD, a fast subset tagged `smoke` if the full suite is too slow for the window) |
| `streamlit` | App object exists, points to the deployed version, can be described without error |
| `nextjs` | App service reports running/ready through the Snowflake CLI; version matches |
| `python-app` | `current` points to the expected version; `python -m <app> --self-check` exits 0 (each app must provide a self-check that imports its modules and verifies configuration and connectivity without doing work); primary and DR report the same version |

## Test data

- Pull request and integration databases are clones of production data, so
  tests run against realistic volumes.
- Tests must not depend on a specific business date; use relative dates or the
  latest available partition.
- If masking is introduced on integration, tests must not assert on masked columns.

## Reporting

- Each test run writes a machine-readable result (JUnit XML where the tool
  supports it) and a Markdown summary.
- GitHub: summary in the job summary and, for plans and data diffs, a single
  updated pull request comment.
- Octopus: summary as an artifact and a highlight message.


<!-- ===== FILE: 09-python-server-apps.md ===== -->

# 09 — Python applications on servers

## Change from today

| Today | New | Benefit |
|---|---|---|
| Code copied by hand to a network share, one folder per environment | Octopus Tentacle on each server receives the package | Same tested package everywhere |
| One folder, overwritten | One folder per version plus a `current` link | Rollback is repointing a link |
| Configuration inside the code or folder | Octopus variables per environment | One code base, no environment `if`s |
| Libraries installed by hand, shared environment | `.venv` created at deploy from `uv.lock` | Reproducible servers; rollback includes libraries |
| `requirements.txt` pinned by hand | `pyproject.toml` + `uv.lock` | Indirect dependencies also locked, with hashes |

Each environment slot has its own server. Production has two: primary and DR.

## Folder layout on every server

The path is identical on every server, including DR.

```
D:\apps\<app>\
├── releases\
│   ├── 26.22.0\          previous version
│   │   ├── .venv\
│   │   ├── src\
│   │   └── config\
│   └── 26.23.0\          new version
│       ├── .venv\
│       ├── src\
│       └── config\
├── current  ->  releases\26.23.0      (directory junction)
└── logs\                               (outside releases; survives deployments)
```

`current` is a Windows directory junction, not a copy. Opening
`current\src\job.py` opens `releases\26.23.0\src\job.py`.

Analogy for readers who know Snowflake: versioned tables with a view on top.
The scheduler queries the view (`current`); a deployment repoints the view.

The scheduler always calls:

```
D:\apps\<app>\current\.venv\Scripts\python.exe D:\apps\<app>\current\src\<entry>.py
```

No virtual environment activation is needed. The path never changes between releases.

## Dependency management with uv

| Where | Command | Guarantees |
|---|---|---|
| Developer | `uv lock` | Versions resolved against the internal package repository and written to `uv.lock` |
| CI (pull request) | `uv lock --check`, `uv sync --locked`, tests | Lock is current; every package exists internally |
| CD (server) | `uv sync --frozen --no-dev` | Installs exactly the lock; resolves nothing new |

Configuration required:

- The internal package repository is the default and only index (environment
  variable or `[[tool.uv.index]]` with `default = true`). uv must never contact
  the public index.
- `UV_PYTHON_DOWNLOADS=never` on servers and runners. uv must use the Python
  already installed; the version is pinned in the project (`requires-python`
  / `.python-version`). A missing interpreter is a deployment failure with a
  clear message, not an automatic download.
- uv itself is installed on servers and runners from the internal repository,
  at a pinned version.
- `uv.lock` records the index URL. That is fine inside the company; it must
  not be copied to any public repository.
- If the uv cache and the application folder are on different drives, set the
  link mode to copy to avoid hard-link warnings.

All servers can reach the internal package repository, so installation is
online. No wheels are shipped inside the package.

## Deployment steps (runner, `python-app` adapter, executed by the Tentacle)

1. Create `releases\<version>` and copy the component from the package.
   If the folder already exists with a completed marker file, skip to step 5
   (idempotent).
2. Generate `config\` from Octopus variables.
3. Run `uv sync --frozen --no-dev` in the version folder, creating its `.venv`.
4. Run the self-check using the new folder's interpreter. `current` still
   points to the old version; nothing in use has changed yet.
5. Switch `current` to the new version.
6. Verify: read the junction target and fail if it is not the expected version.
7. Write a marker file `.deployed` in the version folder and clean up old
   versions, keeping the last 3 and **never** deleting the version `current`
   points to or the one immediately before it.

### Switching the junction safely

```powershell
$app     = 'D:\apps\<app>'
$link    = Join-Path $app 'current'
$target  = Join-Path $app "releases\$Version"

if (Test-Path -LiteralPath $link) {
    $item = Get-Item -LiteralPath $link -Force
    if (-not ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw "'$link' exists and is not a junction. Refusing to touch it."
    }
    # Removes the link only. Never use Remove-Item -Recurse on a junction:
    # on older PowerShell versions it can delete the target's contents.
    [IO.Directory]::Delete($link)
}
New-Item -ItemType Junction -Path $link -Target $target | Out-Null
```

Notes:

- A junction does not need administrator rights, only write access to the
  application folder. Confirm the Tentacle service account has it.
- Remove-then-create is not atomic; there is a gap of milliseconds. Deployments
  happen in a window when jobs are not starting. If that cannot be guaranteed,
  add a retry on the scheduler side or a short scheduler hold around the switch.
- A job that started before the switch keeps running on the old version; its
  folder is untouched. That is why cleanup never removes the previous version.
- First deployment on a new server: `current` does not exist, so the step only
  creates it. The same script serves new servers and DR.

## Rollback

Same switch, pointing to the previous version folder. It is exposed as an
Octopus runbook; nobody logs on to the server.

## Production and DR

- Deploy to primary, self-check, then DR, in the same deployment.
- DR has the code installed; the scheduler does not run it there.
- The deployment's final test compares the `current` target on both servers and
  fails on any difference. DR must never be one version behind.

## One-time change in the scheduler (out of scope, but must be planned)

The Control-M job definitions currently point to the share path. They must be
changed once to the stable server path (`…\current\…`). After that, releases
never touch the job definitions again.

- The job JSON is identical across environments except for the host/agent.
- Cut over one stage at a time: DVLP, TEST, RLSE, then PROD and DR together.
- Leave the share intact until production has completed one full cycle on the
  new path, as the way back.
- In the cut-over release, the Octopus deployment to the server must complete
  **before** the new job definitions go live; otherwise jobs point to an empty
  folder. Because the scheduler definitions are in another repository, put this
  ordering on the release checklist explicitly.

## What each Python application must provide

- `pyproject.toml` with `requires-python` and dependencies; `uv.lock` committed.
- A `--self-check` entry point (see `08-testing.md`).
- Configuration read from `config\` or environment variables; no environment
  names or paths in code.
- Logs written under `D:\apps\<app>\logs`, not inside the release folder.


<!-- ===== FILE: 10-developer-guide.md ===== -->

# 10 — Developer guide to generate

Generate these documents in the templates repository under `docs/`. The
audience has little Git experience. Write short sentences, show the exact
command, and say what to do when something goes wrong. No Git theory.

## Document 1 — One-page cheat sheet

The daily loop, four commands:

| I want to… | Command |
|---|---|
| Start a change | `run.ps1 start <ticket>` |
| Get the latest `main` into my branch | `run.ps1 sync` |
| Send my change for review | `run.ps1 submit` |
| Clean up after it was merged | `run.ps1 finish` |

And the label table:

| My change is… | Label |
|---|---|
| A normal change for the next release | none |
| A fix for a bug QA found in the current release | `backport` |
| An urgent production fix | `hotfix` |

Rules box:

- Always start from `run.ps1 start`. Never create a branch by hand.
- Never work on a `release/…` branch.
- One ticket, one branch, one pull request.
- If two people work on the same ticket, they share the branch.

## Document 2 — "What happens after I submit"

A short walkthrough with screenshots or annotated output of:

1. The checks that run on the pull request and what each one means.
2. Where to find the DCM plan and how to read it.
3. The pull request database name and how to look at your data there.
4. What "branch is out of date" means and that `run.ps1 sync` fixes it.
5. What happens after merge: integration deployment, and how to see if it passed.

## Document 3 — "Something went wrong"

One entry per situation, each with: what you see, what it means, what to do.

- A check failed on my pull request.
- `run.ps1 sync` reports a conflict.
- My pull request says the branch was not created from `main`.
- I committed to the wrong branch.
- I need to change something after the release was cut.
- The backport pull request says "needs manual resolution".
- Integration turned red after my merge.
- I edited a migration that was already merged.
- My developer database is out of date.

## Document 4 — Old way vs. new way

A side-by-side table to help people who know the current process.

| Old way | New way | Why it is better |
|---|---|---|
| Wait for someone to open the release branch | Start from `main` at any time | No waiting, no dependency on a person |
| Branch from the release branch | `run.ps1 start` | Always the right starting point |
| Clone production for each feature (about 15 minutes) | Clone of integration, created by `start` | Seconds to a couple of minutes |
| Merge into the release branch | Pull request to `main` | One destination for everything |
| Someone merges the release back to `main` | Not needed | Fixes can no longer be lost |
| Copy Python files to the share | Automatic deployment to the server | No manual copy, instant rollback |
| Fix in QA goes into the release branch | Pull request to `main` + `backport` label | The fix is in `main` and in the release |

## Document 5 — Release manager guide

- How to change a release date (edit one line in the calendar).
- The buttons: Cut release now, Finalize release, Exclude from release.
- How to read the release tracking issue (what is included).
- How to approve production in Octopus and what the plan artifact shows.
- How to run the rollback runbook.
- The emergency (hotfix) path end to end, with expected timings.

## Document 6 — Adopting the template (for a new team)

1. Copy the scaffold into the repository.
2. Fill in `pipeline.yml` (team name, components).
3. Ask DevOps for the items in the checklist (Octopus project, identities, runners).
4. Create the integration database with the refresh runbook.
5. Open a first trivial pull request to see the whole flow work.

## Document 7 — Architecture overview

A short version of `02-architecture.md` and `03-branching-and-releases.md`
with one diagram of the branch flow and one diagram of CI → package → CD.
Use Mermaid so it renders in GitHub.


<!-- ===== FILE: 11-open-decisions.md ===== -->

# 11 — Open decisions

These points were not confirmed when this pack was written. Each has a default.
Implement the default, mark it in code with a `DECISION:` comment, and list it
in the phase summary so the owner can confirm or change it.

| # | Decision | Default assumed | Impact if different |
|---|---|---|---|
| 1 | After `snow dbt deploy`, build modified models at deploy time, or wait for the next scheduled run? | Build modified models at deploy (`DBT_BUILD_ON_DEPLOY=true`), configurable per environment | Production window duration; post-deployment tests may need to run after the scheduled job instead |
| 2 | Is there a hyphen in the DVLP database suffix? | No hyphen; names match `^[A-Z0-9_]+$` | With a hyphen every reference must be a quoted identifier; name resolution and all templating must quote |
| 3 | How often is the integration database refreshed from production? | Weekly schedule plus a manual button | More frequent refresh costs a longer ownership-transfer step each time |
| 4 | Must production data be masked in the integration and pull request databases? | No masking, with an extension point in the refresh runbook | Tests cannot assert on masked columns; access rules change |
| 5 | Is a share read by more than one server per environment today? | One server per slot | Each extra server becomes another Octopus target with the same role in that slot |
| 6 | How does the existing runner parse its task file? | Keep the current approach; fall back to JSON if it needs an unapproved module | File extension and examples change to `.json` |
| 7 | Are Octopus tenants available? | Yes: environment = stage, tenant = slot | Otherwise one environment per slot |
| 8 | Who creates the Octopus release? | CI, with a limited API key | Otherwise CI only pushes the package and an Octopus trigger creates the release |
| 9 | GitHub Enterprise Server version and features | Rulesets and merge queue available | Otherwise classic branch protection and "require up to date" only |
| 10 | Bot identity type | GitHub App | Otherwise a machine user with a fine-scoped token |
| 11 | PowerShell version on runners and servers | Write for Windows PowerShell 5.1 compatibility | If PowerShell 7 is guaranteed, simpler code is possible |
| 12 | Can the CI identity create databases under the DVLP prefix? | Yes | Otherwise one fixed CI database with schemas per pull request |
| 13 | Which SQL and Python linters are available internally? | To be discovered | Lint task wraps whatever is approved |
| 14 | Final package: rebuild from the tagged commit, or promote the last `-rc`? | Rebuild from the tagged commit and re-verify in RLSE before PROD | If rebuild is not acceptable, promote the last `-rc` and record the tag afterwards |
| 15 | Authentication of service identities to Snowflake | Key-pair | OIDC/workload identity federation if supported end to end |
| 16 | Is the release calendar central or per team? | Central, in the templates repository | Per-team override flag |
| 17 | Preview deployments of Next.js apps from pull requests | Off | Needs an app naming rule per pull request and cleanup |

## Questions to answer by measuring, in phase 0

- Time to clone the integration database (decides the default PR database mode).
- Time of DCM plan and deploy on the real project (large projects can take
  many minutes; this affects pull request feedback time and the production window).
- Time of the ownership-transfer step in the refresh runbook.


<!-- ===== FILE: 12-acceptance-criteria.md ===== -->

# 12 — Delivery phases and acceptance criteria

Work in this order. Stop after each phase, summarise what was built, list the
`DECISION:` defaults used, list what you need from DevOps, and wait for review.

## Phase 0 — Discover and confirm

- [ ] Read the existing runner; report how it works and what will be kept.
- [ ] Record versions: PowerShell, Git, Snowflake CLI, uv, Node.js, Octopus
      server and CLI, GitHub Enterprise Server.
- [ ] Run `--help` for every Snowflake CLI command group used (`dcm`, `dbt`,
      `streamlit`, `app`, `sql`) and save the output as reference.
- [ ] Take the measurements listed in `11-open-decisions.md`.
- [ ] Produce the list of requests for DevOps.
- [ ] Produce a filled `local-values.yml` (kept out of any public location).

Done when: a short written report exists and the open decisions table has been
reviewed by the owner.

## Phase 1 — Runner and manifest

- [ ] `run.ps1` loads the manifest and task file and lists tasks.
- [ ] Name resolution implemented with all validations.
- [ ] Snowflake CLI wrapper with version check, dry-run and masked logging.
- [ ] Adapters for `dcm`, `dbt`, `migrations` with `lint`, `plan`, `deploy`, `test`.
- [ ] Developer tasks `start`, `sync`, `submit`, `status`, `finish`, `db:*`.
- [ ] Pester tests pass.

Done when: a developer can run `start`, change a model, `deploy` and `test`
against their own DVLP database using only runner commands.

## Phase 2 — Pull request CI

- [ ] Reusable workflow for pull request validation and cleanup.
- [ ] Guardrails job, including hardcoded-name and migration checks.
- [ ] PR database created as a clone, changes applied, tests run.
- [ ] DCM plan posted as a single updated comment.
- [ ] One aggregating required check.
- [ ] Nightly sweep of orphan PR databases.

Done when: a pull request with a dbt change and a DCM change gets a green
check in an acceptable time, the reviewer can open the PR database, and the
database disappears when the pull request closes.

## Phase 3 — Build, package, hand-over to Octopus

- [ ] Version computed from ref and calendar.
- [ ] Package built with `build-info.json` and the runner inside.
- [ ] Package pushed to the Octopus feed; duplicate versions rejected.
- [ ] Octopus release created in the correct channel.

Done when: every merge to `main` yields exactly one `-dev` package visible in
Octopus with the right version.

## Phase 4 — Octopus deployment and integration database

- [ ] Environments, tenants/slots, channels and lifecycles configured.
- [ ] Deployment process with guard, plan, deploy, test, notify.
- [ ] Integration refresh runbook with swap.
- [ ] Automatic deployment of `-dev` packages to integration.
- [ ] `main` status turns red when integration tests fail.

Done when: a merged change is live in the integration database without human
action and a failing change is reported within minutes.

## Phase 5 — Release automation

- [ ] Release calendar and the cut-release workflow.
- [ ] Backport and hotfix by label, with the conflict path.
- [ ] Finalize release (tag, notes), exclude from release, forward-port.
- [ ] Protection rules on `main`, `release/*` and `v*` tags.
- [ ] RLSE slot preparation runbook; production scheduled deployment with approval.

Done when: a full dry-run release is executed end to end — cut, one backport,
finalize, deployment to RLSE and to a production stand-in — with no manual Git
command by anyone.

## Phase 6 — Apps and server-side Python

- [ ] Adapters for `streamlit`, `nextjs`, `python-app`.
- [ ] Server layout, uv install, junction switch, verification, cleanup.
- [ ] Rollback and repoint runbooks.
- [ ] Primary/DR parity check.

Done when: a Python application is deployed to two servers, rolled back and
rolled forward using only Octopus, and the scheduler path never changes.

## Phase 7 — Documentation and adoption

- [ ] The documents in `10-developer-guide.md`.
- [ ] Scaffold for a new team repository.
- [ ] Template self-test workflow.
- [ ] A second team (or a sample repository) adopts the template using only the documentation.

Done when: someone outside the original team sets up a repository from the
scaffold and gets a green pull request without help.

## Cross-cutting criteria (checked in every phase)

- No company-specific value is hardcoded; everything comes from `local-values.yml`,
  Octopus variables or GitHub variables.
- No secret appears in logs.
- Every automation is idempotent and has a dry-run.
- Every failure message says what happened and what to do next.
- No step requires a developer to type a raw Git command.
- CI has no credential for TEST, RLSE or PROD.


<!-- ===== FILE: 13-glossary.md ===== -->

# 13 — Glossary

| Term | Meaning in this pack |
|---|---|
| Adapter | The runner script that implements the task contract for one component type |
| App Runtime | Snowflake App Runtime: hosts Node.js (Next.js) apps inside Snowflake, deployed with `snow app` |
| Backport | Copying a fix that was merged to `main` onto an existing release branch (done by the bot through cherry-pick) |
| BAU | Business as usual: small routine changes, as opposed to project work |
| Bot | The GitHub App or machine identity that performs branch, tag and pull request automation |
| CD | Continuous delivery: here, everything Octopus does |
| Channel | Octopus concept: a rule saying which package versions may follow which lifecycle |
| Cherry-pick | Applying one specific commit onto another branch |
| CI | Continuous integration: here, everything GitHub Actions does |
| Component | One deployable unit declared in `pipeline.yml` (a dbt project, a DCM project, an app…) |
| `current` | The directory junction on a server that points to the version in use |
| DCM | Snowflake Database Change Management Projects: declarative definitions with plan and deploy |
| dbt Projects on Snowflake | dbt deployed as an object inside Snowflake and executed there through Snowflake CLI or SQL |
| Defer | dbt feature: read unmodified upstream models from another environment instead of building them |
| DR | Disaster recovery; here, the second production server |
| Final package | A package whose version has no pre-release tag, built from a `v*` tag |
| Forward-port | Copying a change made directly on a release branch back to `main` |
| Freeze | The day the release branch is cut; later changes need a `backport` label |
| Hotfix | An urgent production fix delivered as a patch version outside the normal window |
| Integration database (INT) | `DVLP_<TEAM>_INT`: production data plus everything merged to `main` |
| Junction | A Windows directory link; behaves like a folder that redirects to another folder |
| Ledger | The `MIGRATION_HISTORY` table recording which one-off scripts ran in a database |
| Lifecycle | Octopus concept: the order of environments a release moves through |
| Manifest | `pipeline.yml`: the list of components in a repository |
| Migration | A one-off, imperative script that must run exactly once per database |
| Package | The single versioned zip produced by CI and deployed by Octopus |
| PR database | `DVLP_<TEAM>_PR<n>`: temporary database for validating one pull request |
| `-rc` | Release candidate: a package built from a release branch before the final tag |
| Release branch | `release/<YY.NN>`: created by the bot at freeze, receives only bot pull requests |
| Runbook | An Octopus operational procedure outside a deployment (refresh, rollback…) |
| Runner | The PowerShell task runner, `run.ps1`: the only interface to the tools |
| Slim CI | Building and testing only what changed, using a previous state for comparison |
| Slot | One of the parallel TEST or RLSE environments (1–15), each with its own database and server |
| Squash merge | Merging a pull request as a single commit |
| `state:modified+` | dbt selector: models that changed compared with a reference state, plus everything downstream |
| Tenant | Octopus concept used here to represent a slot |
| Tentacle | The Octopus agent installed on a server |
| Worker | An Octopus machine that runs steps not tied to an application server (here, Snowflake steps) |
| Zero-copy clone | Snowflake feature: a copy of a database that shares storage with the original until data changes |


<!-- ===== FILE: local-values.example.yml ===== -->

```yaml
# Copy to local-values.yml and fill in INSIDE the company network.
# Never commit the filled file to a public repository.

company:
  github_org: "<GITHUB_ORG>"
  github_server_url: "<https://github.internal.example>"
  templates_repo: "<TEMPLATES_REPO_NAME>"

team:
  name: "<TEAM>"                 # used in database names
  repo: "<TEAM_REPO_NAME>"

naming:
  stages: [DVLP, TEST, RLSE, PROD]
  pattern_dvlp: "DVLP_{TEAM}_{SUFFIX}"
  pattern_slot: "{STAGE}_{TEAM}_{N}"
  pattern_prod: "PROD_{TEAM}"
  slot_range: [1, 15]
  ops_schema: "<OPS_SCHEMA>"     # holds MIGRATION_HISTORY

snowflake:
  account: "<ACCOUNT_IDENTIFIER>"
  cli_version: "<PINNED_VERSION>"
  ci_role: "<DVLP_CI_ROLE>"
  ci_warehouse: "<CI_WAREHOUSE>"
  dev_owner_role: "<DVLP_OWNER_ROLE>"

packages:
  python_index_url: "<INTERNAL_PYPI_URL>"
  npm_registry_url: "<INTERNAL_NPM_URL>"

octopus:
  server_url: "<OCTOPUS_URL>"
  space: "<SPACE>"
  project: "<PROJECT>"
  use_tenants: true

servers:
  app_root: 'D:\apps'
  keep_versions: 3

release:
  numbering: "YY.NN"
  cadence_days: 14

notifications:
  channel: "<TEAM_CHANNEL_OR_MAILBOX>"
```
