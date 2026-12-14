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
