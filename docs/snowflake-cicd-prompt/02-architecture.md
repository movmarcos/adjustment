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
