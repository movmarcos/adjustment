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
