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
