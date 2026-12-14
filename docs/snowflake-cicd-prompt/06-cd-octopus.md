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
