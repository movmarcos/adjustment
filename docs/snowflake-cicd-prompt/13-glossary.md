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
