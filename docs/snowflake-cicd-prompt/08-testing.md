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
