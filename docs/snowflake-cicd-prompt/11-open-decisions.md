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
