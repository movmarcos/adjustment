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
