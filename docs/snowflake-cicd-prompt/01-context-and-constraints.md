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
