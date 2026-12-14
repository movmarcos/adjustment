# 10 — Developer guide to generate

Generate these documents in the templates repository under `docs/`. The
audience has little Git experience. Write short sentences, show the exact
command, and say what to do when something goes wrong. No Git theory.

## Document 1 — One-page cheat sheet

The daily loop, four commands:

| I want to… | Command |
|---|---|
| Start a change | `run.ps1 start <ticket>` |
| Get the latest `main` into my branch | `run.ps1 sync` |
| Send my change for review | `run.ps1 submit` |
| Clean up after it was merged | `run.ps1 finish` |

And the label table:

| My change is… | Label |
|---|---|
| A normal change for the next release | none |
| A fix for a bug QA found in the current release | `backport` |
| An urgent production fix | `hotfix` |

Rules box:

- Always start from `run.ps1 start`. Never create a branch by hand.
- Never work on a `release/…` branch.
- One ticket, one branch, one pull request.
- If two people work on the same ticket, they share the branch.

## Document 2 — "What happens after I submit"

A short walkthrough with screenshots or annotated output of:

1. The checks that run on the pull request and what each one means.
2. Where to find the DCM plan and how to read it.
3. The pull request database name and how to look at your data there.
4. What "branch is out of date" means and that `run.ps1 sync` fixes it.
5. What happens after merge: integration deployment, and how to see if it passed.

## Document 3 — "Something went wrong"

One entry per situation, each with: what you see, what it means, what to do.

- A check failed on my pull request.
- `run.ps1 sync` reports a conflict.
- My pull request says the branch was not created from `main`.
- I committed to the wrong branch.
- I need to change something after the release was cut.
- The backport pull request says "needs manual resolution".
- Integration turned red after my merge.
- I edited a migration that was already merged.
- My developer database is out of date.

## Document 4 — Old way vs. new way

A side-by-side table to help people who know the current process.

| Old way | New way | Why it is better |
|---|---|---|
| Wait for someone to open the release branch | Start from `main` at any time | No waiting, no dependency on a person |
| Branch from the release branch | `run.ps1 start` | Always the right starting point |
| Clone production for each feature (about 15 minutes) | Clone of integration, created by `start` | Seconds to a couple of minutes |
| Merge into the release branch | Pull request to `main` | One destination for everything |
| Someone merges the release back to `main` | Not needed | Fixes can no longer be lost |
| Copy Python files to the share | Automatic deployment to the server | No manual copy, instant rollback |
| Fix in QA goes into the release branch | Pull request to `main` + `backport` label | The fix is in `main` and in the release |

## Document 5 — Release manager guide

- How to change a release date (edit one line in the calendar).
- The buttons: Cut release now, Finalize release, Exclude from release.
- How to read the release tracking issue (what is included).
- How to approve production in Octopus and what the plan artifact shows.
- How to run the rollback runbook.
- The emergency (hotfix) path end to end, with expected timings.

## Document 6 — Adopting the template (for a new team)

1. Copy the scaffold into the repository.
2. Fill in `pipeline.yml` (team name, components).
3. Ask DevOps for the items in the checklist (Octopus project, identities, runners).
4. Create the integration database with the refresh runbook.
5. Open a first trivial pull request to see the whole flow work.

## Document 7 — Architecture overview

A short version of `02-architecture.md` and `03-branching-and-releases.md`
with one diagram of the branch flow and one diagram of CI → package → CD.
Use Mermaid so it renders in GitHub.
