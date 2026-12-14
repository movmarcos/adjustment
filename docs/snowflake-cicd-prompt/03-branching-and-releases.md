# 03 — Branching and releases

## One rule for people

> **Everyone opens pull requests to `main`. Always.**
> A label on the pull request decides where else the change goes. A bot does the Git work.

Nobody creates a feature branch from a release branch. Nobody merges a release
branch back. Nobody creates a tag by hand.

## Branches

| Branch | Created by | Lifetime | Who can push |
|---|---|---|---|
| `main` | — | permanent | Nobody directly; pull requests only |
| `feature/<ticket>-<slug>` | Developer, via `run.ps1 start` | Days | The developer |
| `release/<YY.NN>` | Bot, on freeze day | Until two releases later | Bot only (via pull requests it opens) |
| `backport/<pr>-to-<YY.NN>` | Bot | Hours | Bot |
| `project/<name>` (optional) | Change lead | Weeks | Project developers, via pull requests |

## The normal flow

```
main  ──●──●──●──────●──────────●──────▶
         \  \  \      \          (fix merged to main first)
          feature PRs  \                \ bot cherry-pick
                        release/26.23 ──●──────●──▶ tag v26.23.0 ──▶ PROD
                        (bot, freeze day)       rc builds to RLSE
```

1. A developer runs `run.ps1 start <ticket>`. The runner updates `main` and
   creates `feature/<ticket>-<slug>` from it.
2. The developer commits and runs `run.ps1 submit`, which pushes and opens a
   pull request to `main`.
3. CI validates the pull request (see `05-ci-github-actions.md`).
4. After approval the pull request is **squash-merged**. One pull request
   becomes exactly one commit on `main`.
5. Every merge to `main` produces a `-dev` package that Octopus deploys to the
   integration database and tests.
6. On freeze day a scheduled workflow reads the release calendar and creates
   `release/<YY.NN>` from `main`. Builds from it are `-rc` packages deployed to
   an RLSE slot for QA.
7. After QA sign-off the release manager triggers **Finalize release**. The bot
   tags `v<YY.NN>.0` on the release branch head. CI builds the final package
   from that commit.
8. Octopus deploys the final package to RLSE once more (automatic verification)
   and then to PROD in the scheduled window, after manual approval.

### Why squash merge is mandatory

Automated cherry-picks only work reliably when one change is one commit.
Configure the repository to allow squash merge only. Disable merge commits and
rebase merges on `main`.

## Labels

| Situation | What the person does | What the bot does |
|---|---|---|
| Normal change | Pull request to `main` | Nothing extra; it ships in the next release |
| Bug found in QA | Pull request to `main` + label `backport` | After merge, cherry-picks the commit to the release branch that is in QA and opens a pull request there |
| Production emergency | Pull request to `main` + label `hotfix` | After merge, cherry-picks to the release branch that is live in production, opens a pull request; after it merges, tags the next patch version |
| Change must be left out of a release | Asks the change lead | Change lead triggers **Exclude from release**: the bot opens a revert pull request on the release branch only. `main` keeps the change. |

The bot finds "the release in QA" and "the release in production" from the
`status` field in the release calendar; nobody types a branch name.

### When the cherry-pick conflicts

The bot must not resolve conflicts. It:

1. Opens a draft pull request (or an issue if the branch cannot be pushed)
   titled `Backport of #<n> needs manual resolution`.
2. Assigns the change lead and comments on the original pull request.
3. Marks the release as blocked in the workflow summary.

### Exception path: fix cannot go to `main` first

Rarely, the code in `main` has moved so far that the production fix is a
different change. Only maintainers may then open a pull request directly
against the release branch. When it merges, the bot opens a **forward-port**
pull request to `main` so the fix is never lost. This path must be documented
as an exception, not offered to developers as an option.

## The release calendar

`release-calendar.yml` lives in the central templates repository so that all
repositories share numbering and dates.

```yaml
releases:
  - version: "26.22"
    freeze: 2026-12-03
    prod_window: "2026-12-05T18:00"
    status: live            # planned | frozen | live | retired
  - version: "26.23"
    freeze: 2026-12-17
    prod_window: "2026-12-19T18:00"
    status: frozen
  - version: "26.24"
    freeze: 2026-12-31
    prod_window: "2027-01-02T18:00"
    status: planned
```

- Changing a date is a one-line pull request to this file.
- The bot updates `status` itself (frozen at cut, live after production,
  retired when the next one goes live).
- A team may override dates in its own repository only if the central file
  allows it (`allow_team_override: true`).

## Automation workflows (all run by the bot identity)

| Workflow | Trigger | Action |
|---|---|---|
| Cut release | Schedule (daily check against the calendar) and manual button | Create `release/<YY.NN>` from `main`, set status `frozen`, open a tracking issue with the list of included pull requests |
| Backport | Pull request merged with label `backport` or `hotfix` | Cherry-pick (`-x`) to the target release branch, open pull request |
| Finalize release | Manual button (release manager) | Verify the release branch is green, tag `v<YY.NN>.0`, generate release notes from merged pull requests |
| Hotfix tag | Backport pull request with origin label `hotfix` merged | Tag next patch `v<YY.NN>.<P+1>` |
| Exclude from release | Manual button with a pull request number | Open revert pull request on the release branch |
| Forward-port | Pull request merged directly into `release/*` | Open pull request to `main` |
| Project sync | Weekly schedule, per `project/*` branch | Open pull request `main` → `project/<name>` |
| Branch hygiene | Pull request opened | Fail if the branch was not created from `main`, or if the name does not match the pattern |

### Important GitHub behaviour

Pushes and tags created with the default `GITHUB_TOKEN` do **not** trigger
other workflows. The bot must use a GitHub App installation token or a machine
user token for any push or tag that should start a build. Decide this with
DevOps before writing the workflows.

## Protection rules

Use repository rulesets if the GitHub Enterprise Server version supports them;
otherwise classic branch protection.

- `main`: pull request required, all required checks green, code owner review,
  branch must be up to date with `main` before merge, no force push, no delete.
  Enable a merge queue if available.
- `release/*`: same checks; only the bot and maintainers can open pull requests
  into it; no direct push.
- Tags `v*`: only the bot identity can create them. A tag therefore always
  means "built and verified by CI".
- Delete head branches automatically after merge.

## Projects that need SIT before `main`

Default: project work merges to `main` in small pieces that are harmless until
go-live (new objects nothing reads yet, disabled models).

If that is not possible, use a `project/<name>` branch:

- Developers open pull requests to the project branch, with the same CI.
- Builds from it deploy to a TEST slot reserved in `slots.yml`.
- The bot opens a weekly pull request from `main` into the project branch so it
  never drifts far.
- When SIT passes, one pull request merges the project branch to `main`. From
  there it follows the normal release flow.

## Two developers on the same change

| Case | How |
|---|---|
| Part A is harmless on its own | A merges to `main` first; B starts from updated `main` |
| A without B would break something | Both work on the same feature branch (same ticket) and open one pull request; CI validates both parts together |
