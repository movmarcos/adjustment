# Snowflake CI/CD Template — Prompt Pack

## What this is

This folder is a complete, self-contained specification for building a reusable
CI/CD template for teams that deliver to Snowflake. It is written to be handed
to an AI coding assistant (or an engineer) who has **no access to the
conversation where it was designed**. Everything needed is in these files.

The template must work for any team that uses any combination of:

- Snowflake **DCM Projects** (declarative objects)
- **dbt Projects on Snowflake** (dbt deployed and executed inside Snowflake via Snowflake CLI — not dbt Core on a server)
- **Streamlit in Snowflake** apps
- **Snowflake App Runtime** apps (Node.js / Next.js, deployed with `snow app`)
- **Python applications** installed on Windows servers and run by a scheduler

CI runs in **GitHub Actions**. CD runs in **Octopus Deploy**. This split is a
hard constraint, not a preference.

## Files and reading order

| File | Content |
|---|---|
| `01-context-and-constraints.md` | The environment, hard constraints, people |
| `02-architecture.md` | The three layers, manifest, component contract, package |
| `03-branching-and-releases.md` | Branch model, release automation, hotfix, calendar |
| `04-task-runner.md` | The PowerShell task runner (single interface) |
| `05-ci-github-actions.md` | Exactly what CI runs, workflow by workflow |
| `06-cd-octopus.md` | Exactly what CD runs, Octopus structure |
| `07-environments-and-databases.md` | Database naming, INT, PR databases, clones, migrations |
| `08-testing.md` | Test layers and where each one runs |
| `09-python-server-apps.md` | Server layout, uv, versioned folders, `current` link, DR |
| `10-developer-guide.md` | The documentation to generate for developers |
| `11-open-decisions.md` | Decisions not yet confirmed, with the default assumed here |
| `12-acceptance-criteria.md` | Delivery phases and how to know each is done |
| `13-glossary.md` | Terms used in this pack |
| `local-values.example.yml` | Placeholders to fill in inside the company |

## Instructions to the AI assistant

You are helping build this template inside a company network. Follow these rules.

1. **Read all files before writing anything.** Then summarise your understanding
   and list anything that conflicts with what you can see in the real
   environment.
2. **Inspect before you create.** A PowerShell task runner already exists
   (Taskfile-inspired, see `04-task-runner.md`). Read it first and extend it.
   Do not rewrite it from scratch unless asked.
3. **Never invent CLI flags.** Snowflake CLI and Octopus CLI change between
   versions. Before using any command, run `<command> --help` on the installed,
   pinned version and use what it reports. The commands in this pack describe
   intent; the installed help output is the authority on syntax.
4. **Work in the phases of `12-acceptance-criteria.md`.** Stop after each phase
   and wait for review. Do not generate everything in one pass.
5. **Use placeholders, never real values.** Anything company-specific comes from
   `local-values.yml` (a copy of `local-values.example.yml` that is filled in
   locally and is git-ignored in any public location). Never hardcode hosts,
   URLs, account names, team names or database names.
6. **Ask when a decision is open.** `11-open-decisions.md` lists defaults. Use
   the default, mark it clearly in the code with a `DECISION:` comment, and
   list it in your phase summary.
7. **Explain every choice a reviewer could question** in a short comment or in
   the phase summary: what you chose, why, and what you rejected.
8. **Assume the developers have little Git experience.** Anything that requires
   Git knowledge must be automated or wrapped in a runner command.

## What must never happen

- A CI job holding credentials for TEST, RLSE or PROD.
- A deployment step that compiles, resolves versions or decides what to ship.
- A person creating a release branch, a tag or a back-merge by hand.
- A database name, host or secret written directly in code.
- A marketplace GitHub Action used without confirming it is mirrored internally.
