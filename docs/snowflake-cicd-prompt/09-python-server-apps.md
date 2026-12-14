# 09 — Python applications on servers

## Change from today

| Today | New | Benefit |
|---|---|---|
| Code copied by hand to a network share, one folder per environment | Octopus Tentacle on each server receives the package | Same tested package everywhere |
| One folder, overwritten | One folder per version plus a `current` link | Rollback is repointing a link |
| Configuration inside the code or folder | Octopus variables per environment | One code base, no environment `if`s |
| Libraries installed by hand, shared environment | `.venv` created at deploy from `uv.lock` | Reproducible servers; rollback includes libraries |
| `requirements.txt` pinned by hand | `pyproject.toml` + `uv.lock` | Indirect dependencies also locked, with hashes |

Each environment slot has its own server. Production has two: primary and DR.

## Folder layout on every server

The path is identical on every server, including DR.

```
D:\apps\<app>\
├── releases\
│   ├── 26.22.0\          previous version
│   │   ├── .venv\
│   │   ├── src\
│   │   └── config\
│   └── 26.23.0\          new version
│       ├── .venv\
│       ├── src\
│       └── config\
├── current  ->  releases\26.23.0      (directory junction)
└── logs\                               (outside releases; survives deployments)
```

`current` is a Windows directory junction, not a copy. Opening
`current\src\job.py` opens `releases\26.23.0\src\job.py`.

Analogy for readers who know Snowflake: versioned tables with a view on top.
The scheduler queries the view (`current`); a deployment repoints the view.

The scheduler always calls:

```
D:\apps\<app>\current\.venv\Scripts\python.exe D:\apps\<app>\current\src\<entry>.py
```

No virtual environment activation is needed. The path never changes between releases.

## Dependency management with uv

| Where | Command | Guarantees |
|---|---|---|
| Developer | `uv lock` | Versions resolved against the internal package repository and written to `uv.lock` |
| CI (pull request) | `uv lock --check`, `uv sync --locked`, tests | Lock is current; every package exists internally |
| CD (server) | `uv sync --frozen --no-dev` | Installs exactly the lock; resolves nothing new |

Configuration required:

- The internal package repository is the default and only index (environment
  variable or `[[tool.uv.index]]` with `default = true`). uv must never contact
  the public index.
- `UV_PYTHON_DOWNLOADS=never` on servers and runners. uv must use the Python
  already installed; the version is pinned in the project (`requires-python`
  / `.python-version`). A missing interpreter is a deployment failure with a
  clear message, not an automatic download.
- uv itself is installed on servers and runners from the internal repository,
  at a pinned version.
- `uv.lock` records the index URL. That is fine inside the company; it must
  not be copied to any public repository.
- If the uv cache and the application folder are on different drives, set the
  link mode to copy to avoid hard-link warnings.

All servers can reach the internal package repository, so installation is
online. No wheels are shipped inside the package.

## Deployment steps (runner, `python-app` adapter, executed by the Tentacle)

1. Create `releases\<version>` and copy the component from the package.
   If the folder already exists with a completed marker file, skip to step 5
   (idempotent).
2. Generate `config\` from Octopus variables.
3. Run `uv sync --frozen --no-dev` in the version folder, creating its `.venv`.
4. Run the self-check using the new folder's interpreter. `current` still
   points to the old version; nothing in use has changed yet.
5. Switch `current` to the new version.
6. Verify: read the junction target and fail if it is not the expected version.
7. Write a marker file `.deployed` in the version folder and clean up old
   versions, keeping the last 3 and **never** deleting the version `current`
   points to or the one immediately before it.

### Switching the junction safely

```powershell
$app     = 'D:\apps\<app>'
$link    = Join-Path $app 'current'
$target  = Join-Path $app "releases\$Version"

if (Test-Path -LiteralPath $link) {
    $item = Get-Item -LiteralPath $link -Force
    if (-not ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw "'$link' exists and is not a junction. Refusing to touch it."
    }
    # Removes the link only. Never use Remove-Item -Recurse on a junction:
    # on older PowerShell versions it can delete the target's contents.
    [IO.Directory]::Delete($link)
}
New-Item -ItemType Junction -Path $link -Target $target | Out-Null
```

Notes:

- A junction does not need administrator rights, only write access to the
  application folder. Confirm the Tentacle service account has it.
- Remove-then-create is not atomic; there is a gap of milliseconds. Deployments
  happen in a window when jobs are not starting. If that cannot be guaranteed,
  add a retry on the scheduler side or a short scheduler hold around the switch.
- A job that started before the switch keeps running on the old version; its
  folder is untouched. That is why cleanup never removes the previous version.
- First deployment on a new server: `current` does not exist, so the step only
  creates it. The same script serves new servers and DR.

## Rollback

Same switch, pointing to the previous version folder. It is exposed as an
Octopus runbook; nobody logs on to the server.

## Production and DR

- Deploy to primary, self-check, then DR, in the same deployment.
- DR has the code installed; the scheduler does not run it there.
- The deployment's final test compares the `current` target on both servers and
  fails on any difference. DR must never be one version behind.

## One-time change in the scheduler (out of scope, but must be planned)

The Control-M job definitions currently point to the share path. They must be
changed once to the stable server path (`…\current\…`). After that, releases
never touch the job definitions again.

- The job JSON is identical across environments except for the host/agent.
- Cut over one stage at a time: DVLP, TEST, RLSE, then PROD and DR together.
- Leave the share intact until production has completed one full cycle on the
  new path, as the way back.
- In the cut-over release, the Octopus deployment to the server must complete
  **before** the new job definitions go live; otherwise jobs point to an empty
  folder. Because the scheduler definitions are in another repository, put this
  ordering on the release checklist explicitly.

## What each Python application must provide

- `pyproject.toml` with `requires-python` and dependencies; `uv.lock` committed.
- A `--self-check` entry point (see `08-testing.md`).
- Configuration read from `config\` or environment variables; no environment
  names or paths in code.
- Logs written under `D:\apps\<app>\logs`, not inside the release folder.
