# Jarvis integration

`plugins/healthcare_ops.py` is a plugin for the
[Jarvis-Mark-LVIII](https://github.com/FatihMakes/Mark-LVIII) voice assistant.
It adds voice/panel control of this repository's GitHub Actions pipeline.

## Install

Jarvis discovers any `plugins/<name>.py` automatically on startup; no
registration is needed.

```powershell
# From the healthcare-lakehouse-databricks repo root:
Copy-Item integrations\jarvis\plugins\healthcare_ops.py `
  C:\Users\Intel\Jarvis-Mark-LVIII\plugins\healthcare_ops.py -Force
```

Then restart Jarvis (or reload plugins). The copy in the Jarvis folder is the
live one; this copy is version-controlled with the project.

## Authentication

No token is stored by the plugin. It reuses the GitHub credential in Windows
Credential Manager via `git credential fill` (the same login GitHub Desktop
uses). A `GITHUB_TOKEN` / `GH_TOKEN` environment variable overrides it.

## Voice commands

| Say… | Action |
|---|---|
| "healthcare pipeline status" | Latest runs, last-success age, open auto-heal Issues |
| "which healthcare jobs failed" | List failed runs with links |
| "rerun healthcare jobs" | Re-run failed jobs of every failed run (max 15) |
| "healthcare issues" | List auto-heal escalation Issues |
| "healthcare brief" | Show the latest daily executive brief artifact |
| "start healthcare watch" | Poll every 30 min and auto-rerun fresh failures |
| "stop healthcare watch" | Stop the local watcher |

Long operations run on a background thread and render their report in the
Jarvis content panel (`player.show_content`); the spoken reply is an immediate
acknowledgement, per the Jarvis plugin contract. Every manual/watch rerun is
audited to `C:\Users\Intel\Jarvis-Mark-LVIII\reports\healthcare_ops_audit.log`.

## Relationship to the cloud healer

`.github/workflows/auto_heal.yml` is the always-on self-healer and works with
the PC off. The Jarvis plugin is the local control/visibility layer: it reads
the same GitHub state, can trigger the same rerun API, and surfaces results by
voice/panel. Both cap automatic retries at 3 attempts; the Jarvis watcher also
ignores failures older than 36 hours so superseded history is not retried.

## Verify

```powershell
# Syntax + loader smoke test with Jarvis's own interpreter:
C:\Users\Intel\Jarvis-Mark-LVIII\.venv\Scripts\python.exe -m py_compile `
  C:\Users\Intel\Jarvis-Mark-LVIII\plugins\healthcare_ops.py
```

Jarvis ships `core/_smoke_harness.py`, which validates `PLUGIN` and calls
`run()` the way the app does (worker thread + stubbed player).
