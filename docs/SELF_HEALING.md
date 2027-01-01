# Self-Healing Daily Operations

How the healthcare lakehouse runs every day without manual intervention, and
how failures are detected, retried, diagnosed, and escalated.

## What happens automatically

```
GitHub cloud (works even when the laptop is off)
────────────────────────────────────────────────
02:17 UTC  daily_sync.yml starts (off-peak cron)
             └─ Databricks trigger has built-in exponential-backoff retries
                for transient platform/network errors.
On run completion
             └─ auto_heal.yml (workflow_run) evaluates the result:
                  failed + attempt < 3  → re-run failed jobs automatically
                  failed + attempt = 3  → open a deduplicated Issue with the
                                         log tail + classification + Gemini note
                  success after failure → auto-close the matching Issue
Every 2 h    auto_heal.yml safety scan:
                  heals any failure the event missed (last 36 h)
                  dead-man switch: one Issue if no success for 26 h

Jarvis on the laptop (voice / panel layer, optional)
────────────────────────────────────────────────────
plugins/healthcare_ops.py  →  status · failed · rerun · issues · brief
                              watch_start (30-min local mirror + voice/panel)
```

There are **three independent retry layers**:

1. **In-process retry** — `src/ingestion/databricks_mode.py` wraps the
   Databricks `jobs.run_now` / `jobs.get_run` calls. Transient errors
   (HTTP 429/5xx, throttling, connection resets, and the Databricks
   *"triggering new runs … temporarily disabled"* platform block) are retried
   with exponential backoff (10 s → 20 s → 40 s → 80 s, capped at 120 s;
   5 attempts for the trigger, 3 for status polls). Configuration errors
   (bad token, missing job, malformed host) fail immediately — retrying them
   cannot help.
2. **Workflow re-run** — `.github/workflows/auto_heal.yml` re-runs the failed
   jobs of a failed run up to **3 total attempts**. This covers outages that
   outlast the in-process backoff (the Dec 17–28, 2026 Databricks block lasted
   days; a scheduled re-run the next day succeeds).
3. **Human/AI escalation** — after the cap, the healer opens one GitHub Issue
   per run (deduplicated by an HTML marker in the body) with the failed-step
   log tail, a deterministic classification, and an optional Gemini
   remediation note. It never pushes code or merges anything.

## Components

| File | Role |
|---|---|
| `src/ingestion/databricks_mode.py` | Transient-error classifier + backoff retry around the Databricks SDK calls |
| `src/agent_ops/auto_heal.py` | All healer logic: pure decision functions, GitHub API client, Issue body, Gemini diagnosis, CLI |
| `.github/workflows/auto_heal.yml` | Event + schedule triggers, least-privilege `actions: write` / `issues: write` token |
| `tests/test_databricks_trigger_retry.py` | Retry classification/backoff/wiring tests |
| `tests/test_auto_heal.py` | Healer decisions, dedup, escalation, dead-man switch, CLI tests |
| `integrations/jarvis/plugins/healthcare_ops.py` | Jarvis voice/panel plugin (also installed into the Jarvis `plugins/` folder) |

## Configuration

GitHub Actions **secrets** (already set): `DATABRICKS_HOST`,
`DATABRICKS_TOKEN`, `DATABRICKS_JOB_ID`, `GEMINI_API_KEY`.

Repository **variables**: `GEMINI_MODEL` (set). Optional:

| Variable | Default | Effect |
|---|---|---|
| `AUTO_DISPATCH_MISSING` | `false` | When `true`, the 2-hour scan dispatches a fresh `daily_sync` (`mode=databricks`) if no run exists for the current UTC date after 03:00 UTC. Off by default because a delayed GitHub cron can still fire later and create a duplicate daily run. |

The healer's own tuning is env-driven in `auto_heal.yml`:
`MAX_ATTEMPTS=3`, `LOOKBACK_HOURS=36`, `STALE_SUCCESS_HOURS=26`.

## Runbook

### An `[Auto-heal]` Issue was opened

1. Read the **Classification** line and **Recommended action** in the Issue.
   - `transient` → the cap was hit during a platform outage; just re-run the
     failed jobs from the Actions UI (or tell Jarvis *"rerun healthcare jobs"*).
   - `configuration` / `data_or_code` → a retry will not fix it; follow the
     advice (rotate a secret, deploy the bundle job, fix the DQ/source issue).
2. The Issue closes itself when the run succeeds, or close it manually.

### Manually re-run everything failed

- GitHub UI: **Actions → Daily Healthcare Sync → select run → Re-run failed jobs**.
- Jarvis: say **"rerun healthcare jobs"** (the plugin re-runs failed jobs for
  every currently failed run, capped at 15, and writes an audit line to
  Jarvis `reports/healthcare_ops_audit.log`).
- API/CLI locally:

```powershell
$env:GITHUB_TOKEN = "<token>"   # or reuse git credential fill
python -m src.agent_ops.auto_heal            # scan + heal now
python -m src.agent_ops.auto_heal --dry-run  # decisions only, no mutations
```

### The schedule looks late

GitHub cron is best-effort; top-of-hour slots are the most delayed (this
repo's 02:00 UTC run historically started 07:20–09:15 UTC). The cron was moved
to **02:17 UTC** and the dead-man switch opens an Issue if no success lands
within 26 h. For a deterministic start time, trigger `workflow_dispatch` from
an external scheduler (Windows Task Scheduler / cloud cron) at the desired
hour with input `mode=databricks`.

### Jarvis daily routine

The plugin is auto-loaded by Jarvis from `plugins/healthcare_ops.py`
(restart Jarvis after install/update). Voice commands:

- *"healthcare pipeline status"* — recent runs, last-success age, open Issues
- *"which healthcare jobs failed"* — failed runs with links
- *"rerun healthcare jobs"* — re-run failed jobs
- *"healthcare issues"* — auto-heal Issues
- *"healthcare brief"* — latest daily executive brief from the artifact
- *"start healthcare watch"* / *"stop healthcare watch"* — local 30-minute
  watcher that mirrors the cloud healer and reports to the Jarvis panel

For a fully hands-free PC-side routine, add a Jarvis **routine** (Jarvis UI →
Routines) that runs the `healthcare_ops` `status` action at your preferred
morning time, and enable Jarvis autostart at login (Jarvis settings toggle
writes the `HKCU ...\Run\JARVIS_AI` value). The cloud healer does not need the
PC; the Jarvis layer only adds voice, panel, and toast-style visibility.

## Safety boundaries

- The healer only calls **re-run**, **Issue**, and (opt-in) **dispatch** APIs.
  It never edits code, secrets, or Databricks resources.
- Attempts are capped (3) so a genuine code bug cannot trigger an infinite
  rerun loop; after the cap it escalates.
- The Jarvis watcher skips runs older than 36 h and runs past the attempt cap;
  manual voice reruns are explicit and uncapped within the 15-run safety limit.
- Pipeline writes are idempotent (batch-id paths, watermarks, MERGE/overwrite
  semantics), so re-running a day is safe.

## Why this exists (Dec 2026 incident)

Twelve scheduled runs (Dec 17–28) failed at the Databricks trigger with
`NotFound: Triggering new runs for organization … is currently disabled
temporarily.` Nothing retried them, so they stayed red until manually re-run
on Jan 1 — at which point all 12 passed on the current `main` code. The
in-process retry absorbs short blocks; the workflow healer absorbs multi-hour
or multi-day blocks; Issues + Jarvis cover the case where a human must act.
