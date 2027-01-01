# AGENTS.md — Healthcare Lakehouse Databricks

Guidance for any coding agent (OpenCode, Jarvis `dev_agent`, Copilot, etc.)
working in this repository. Read `docs/SELF_HEALING.md` before touching CI or
failure-recovery code.

## What this is

Zero-PHI healthcare data platform: openFDA (adverse events, drug recalls) + CMS
hospital quality → Bronze/Silver/Gold medallion on **Databricks Unity Catalog**
(serverless, Asset Bundles), with a fully offline **DuckDB local mode**, data
quality gates, SCD2 hospital dimension, executive KPIs, and a Gemini AI Ops
brief. GitHub Actions orchestrate the daily run and self-healing.

- GitHub: `sathashivam5196/healthcare-lakehouse-databricks` (public)
- Python `>=3.12`; CI runs 3.14. Local venv: `.\.venv\Scripts\python.exe`.

## Commands (PowerShell, repo root)

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"   # first time
.\.venv\Scripts\python.exe -m ruff check src tests       # lint (must pass)
.\.venv\Scripts\python.exe -m pytest -q                  # full offline suite
.\.venv\Scripts\python.exe -m pytest tests/test_auto_heal.py -q
.\.venv\Scripts\python.exe -m src.ingestion --mode local --limit 500   # offline smoke
.\.venv\Scripts\python.exe -m src.agent_ops.daily_brief --help
.\.venv\Scripts\python.exe -m src.agent_ops.auto_heal --dry-run        # read-only healer
```

Databricks mode (`--mode databricks`) uploads to a UC Volume and triggers a real
Databricks job — only run with explicit intent and valid `.env`
(`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_JOB_ID`).

## Layout

```
src/ingestion/      config (env Settings), clients (FDA/CMS), schemas, watermark,
                    local_pipeline (DuckDB), databricks_mode (upload + run_now + poll), __main__
src/transformations/ bronze.py silver.py gold.py local_duckdb.py databricks_main.py (Spark job)
src/quality/        dq_checks.py
src/agent_ops/      daily_brief.py (Gemini brief + Databricks metrics), auto_heal.py (CI healer)
tests/              offline fakes/mocks only — no network, no real Databricks
.github/workflows/  ci.yml (ruff+pytest on PR/push), daily_sync.yml (02:17 UTC cron + dispatch),
                    auto_heal.yml (failure rerun + 2h scan + dead-man switch)
resources/          healthcare_daily_job.yml (Databricks bundle job; its own cron is PAUSED)
sql/                gold analytics queries
integrations/jarvis/plugins/healthcare_ops.py   Jarvis voice/panel plugin (canonical copy)
docs/               data_dictionary.md, SELF_HEALING.md
```

## Non-negotiable invariants

1. **Idempotency:** batch-id file paths, watermarks, MERGE/overwrite semantics;
   re-running a day must not duplicate or corrupt data.
2. **Zero PHI:** sources are public open data; AI prompts receive aggregated
   metrics only (see `collect_aggregated_metrics`). Never send raw rows to Gemini.
3. **Secrets:** env/GitHub secrets only (`DATABRICKS_*`, `GEMINI_API_KEY`,
   `FDA_API_KEY`). Never hardcode tokens; `.env` is gitignored.
4. **Tests are offline:** mock `httpx`/SDK/workspace; no live calls in pytest.
5. **Quality bar:** Ruff (`line-length=100`, rules `E,F,I,UP,B,SIM`) and the full
   pytest suite must pass. Add tests with every behavior change; don't weaken
   assertions to force green.
6. **Databricks bundle:** `databricks.yml` + `resources/*.yml`; serverless
   environment spec only (no node/cluster fields); the bundle job schedule stays
   `pause_status: PAUSED` because GitHub passes the live `batch_id`/`batch_date`.

## Self-healing rules (do not regress)

- `databricks_mode.is_transient_databricks_error` classifies retryable faults;
  only transient errors get exponential backoff (`_call_with_transient_retry`).
  Configuration errors (missing job, bad host/token) must fail fast.
- `auto_heal.heal_action` caps reruns at `MAX_ATTEMPTS=3`; escalation creates one
  Issue per run via the `<!-- auto-heal:run=<id> -->` marker (dedup). The dead-man
  switch uses the `<!-- auto-heal:stale-daily -->` marker.
- The healer never pushes code, merges PRs, or changes secrets. New autonomous
  actions must be capped, logged, and reversible.
- Workflow permissions stay least-privilege; crons use off-peak minutes.

## Known operational facts

- CMS hospitals often returns Akamai HTTP 403 from CI networks; the workflow
  treats *only* `hospitals` failure as a warning while FDA sources must succeed.
- Three Dec-11 manual runs (`48762907248`, `48764934954`, `48765551116`) failed on
  old commit `45bb3df` (pre-fix `vars.` vs `secrets.DATABRICKS_JOB_ID`); they are
  intentionally outside the healer's 36 h lookback. Current `main` is healthy.
- GitHub scheduled runs are best-effort and can start hours late; the auto-heal
  dead-man Issue is the safety net. Prefer `workflow_dispatch` for exact timing.

## Git/PR flow

- Work on a feature branch; open a PR; `ci.yml` must be green before merge.
- Commit style follows history: `feat:`, `fix:`, `docs:`, `test:`, `chore:` with a
  concise summary and body explaining why.
- Do not merge to `main` or delete branches without explicit user approval.
