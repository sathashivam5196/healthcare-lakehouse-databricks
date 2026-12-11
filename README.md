# Healthcare Lakehouse on Databricks

[![CI](https://github.com/sathashivam5196/healthcare-lakehouse-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/sathashivam5196/healthcare-lakehouse-databricks/actions/workflows/ci.yml)
[![Daily Healthcare Sync](https://github.com/sathashivam5196/healthcare-lakehouse-databricks/actions/workflows/daily_sync.yml/badge.svg)](https://github.com/sathashivam5196/healthcare-lakehouse-databricks/actions/workflows/daily_sync.yml)

**Director-ready, zero-PHI healthcare data platform** that ingests daily
public data from **openFDA** (drug adverse events + enforcement recalls) and
the **CMS Provider Data Catalog** (hospital quality ratings), lands it in a
Unity Catalog medallion architecture (**Bronze → Silver → Gold**), publishes
executive KPIs, and can be run end-to-end **locally with DuckDB — no cloud
cost, no Spark install** — for demos and tests.

## Business value

| Question leadership asks | How this answers it |
|---|---|
| Which drugs generate serious adverse-event reports? | `fact_adverse_events_daily` × `dim_drug` → Q2 in `sql/gold_analytics_queries.sql` |
| Where are recall risks (Class I = most serious) concentrated? | `fact_drug_recalls` by state/classification → Q3 |
| How do hospitals in our referral states rate overall (1–5 stars)? | `dim_hospital` (CMS) → Q4, with SCD2 history in Silver |
| Is the data trustworthy today? | DQ pass/fail per rule in `ops.ops_dq_results` + quarantine; surfaced in the daily exec brief |

**Zero PHI by design:** openFDA FAERS public-use extracts are de-identified
and CMS provider data is public facility data. No patient identifiers are
ingested, stored, or logged.

## Production Proof & Screenshots

Screenshots from the verified Databricks Serverless production run — the
live evidence behind the metrics below, not mock data.

### Databricks AI/BI Executive Dashboard

![Databricks AI/BI Executive Dashboard](docs/images/aibi_dashboard.png)

*Executive KPIs published from the Gold layer for leadership consumption.*

### Databricks Serverless Daily Job Run

![Databricks Serverless Daily Job Run](docs/images/databricks_job_run.png)

*The Asset-Bundle daily job running on Databricks Serverless.*

### Unity Catalog End-to-End Table Lineage

![Unity Catalog End-to-End Table Lineage](docs/images/unity_catalog_lineage.png)

*Bronze → Silver → Gold lineage governed in Unity Catalog.*

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Public sources (zero PHI)"]
        FDA["openFDA<br/>api.fda.gov<br/>drug/event + drug/enforcement"]
        CMS["CMS Provider Data<br/>Hospital General Information"]
    end
    subgraph Ingest["Hybrid ingestion (src/ingestion)"]
        CLI["python -m src.ingestion<br/>--mode local | databricks<br/>watermark · retries · Pydantic"]
    end
    subgraph DB["Databricks Unity Catalog<br/>healthcare_dev / healthcare_prod"]
        LAND[("landing<br/>UC Volume NDJSON")]
        BRONZE[("bronze<br/>append-only Delta")]
        SILVER[("silver<br/>standardised + DQ quarantine<br/>+ hospital SCD2 (MERGE INTO)")]
        GOLD[("gold<br/>star schema + exec KPIs<br/>Liquid Clustering")]
        OPS[("ops<br/>dq_results · pipeline_runs")]
    end
    subgraph Local["Local mode (offline demo/test)"]
        DUCK[("DuckDB<br/>same Bronze→Silver→Gold semantics")]
    end
    subgraph Consume["Consumption"]
        BI["Databricks AI/BI Dashboard<br/>sql/gold_analytics_queries.sql"]
        AGENT["pc-ai-agent<br/>python -m src.agent_ops.daily_brief<br/>JSON + Markdown exec brief"]
    end
    FDA --> CLI
    CMS --> CLI
    CLI -- "--mode databricks<br/>(Files API upload + job trigger/poll)" --> LAND
    CLI -- "--mode local" --> DUCK
    LAND --> BRONZE --> SILVER --> GOLD
    SILVER --> OPS
    GOLD --> BI
    GOLD --> AGENT
    OPS --> AGENT
    DUCK --> AGENT
```

**Star schema (Gold):**

```mermaid
erDiagram
    dim_date ||--o{ fact_adverse_events_daily : event_date
    dim_drug ||--o{ fact_adverse_events_daily : drug_name
    dim_hospital ||--o{ silver_hospitals_scd2 : "history (Silver)"
    fact_drug_recalls }o--|| dim_date : event_date
    dim_date {
        int date_key PK
        date full_date
        int year
        int month
        string year_month
    }
    dim_drug {
        string drug_name PK
    }
    dim_hospital {
        string facility_id PK
        string state
        int overall_rating
    }
    fact_adverse_events_daily {
        date event_date PK
        string drug_name PK
        string primary_reaction PK
        int event_count
        int serious_count
    }
    fact_drug_recalls {
        string recall_number PK
        date event_date
        string classification
        string state
    }
    gold_exec_kpis {
        string batch_id PK
        date metric_date PK
        string metric_name PK
        double metric_value
    }
```

## How it runs

**Daily flow:** watermarked incremental fetch (exponential-backoff retries,
Pydantic validation) → Bronze append-only with
`_batch_id/_ingested_at/_source/_payload_hash` (re-runs are no-ops) →
Silver standardisation + DQ rule engine (failures → `silver_quarantine`,
metrics → `ops.ops_dq_results`) + hospital SCD Type 2 → Gold star schema
with Liquid Clustering → executive KPIs + agent brief.

**Two execution modes, one codebase:**

| | `--mode local` (default) | `--mode databricks` |
|---|---|---|
| Engine | DuckDB on your laptop | Unity Catalog + serverless job |
| Use | Demo, develop, test, CI — offline, $0 | Production publishing |
| Trigger | Runs tasks in-process | Uploads NDJSON to a UC Volume via the Databricks SDK Files API, triggers the Asset-Bundle job, polls to completion |

Databricks deployment is via **Asset Bundles** (`databricks.yml` +
`resources/healthcare_daily_job.yml`, targets `dev`/`prod` → catalogs
`healthcare_dev`/`healthcare_prod`, schemas `landing, bronze, silver, gold,
ops`). The job uses the serverless environment, so it runs on **Free
Edition and Enterprise** workspaces alike.

## Quickstart

```powershell
# Python 3.14 venv (Windows; adjust for your OS)
py -3.14 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
Copy-Item .env.example .env   # optional: FDA key, CMS/Databricks settings

# Live end-to-end smoke test (real openFDA + CMS data, DuckDB locally)
python -m src.ingestion --mode local --limit 100

# Executive brief for your local pc-ai-agent (JSON + Markdown)
python -m src.agent_ops.daily_brief

# Quality gates
ruff check src tests
pytest -q
```

Databricks mode (after `databricks bundle deploy -t dev` and creating the
catalog/schemas/volume — see `resources/healthcare_daily_job.yml`):

```powershell
# .env: DATABRICKS_HOST, DATABRICKS_TOKEN, UC_CATALOG=healthcare_dev
python -m src.ingestion --mode databricks --limit 500
```

## Latest verified live run (Databricks Serverless)

Verified end-to-end on Databricks Serverless (Unity Catalog medallion,
deployed via Asset Bundle), driven by the green GitHub Actions Daily Healthcare Sync workflow
(`daily_sync.yml`, 02:00 UTC cron + manual dispatch).

| Metric | Value |
|---|---|
| Adverse events processed | 100 adverse events |
| Drug recalls in batch | 2 drug recalls |
| DQ pass rate | 100% DQ pass rate |
| Quarantined rows | 0 quarantined rows |
| Gold KPIs published (`gold.gold_exec_kpis`) | 9 Gold KPIs |
| Execution platform | Databricks Serverless daily job (see screenshots above) |
| GitHub Actions | Daily Healthcare Sync workflow — green / passing |
| Re-run same watermark window | 0 new Bronze rows (hash dedup) |

> **Notes:** FAERS adverse-event reports lag enforcement reports — counts
> are *reports*, not incidence. See `docs/data_dictionary.md`. If a source
> such as CMS is unavailable on a given run (observed as HTTP 403 from one
> verification egress), the pipeline records it as failed, keeps its
> watermark unchanged, still publishes the healthy sources, and flags the
> run `degraded` in the executive brief rather than failing silently.

## Agent Ops

```powershell
python -m src.agent_ops.daily_brief            # brief from latest local run
python -m src.agent_ops.daily_brief --run      # run today's sync, then brief
python -m src.agent_ops.daily_brief --json-only
```

Writes `data/reports/daily_brief_<date>.json` + `.md`: pipeline status,
DQ results, Gold KPIs, row counts, and a publish/don't-publish
recommendation. If no run exists it says so (`NO_RUN`) rather than
inventing numbers.

## Repository map

```
databricks.yml · resources/healthcare_daily_job.yml   Asset Bundle (dev/prod, serverless, 02:00 UTC)
src/ingestion/      clients (openFDA/CMS, retries), Pydantic schemas, watermark, CLI (local|databricks)
src/transformations/ bronze.py · silver.py (DQ + SCD2 MERGE) · gold.py (star schema) · databricks_main.py · local_duckdb.py
src/quality/        dq_checks.py — shared DQ rule engine
src/agent_ops/      daily_brief.py — exec brief CLI
sql/                gold_analytics_queries.sql — 5 executive KPI queries
docs/               data_dictionary.md · images/ (production proof screenshots)
.github/workflows/  ci.yml (ruff + pytest) · daily_sync.yml (02:00 UTC cron + manual)
tests/              offline unit/integration tests (mocked HTTP; no network)
```

## Engineering hygiene

- `pyproject.toml` (Python ≥3.12; developed on 3.14), `.env.example`,
  `.gitignore` (`.env`, `.venv`, `data/` never committed).
- GitHub Actions: `ci.yml` on push/PR; `daily_sync.yml` on a 02:00 UTC
  cron + `workflow_dispatch` (local DuckDB by default; Databricks when
  secrets are configured).
- PySpark is an optional extra (`pip install -e ".[databricks]"`) — it is
  provided by Databricks runtimes/serverless and intentionally not needed
  for local runs.

## Documentation

Full table/column dictionary, DQ rules, and caveats:
[`docs/data_dictionary.md`](docs/data_dictionary.md).
