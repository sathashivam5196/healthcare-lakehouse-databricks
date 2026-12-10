# Data Dictionary — Healthcare Lakehouse

Zero PHI throughout. Sources are public-use, de-identified feeds.

## Sources

| Source | System of record | Endpoint | Grain | Refresh |
|---|---|---|---|---|
| Drug adverse events | openFDA FAERS public use | `GET https://api.fda.gov/drug/event.json` (`sort=receivedate:desc`, watermark `search=receivedate:[...]`) | 1 row per safety report (`safetyreportid`) | Daily |
| Drug recalls / enforcement | openFDA enforcement | `GET https://api.fda.gov/drug/enforcement.json` (`sort=report_date:desc`) | 1 row per recall number | Daily |
| Hospital quality | CMS Provider Data Catalog — Hospital General Information (dataset `e9ca9364-c91a-4a83-9e4b-081d0fb1c97f`) | `GET https://data.cms.gov/provider-data/api/1/datastore/query/{dataset_id}/0?limit=&offset=` (fallback: dataset CSV via `CMS_HOSPITAL_CSV_URL`) | 1 row per facility (`Facility ID`) | Daily (CMS republishes periodically) |

Watermarks (`data/state/watermark.json`): last accepted `event_date` per
source. A source's watermark advances only when that source fetched
successfully, so a failed source is retried from the same point next run.

## Landing (Unity Catalog Volume / local NDJSON)

`/Volumes/<catalog>/landing/raw_files/<source>/<batch_id>.ndjson` — raw API
payloads, one JSON object per line, plus `<batch_id>.manifest.json`
(batch_id, batch_date, catalog, per-source path/row counts).

## Bronze (`<catalog>.bronze`) — append-only Delta / DuckDB

Common audit columns on every table:

| Column | Type | Description |
|---|---|---|
| `_batch_id` | STRING | e.g. `local-2026-12-11`, `databricks-2026-12-11` |
| `_ingested_at` | TIMESTAMP | UTC ingestion time |
| `_source` | STRING | `openfda/adverse_events`, `openfda/drug_recalls`, `cms/hospitals` |
| `_payload_hash` | STRING | SHA-256 of canonical JSON payload (idempotency key) |
| `_payload_json` / `_raw_payload` | STRING | Full raw payload |

| Table | Natural key | Extra columns |
|---|---|---|
| `raw_adverse_events` | `safety_report_id` | `event_date` |
| `raw_drug_recalls` | `recall_number` | `event_date` |
| `raw_hospitals` | `facility_id` | — |

Re-running a batch inserts 0 rows (hash dedup) — Bronze is immutable history.

## Silver (`<catalog>.silver`) — standardised, DQ-enforced

| Table | Grain / key | Notable columns |
|---|---|---|
| `silver_adverse_events` | `safety_report_id` | `event_date`, `drug_name` (upper), `reactions` (`;`-joined), `primary_reaction`, `is_serious`, `seriousness_death`, `patient_sex`, `reporter_country` |
| `silver_drug_recalls` | `recall_number` | `event_date`, `initiation_date`, `classification` (Class I/II/III), `status`, `recalling_firm`, `product_description`, `reason_for_recall`, `state`, `city`, `distribution_pattern`, `product_type`, `voluntary_mandated` |
| `silver_hospitals` | `facility_id` (current) | `facility_name`, address/city/state/zip, `county`, `hospital_type`, `hospital_owner`, `emergency_service`, `overall_rating` (1–5, NULL = "Not Available") |
| `silver_hospitals_scd2` | `facility_id` × validity window | All current columns + `row_hash`, `valid_from`, `valid_to` (NULL = current), `is_current` |
| `silver_quarantine` | `(source, natural_key, failed_rules)` | Failing rows with rule names + payload (`src/quality/dq_checks.py`) |

Rules (error severity → quarantine): adverse — missing report id/date/drug/
reaction, future date, bad serious flag; recalls — missing recall number/
date/product, future date, classification ∉ {Class I, II, III,
Not Yet Classified} (interim value seen in the live feed); hospitals —
missing facility id/name, state not 2 chars, rating ∉ 1–5 (when present).

Every evaluation also writes per-rule rows to `ops.ops_dq_results`
(`batch_id, source, rule, severity, rows_in, rows_passed, rows_failed,
evaluated_at`) and one row per run to `ops.ops_pipeline_runs`.

## Gold (`<catalog>.gold`) — star schema, Liquid Clustering

| Table | Grain | Cluster |
|---|---|---|
| `dim_hospital` | `facility_id` | `(state, overall_rating)` |
| `dim_drug` | `drug_name` | `(drug_name)` |
| `dim_date` | `date_key` (YYYYMMDD) | `(year_month)` |
| `fact_adverse_events_daily` | `event_date × drug_name × primary_reaction` → `event_count`, `serious_count` | `(event_date, drug_name)` |
| `fact_drug_recalls` | `recall_number` | `(event_date, classification)` |
| `gold_exec_kpis` | `batch_id × metric_name` → `metric_value` | `(metric_date, metric_name)` |

KPI metrics: `adverse_events_total`, `serious_adverse_events`, `serious_pct`,
`drug_recalls_total`, `class_i_recalls`, `hospitals_total`,
`avg_hospital_rating`, `quarantined_rows`, `dq_pass_rate_pct`.

`dim_date` fields: `date_key, full_date, year, month, day, year_month,
iso_weekday`.

## Known caveats

- openFDA FAERS is a spontaneous-reporting system: counts are reports, not
  incidence, and causality is not established. The exec brief/dashboard
  must label them as such.
- CMS `overall_rating` is NULL for "Not Available" (too few measures);
  those hospitals are valid rows but excluded from rating averages.
- CMS `data.cms.gov` applies Akamai bot filtering: some networks/VPN exit
  IPs receive HTTP 403 from the query API. The client fails that source
  fast (recorded as `degraded`, watermark unchanged) and supports the
  dataset CSV as an alternate URL (`CMS_HOSPITAL_CSV_URL`).
