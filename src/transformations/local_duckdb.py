"""Local DuckDB medallion pipeline (Bronze -> Silver -> Gold -> DQ).

Mirrors the Databricks PySpark transformations (``bronze.py`` / ``silver.py`` /
``gold.py``) so the whole pipeline can be demoed and tested on a laptop with
no Spark and no cloud cost. Semantics are deliberately identical:

* Bronze is append-only with ``_batch_id``, ``_ingested_at``, ``_source``,
  ``_payload_hash``; re-running the same batch is a no-op (hash dedup).
* Silver standardises, routes DQ failures to ``silver_quarantine``, logs
  metrics to ``ops.ops_dq_results`` and maintains hospital SCD Type 2.
  (Databricks uses ``MERGE INTO``; DuckDB here uses the equivalent
  close-and-insert in a transaction.)
* Gold is the star schema consumed by ``sql/gold_analytics_queries.sql``.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from src.ingestion.schemas import (
    AdverseEventRaw,
    EnforcementRaw,
    HospitalRaw,
    payload_hash,
)
from src.quality.dq_checks import evaluate_rows

SCHEMAS = ("bronze", "silver", "gold", "ops")

_DDL = [
    # ---- Bronze (append-only, hash-deduped in Python before insert) ----
    """
    CREATE TABLE IF NOT EXISTS bronze.raw_adverse_events (
        safety_report_id VARCHAR, event_date DATE,
        _batch_id VARCHAR, _ingested_at TIMESTAMP, _source VARCHAR,
        _payload_hash VARCHAR, _payload_json VARCHAR
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bronze.raw_drug_recalls (
        recall_number VARCHAR, event_date DATE,
        _batch_id VARCHAR, _ingested_at TIMESTAMP, _source VARCHAR,
        _payload_hash VARCHAR, _payload_json VARCHAR
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bronze.raw_hospitals (
        facility_id VARCHAR,
        _batch_id VARCHAR, _ingested_at TIMESTAMP, _source VARCHAR,
        _payload_hash VARCHAR, _payload_json VARCHAR
    )
    """,
    # ---- Silver ----
    """
    CREATE TABLE IF NOT EXISTS silver.silver_adverse_events (
        safety_report_id VARCHAR, event_date DATE, drug_name VARCHAR,
        reactions VARCHAR, primary_reaction VARCHAR, is_serious BOOLEAN,
        seriousness_death BOOLEAN, patient_sex VARCHAR, reporter_country VARCHAR,
        source_batch_id VARCHAR, updated_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS silver.silver_drug_recalls (
        recall_number VARCHAR, event_date DATE, initiation_date DATE,
        classification VARCHAR, status VARCHAR, recalling_firm VARCHAR,
        product_description VARCHAR, reason_for_recall VARCHAR, state VARCHAR,
        city VARCHAR, distribution_pattern VARCHAR, product_type VARCHAR,
        voluntary_mandated VARCHAR, source_batch_id VARCHAR, updated_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS silver.silver_hospitals (
        facility_id VARCHAR, facility_name VARCHAR, address VARCHAR, city VARCHAR,
        state VARCHAR, zip_code VARCHAR, county VARCHAR, hospital_type VARCHAR,
        hospital_owner VARCHAR, emergency_service VARCHAR, overall_rating INTEGER,
        source_batch_id VARCHAR, updated_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS silver.silver_hospitals_scd2 (
        facility_id VARCHAR, facility_name VARCHAR, address VARCHAR, city VARCHAR,
        state VARCHAR, zip_code VARCHAR, county VARCHAR, hospital_type VARCHAR,
        hospital_owner VARCHAR, emergency_service VARCHAR, overall_rating INTEGER,
        row_hash VARCHAR, valid_from DATE, valid_to DATE, is_current BOOLEAN,
        source_batch_id VARCHAR, updated_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS silver.silver_quarantine (
        source VARCHAR, natural_key VARCHAR, failed_rules VARCHAR,
        payload_json VARCHAR, batch_id VARCHAR, quarantined_at TIMESTAMP
    )
    """,
    # ---- Ops ----
    """
    CREATE TABLE IF NOT EXISTS ops.ops_dq_results (
        batch_id VARCHAR, source VARCHAR, rule VARCHAR, severity VARCHAR,
        rows_in INTEGER, rows_passed INTEGER, rows_failed INTEGER,
        evaluated_at TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ops.ops_pipeline_runs (
        batch_id VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP,
        mode VARCHAR, status VARCHAR, sources_ok VARCHAR, sources_failed VARCHAR,
        bronze_rows INTEGER, silver_rows INTEGER, quarantined_rows INTEGER,
        detail_json VARCHAR
    )
    """,
    # ---- Gold (star schema) ----
    """
    CREATE TABLE IF NOT EXISTS gold.dim_hospital (
        facility_id VARCHAR, facility_name VARCHAR, city VARCHAR, state VARCHAR,
        zip_code VARCHAR, county VARCHAR, hospital_type VARCHAR,
        hospital_owner VARCHAR, emergency_service VARCHAR, overall_rating INTEGER
    )
    """,
    "CREATE TABLE IF NOT EXISTS gold.dim_drug (drug_name VARCHAR)",
    """
    CREATE TABLE IF NOT EXISTS gold.dim_date (
        date_key INTEGER, full_date DATE, year INTEGER, month INTEGER,
        day INTEGER, year_month VARCHAR, iso_weekday INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold.fact_adverse_events_daily (
        event_date DATE, drug_name VARCHAR, primary_reaction VARCHAR,
        event_count INTEGER, serious_count INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold.fact_drug_recalls (
        recall_number VARCHAR, event_date DATE, classification VARCHAR,
        state VARCHAR, status VARCHAR, recalling_firm VARCHAR,
        product_description VARCHAR
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gold.gold_exec_kpis (
        batch_id VARCHAR, metric_date DATE, metric_name VARCHAR,
        metric_value DOUBLE
    )
    """,
]


def connect(db_path: str | Path) -> duckdb.DuckDBPyConnection:
    path = Path(db_path)
    if str(path) != ":memory:":
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(path))
    for schema in SCHEMAS:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for ddl in _DDL:
        conn.execute(ddl)
    return conn


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _hospital_hash(row: dict[str, Any]) -> str:
    tracked = {k: row.get(k) for k in (
        "facility_name", "address", "city", "state", "zip_code", "county",
        "hospital_type", "hospital_owner", "emergency_service", "overall_rating",
    )}
    return hashlib.sha256(json.dumps(tracked, sort_keys=True, default=str).encode()).hexdigest()


# --------------------------------------------------------------------------- #
# Bronze
# --------------------------------------------------------------------------- #

_BRONZE_TABLES = {
    "adverse_events": ("bronze.raw_adverse_events", "safety_report_id", "event_date"),
    "drug_recalls": ("bronze.raw_drug_recalls", "recall_number", "event_date"),
    "hospitals": ("bronze.raw_hospitals", "facility_id", None),
}


def _natural_key(source: str, payload: dict[str, Any]) -> str | None:
    if source == "adverse_events":
        m = AdverseEventRaw.model_validate(payload)
        return m.safety_report_id
    if source == "drug_recalls":
        m = EnforcementRaw.model_validate(payload)
        return m.recall_number
    m = HospitalRaw.model_validate(payload)
    return m.facility_id


def _bronze_event_date(source: str, payload: dict[str, Any]) -> date | None:
    if source == "adverse_events":
        return AdverseEventRaw.model_validate(payload).event_date
    if source == "drug_recalls":
        return EnforcementRaw.model_validate(payload).event_date
    return None


def ingest_bronze(
    conn: duckdb.DuckDBPyConnection,
    source: str,
    payloads: list[dict[str, Any]],
    batch_id: str,
    source_name: str,
) -> int:
    """Append-only Bronze insert with payload-hash dedup. Returns inserted count."""
    table, key_col, date_col = _BRONZE_TABLES[source]
    existing = {
        r[0]
        for r in conn.execute(f"SELECT _payload_hash FROM {table}").fetchall()
    }
    ingested_at = _now()
    rows: list[tuple] = []
    seen_in_batch: set[str] = set()
    for payload in payloads:
        h = payload_hash(payload)
        if h in existing or h in seen_in_batch:
            continue
        seen_in_batch.add(h)
        key = _natural_key(source, payload)
        payload_json = json.dumps(payload, default=str)
        if date_col:
            rows.append(
                (key, _bronze_event_date(source, payload), batch_id, ingested_at,
                 source_name, h, payload_json)
            )
        else:
            rows.append((key, batch_id, ingested_at, source_name, h, payload_json))
    if rows:
        placeholders = ",".join("?" * len(rows[0]))
        conn.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)
    return len(rows)


# --------------------------------------------------------------------------- #
# Silver standardisation
# --------------------------------------------------------------------------- #

def standardize_adverse(payload: dict[str, Any], batch_id: str) -> dict[str, Any]:
    m = AdverseEventRaw.model_validate(payload)
    return {
        "safety_report_id": m.safety_report_id,
        "event_date": m.event_date,
        "drug_name": m.drug_name,
        "reactions": m.reaction_names,
        "primary_reaction": m.reaction_names[0] if m.reaction_names else None,
        "is_serious": m.serious in ("1", "2"),
        "seriousness_death": m.seriousness_death == "1",
        "patient_sex": m.patient_sex,
        "reporter_country": m.reporter_country,
        "source_batch_id": batch_id,
    }


def standardize_recall(payload: dict[str, Any], batch_id: str) -> dict[str, Any]:
    m = EnforcementRaw.model_validate(payload)
    return {
        "recall_number": m.recall_number,
        "event_date": m.event_date,
        "initiation_date": m.initiation_date,
        "classification": m.classification,
        "status": m.status,
        "recalling_firm": m.recalling_firm,
        "product_description": m.product_description,
        "reason_for_recall": m.reason_for_recall,
        "state": m.state.upper() if m.state else None,
        "city": m.city,
        "distribution_pattern": m.distribution_pattern,
        "product_type": m.product_type,
        "voluntary_mandated": m.voluntary_mandated,
        "source_batch_id": batch_id,
    }


def standardize_hospital(payload: dict[str, Any], batch_id: str) -> dict[str, Any]:
    m = HospitalRaw.model_validate(payload)
    return {
        "facility_id": m.facility_id,
        "facility_name": m.facility_name,
        "address": m.address,
        "city": m.city,
        "state": m.state,
        "zip_code": m.zip_code,
        "county": m.county,
        "hospital_type": m.hospital_type,
        "hospital_owner": m.hospital_owner,
        "emergency_service": m.emergency_service,
        "overall_rating": m.overall_rating,
        "source_batch_id": batch_id,
    }


def _bronze_payloads(conn, table: str, batch_id: str | None = None) -> list[dict[str, Any]]:
    if batch_id:
        rows = conn.execute(
            f"SELECT _payload_json FROM {table} WHERE _batch_id = ?", [batch_id]
        ).fetchall()
    else:
        rows = conn.execute(f"SELECT _payload_json FROM {table}").fetchall()
    return [json.loads(r[0]) for r in rows]


def _write_quarantine(conn, source, quarantined, batch_id, key_field) -> int:
    # Dedup on (source, payload hash): re-evaluating the same bad row under a
    # tweaked rule set must not create a second quarantine entry.
    existing = set()
    for src, payload_json in conn.execute(
        "SELECT source, payload_json FROM silver.silver_quarantine"
    ).fetchall():
        try:
            existing.add((src, payload_hash(json.loads(payload_json))))
        except (TypeError, ValueError):
            continue
    inserted = 0
    now = _now()
    for row, rules in quarantined:
        sig = (source, payload_hash(row))
        if sig in existing:
            continue
        existing.add(sig)
        conn.execute(
            "INSERT INTO silver.silver_quarantine VALUES (?, ?, ?, ?, ?, ?)",
            [source, str(row.get(key_field)), ",".join(rules),
             json.dumps(row, default=str), batch_id, now],
        )
        inserted += 1
    return inserted


def _log_dq(conn, batch_id, metrics) -> None:
    conn.execute("DELETE FROM ops.ops_dq_results WHERE batch_id = ?", [batch_id])
    now = _now()
    for m in metrics:
        conn.execute(
            "INSERT INTO ops.ops_dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [batch_id, m.source, m.rule, m.severity, m.rows_in,
             m.rows_passed, m.rows_failed, now],
        )


def _apply_hospital_scd2(conn, valid_hospitals, batch_date: date) -> None:
    """SCD2 close-and-insert (local equivalent of Databricks MERGE INTO)."""
    now = _now()
    with conn.cursor() as cur:
        for row in valid_hospitals:
            fid = row["facility_id"]
            row_hash = _hospital_hash(row)
            current = cur.execute(
                "SELECT row_hash FROM silver.silver_hospitals_scd2 "
                "WHERE facility_id = ? AND is_current = TRUE",
                [fid],
            ).fetchone()
            cols = (
                row["facility_id"], row["facility_name"], row["address"], row["city"],
                row["state"], row["zip_code"], row["county"], row["hospital_type"],
                row["hospital_owner"], row["emergency_service"], row["overall_rating"],
            )
            if current is None:
                cur.execute(
                    "INSERT INTO silver.silver_hospitals_scd2 VALUES "
                    "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, TRUE, ?, ?)",
                    [*cols, row_hash, batch_date, row["source_batch_id"], now],
                )
            elif current[0] != row_hash:
                cur.execute(
                    "UPDATE silver.silver_hospitals_scd2 SET valid_to = ?, "
                    "is_current = FALSE, updated_at = ? "
                    "WHERE facility_id = ? AND is_current = TRUE",
                    [batch_date - timedelta(days=1), now, fid],
                )
                cur.execute(
                    "INSERT INTO silver.silver_hospitals_scd2 VALUES "
                    "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, TRUE, ?, ?)",
                    [*cols, row_hash, batch_date, row["source_batch_id"], now],
                )


def run_silver(conn, batch_id: str, batch_date: date) -> dict[str, int]:
    now = _now()
    stats: dict[str, int] = {"quarantined": 0}

    # Adverse events + recalls: deterministic rebuild from cumulative Bronze.
    ae_rows = [standardize_adverse(p, batch_id)
               for p in _bronze_payloads(conn, "bronze.raw_adverse_events")]
    valid_ae, quar_ae, metrics_ae = evaluate_rows("adverse_events", ae_rows)
    conn.execute("DELETE FROM silver.silver_adverse_events")
    for r in valid_ae:
        conn.execute(
            "INSERT INTO silver.silver_adverse_events VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            [r["safety_report_id"], r["event_date"], r["drug_name"],
             ";".join(r["reactions"]), r["primary_reaction"], r["is_serious"],
             r["seriousness_death"], r["patient_sex"], r["reporter_country"],
             r["source_batch_id"], now],
        )

    rec_rows = [standardize_recall(p, batch_id)
                for p in _bronze_payloads(conn, "bronze.raw_drug_recalls")]
    valid_rec, quar_rec, metrics_rec = evaluate_rows("drug_recalls", rec_rows)
    conn.execute("DELETE FROM silver.silver_drug_recalls")
    for r in valid_rec:
        conn.execute(
            "INSERT INTO silver.silver_drug_recalls VALUES "
            "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [r["recall_number"], r["event_date"], r["initiation_date"],
             r["classification"], r["status"], r["recalling_firm"],
             r["product_description"], r["reason_for_recall"], r["state"], r["city"],
             r["distribution_pattern"], r["product_type"], r["voluntary_mandated"],
             r["source_batch_id"], now],
        )

    # Hospitals: only this batch drives current-table + SCD2 (history preserved
    # across batches, so a changed hospital closes the prior version).
    hosp_rows = [standardize_hospital(p, batch_id)
                 for p in _bronze_payloads(conn, "bronze.raw_hospitals", batch_id)]
    valid_hosp, quar_hosp, metrics_hosp = evaluate_rows("hospitals", hosp_rows)
    for r in valid_hosp:
        conn.execute("DELETE FROM silver.silver_hospitals WHERE facility_id = ?",
                     [r["facility_id"]])
        conn.execute(
            "INSERT INTO silver.silver_hospitals VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [r["facility_id"], r["facility_name"], r["address"], r["city"], r["state"],
             r["zip_code"], r["county"], r["hospital_type"], r["hospital_owner"],
             r["emergency_service"], r["overall_rating"], r["source_batch_id"], now],
        )
    _apply_hospital_scd2(conn, valid_hosp, batch_date)

    stats["quarantined"] += _write_quarantine(
        conn, "adverse_events", quar_ae, batch_id, "safety_report_id")
    stats["quarantined"] += _write_quarantine(
        conn, "drug_recalls", quar_rec, batch_id, "recall_number")
    stats["quarantined"] += _write_quarantine(
        conn, "hospitals", quar_hosp, batch_id, "facility_id")
    _log_dq(conn, batch_id, metrics_ae + metrics_rec + metrics_hosp)
    stats["silver_adverse_events"] = len(valid_ae)
    stats["silver_drug_recalls"] = len(valid_rec)
    stats["silver_hospitals"] = len(valid_hosp)
    return stats


# --------------------------------------------------------------------------- #
# Gold
# --------------------------------------------------------------------------- #

def run_gold(conn, batch_id: str, batch_date: date) -> dict[str, int]:
    conn.execute("DELETE FROM gold.dim_hospital")
    conn.execute(
        "INSERT INTO gold.dim_hospital SELECT facility_id, facility_name, city, "
        "state, zip_code, county, hospital_type, hospital_owner, "
        "emergency_service, overall_rating FROM silver.silver_hospitals"
    )
    conn.execute("DELETE FROM gold.dim_drug")
    conn.execute(
        "INSERT INTO gold.dim_drug SELECT DISTINCT drug_name "
        "FROM silver.silver_adverse_events WHERE drug_name IS NOT NULL"
    )
    conn.execute("DELETE FROM gold.fact_adverse_events_daily")
    conn.execute(
        """
        INSERT INTO gold.fact_adverse_events_daily
        SELECT event_date, drug_name, primary_reaction,
               COUNT(*)::INTEGER,
               COUNT_IF(is_serious)::INTEGER
        FROM silver.silver_adverse_events
        GROUP BY event_date, drug_name, primary_reaction
        """
    )
    conn.execute("DELETE FROM gold.fact_drug_recalls")
    conn.execute(
        """
        INSERT INTO gold.fact_drug_recalls
        SELECT recall_number, event_date, classification, state, status,
               recalling_firm, product_description
        FROM silver.silver_drug_recalls
        """
    )
    # dim_date spans the fact dates (bounded guard: at most ~40 years daily).
    bounds = conn.execute(
        "SELECT MIN(event_date), MAX(event_date) FROM silver.silver_adverse_events"
    ).fetchone()
    conn.execute("DELETE FROM gold.dim_date")
    if bounds and bounds[0] and bounds[1]:
        start = max(bounds[0], date(1990, 1, 1))
        end = min(bounds[1], start + timedelta(days=365 * 40))
        day = start
        while day <= end:
            conn.execute(
                "INSERT INTO gold.dim_date VALUES (?, ?, ?, ?, ?, ?, ?)",
                [int(day.strftime("%Y%m%d")), day, day.year, day.month, day.day,
                 day.strftime("%Y-%m"), day.isoweekday()],
            )
            day += timedelta(days=1)

    scalars = conn.execute(
        """
        SELECT
          (SELECT COUNT(*) FROM silver.silver_adverse_events),
          (SELECT COUNT_IF(is_serious) FROM silver.silver_adverse_events),
          (SELECT COUNT(*) FROM silver.silver_drug_recalls),
          (SELECT COUNT_IF(classification = 'Class I')
             FROM silver.silver_drug_recalls),
          (SELECT COUNT(*) FROM silver.silver_hospitals),
          (SELECT AVG(overall_rating) FROM silver.silver_hospitals),
          (SELECT COUNT(*) FROM silver.silver_quarantine),
          (SELECT COALESCE(SUM(rows_failed), 0) FROM ops.ops_dq_results
             WHERE batch_id = ?)
        """, [batch_id],
    ).fetchone()
    total_ae, serious_ae, total_rec, class1_rec, hosp = scalars[:5]
    avg_rating = scalars[5] or 0.0
    quarantined = int(scalars[6] or 0)
    dq_failed = int(scalars[7] or 0)
    denom = (total_ae + total_rec + hosp + dq_failed) or 1
    kpis = {
        "adverse_events_total": float(total_ae),
        "serious_adverse_events": float(serious_ae or 0),
        "serious_pct": round(100.0 * float(serious_ae or 0) / float(total_ae), 2)
        if total_ae else 0.0,
        "drug_recalls_total": float(total_rec),
        "class_i_recalls": float(class1_rec or 0),
        "hospitals_total": float(hosp),
        "avg_hospital_rating": round(float(avg_rating), 3),
        "quarantined_rows": float(quarantined),
        "dq_pass_rate_pct": round(
            100.0 * (float(total_ae + total_rec + hosp) / denom), 2),
    }
    conn.execute("DELETE FROM gold.gold_exec_kpis WHERE batch_id = ?", [batch_id])
    for name, value in kpis.items():
        conn.execute("INSERT INTO gold.gold_exec_kpis VALUES (?, ?, ?, ?)",
                     [batch_id, batch_date, name, value])
    return kpis  # type: ignore[return-value]


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #

def run_pipeline_from_batches(
    db_path: str | Path,
    batches: dict[str, list[dict[str, Any]]],
    batch_id: str,
    batch_date: date | None = None,
    *,
    mode: str = "local",
    sources_ok: list[str] | None = None,
    sources_failed: list[str] | None = None,
    detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run Bronze -> Silver -> Gold for already-fetched raw payload batches."""
    batch_date = batch_date or date.today()
    started = _now()
    conn = connect(db_path)
    try:
        bronze_inserted = {
            source: ingest_bronze(conn, source, payloads, batch_id, f"openfda/{source}"
                                  if source != "hospitals" else "cms/hospitals")
            for source, payloads in batches.items()
        }
        # Ensure hospitals table exists even if CMS failed (empty batch ok).
        silver_stats = run_silver(conn, batch_id, batch_date)
        kpis = run_gold(conn, batch_id, batch_date)
        failed = sources_failed or []
        status = "degraded" if failed else "success"
        ok = sources_ok if sources_ok is not None else [
            s for s in batches if s not in failed]
        counts = table_counts(conn)
        conn.execute(
            "INSERT INTO ops.ops_pipeline_runs VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            [batch_id, started, _now(), mode, status, ",".join(ok), ",".join(failed),
             sum(bronze_inserted.values()), counts["silver_rows"],
             counts["quarantined_rows"],
             json.dumps(detail or {"bronze_inserted": bronze_inserted,
                                   "silver": silver_stats, "kpis": kpis}, default=str)],
        )
        return {
            "batch_id": batch_id, "batch_date": batch_date.isoformat(),
            "status": status, "bronze_inserted": bronze_inserted,
            "silver": silver_stats, "kpis": kpis, "counts": counts,
            "sources_ok": ok, "sources_failed": failed,
        }
    finally:
        conn.close()


def table_counts(conn: duckdb.DuckDBPyConnection) -> dict[str, int]:
    tables = {
        "bronze_adverse_events": "bronze.raw_adverse_events",
        "bronze_drug_recalls": "bronze.raw_drug_recalls",
        "bronze_hospitals": "bronze.raw_hospitals",
        "silver_rows": "silver.silver_adverse_events",
        "silver_all_rows": None,
        "quarantined_rows": "silver.silver_quarantine",
        "dim_hospital_rows": "gold.dim_hospital",
        "dim_drug_rows": "gold.dim_drug",
        "fact_adverse_rows": "gold.fact_adverse_events_daily",
        "fact_recall_rows": "gold.fact_drug_recalls",
    }
    counts: dict[str, int] = {}
    for name, table in tables.items():
        if table is None:
            counts[name] = (
                conn.execute("SELECT COUNT(*) FROM silver.silver_adverse_events")
                .fetchone()[0]
                + conn.execute("SELECT COUNT(*) FROM silver.silver_drug_recalls")
                .fetchone()[0]
                + conn.execute("SELECT COUNT(*) FROM silver.silver_hospitals")
                .fetchone()[0]
            )
        else:
            counts[name] = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    counts["silver_rows"] = counts.pop("silver_all_rows")
    return counts
