"""Databricks job entrypoint (serverless ``spark_python_task``).

Reads the day's NDJSON landing files uploaded by
``python -m src.ingestion --mode databricks`` from the Unity Catalog Volume
(``/Volumes/<catalog>/landing/raw_files/<source>/<batch_id>.ndjson``), then
runs Bronze -> Silver (+DQ/SCD2) -> Gold. Executed only on Databricks;
locally it is importable for lint/tests (PySpark imported lazily).
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path


def _resolve_bundle_root() -> Path | None:
    """Bundle root containing ``src`` (needed for ``from src...`` imports)."""
    if "__file__" in globals():
        try:
            return Path(__file__).resolve().parents[2]
        except (IndexError, TypeError, ValueError):
            pass
    cwd = Path.cwd()
    for parent in (cwd, *cwd.parents):
        if (parent / "src").is_dir():
            return parent
    return None


def _ensure_bundle_root_on_syspath() -> Path | None:
    root = _resolve_bundle_root()
    if root is not None and str(root) not in sys.path:
        sys.path.insert(0, str(root))
    return root


_ensure_bundle_root_on_syspath()


def _hospital_row_hash(spark, df):
    from pyspark.sql import functions as F

    from src.transformations.silver import TRACKED_HOSPITAL_COLS

    present = [c for c in TRACKED_HOSPITAL_COLS if c in df.columns]
    # Column-less empty frame: stable hash input of the empty string.
    tracked = F.to_json(F.struct(*[F.col(c) for c in present])) if present else F.lit("")
    return df.withColumn("row_hash", F.sha2(tracked, 256))


def _read_raw_ndjson(spark, path):
    """Read one landing NDJSON file as ``_raw_payload`` STRING lines.

    ``spark.read.text`` (not ``read.json``) keeps each raw line verbatim --
    Bronze stores the line, Silver parses it with ``from_json``. Blank /
    whitespace-only lines are dropped; a wholly empty file (e.g. hospitals
    after a CMS HTTP 403) yields a 0-row frame with a ``_raw_payload``
    column, which ``ingest_batch`` then skips cleanly.
    """
    from pyspark.sql import functions as F

    text_df = spark.read.text(path)
    if "value" not in getattr(text_df, "columns", []):
        return text_df
    payload = F.trim(F.col("value"))
    return (
        text_df.withColumn("_raw_payload", payload)
        .filter(payload.isNotNull() & (F.length(payload) > 0))
        .select("_raw_payload")
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Healthcare lakehouse daily job")
    parser.add_argument("--catalog", default="healthcare_dev")
    parser.add_argument("--landing-volume", default="")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--batch-date", default=date.today().isoformat())
    args = parser.parse_args(argv)

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from src.transformations.bronze import bronze_ddl, ingest_batch
    from src.transformations.gold import build_gold, gold_ddl
    from src.transformations.silver import (
        AUDIT_COLUMNS,
        adverse_failed_rules,
        deduplicate_latest,
        flatten_adverse,
        flatten_hospitals,
        flatten_recalls,
        hospital_failed_rules,
        recall_failed_rules,
        scd2_merge_sql,
        silver_ddl,
        split_valid_invalid,
    )

    catalog = args.catalog
    landing = args.landing_volume or f"/Volumes/{catalog}/landing/raw_files"
    spark = SparkSession.builder.getOrCreate()
    started_at = datetime.now(UTC).replace(tzinfo=None)
    for stmt in bronze_ddl(catalog) + silver_ddl(catalog) + gold_ddl(catalog):
        if stmt.strip():
            spark.sql(stmt)

    # Bronze. ``ingest_batch`` re-checks emptiness itself, so direct callers
    # are safe too; checking here first avoids even building audit columns
    # for a 0-byte landing file.
    bronze_inserted: dict[str, int] = {}
    for source in ("adverse_events", "drug_recalls", "hospitals"):
        path = f"{landing}/{source}/{args.batch_id}.ndjson"
        raw = _read_raw_ndjson(spark, path)
        if not getattr(raw, "columns", None) or raw.isEmpty():
            bronze_inserted[source] = 0
            continue
        bronze_inserted[source] = int(
            ingest_batch(spark, raw, catalog, source, args.batch_id))

    # Silver: cumulative rebuild from ALL Bronze (matching local DuckDB
    # mode), deduplicated by natural key on the latest ``_ingested_at``,
    # then the shared DQ rules split valid rows from quarantine. A daily
    # run must never destroy historical Silver rows -- overwriting from
    # only ``_batch_id == today`` did exactly that. Bronze tables were
    # created by ``bronze_ddl`` above even when a batch was empty, and
    # ``flatten_*`` carries an explicit ``from_json`` schema, so every
    # frame here has its full output schema even with 0 rows.
    def _drop_audit(df):
        present = [c for c in AUDIT_COLUMNS if c in df.columns]
        return df.drop(*present) if present else df

    silver_specs = (
        ("adverse_events", flatten_adverse, "safety_report_id",
         adverse_failed_rules()),
        ("drug_recalls", flatten_recalls, "recall_number",
         recall_failed_rules()),
        ("hospitals", flatten_hospitals, "facility_id",
         hospital_failed_rules()),
    )
    valid_by_source: dict[str, object] = {}
    invalid_by_source: dict[str, object] = {}
    deduped_counts: dict[str, int] = {}
    silver_payload_cols: dict[str, list[str]] = {}
    for source, flatten_fn, key_col, failed_rules in silver_specs:
        bronze_all = spark.table(f"{catalog}.bronze.raw_{source}")
        flattened = flatten_fn(bronze_all, preserve_audit=True)
        deduped = deduplicate_latest(flattened, key_col)
        deduped_counts[source] = deduped.count()
        valid, invalid = split_valid_invalid(deduped, failed_rules)
        valid_by_source[source] = valid
        invalid_by_source[source] = invalid
        silver_payload_cols[source] = _drop_audit(valid).columns

    valid_ae = _drop_audit(valid_by_source["adverse_events"])
    (valid_ae.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_adverse_events"))
    valid_rec = _drop_audit(valid_by_source["drug_recalls"])
    (valid_rec.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_drug_recalls"))
    # Current hospitals table is likewise cumulative (latest valid row per
    # facility), so a 0-row hospitals batch (CMS 403 day) rewrites the
    # same history instead of wiping it -- and ``dim_hospital``, built
    # from this table in Gold, is preserved with it.
    valid_hospitals_cum = _drop_audit(valid_by_source["hospitals"])
    (valid_hospitals_cum.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_hospitals"))

    # SCD2 staging/merge is driven by THIS batch's valid hospitals only
    # (local-mode semantics): the cumulative deduped rows whose winning
    # ``_batch_id`` is the current batch. On an empty/invalid-only batch
    # neither the staging table nor ``silver_hospitals_scd2`` is touched.
    hospitals_with_audit = valid_by_source["hospitals"]
    if "_batch_id" in hospitals_with_audit.columns:
        batch_hospitals = hospitals_with_audit.filter(
            F.col("_batch_id") == args.batch_id)
    else:  # pragma: no cover - Bronze always carries _batch_id
        batch_hospitals = hospitals_with_audit
    hospitals = _hospital_row_hash(spark, _drop_audit(batch_hospitals))
    if not hospitals.isEmpty():
        # MERGE close-changed must see the new row_hash on staging:
        (hospitals.write.format("delta").mode("overwrite")
         .saveAsTable(f"{catalog}.silver.silver_hospitals_staging"))
        for stmt in scd2_merge_sql(catalog, args.batch_date):
            if stmt.strip() and not stmt.strip().startswith("--"):
                spark.sql(stmt)

    # DQ metrics over the deduplicated cumulative Silver evaluation
    # (rows_in = deduped rows evaluated, passed + failed = rows_in).
    metrics = []
    for source, _flatten_fn, _key_col, _failed in silver_specs:
        rows_in = deduped_counts[source]
        rows_passed = valid_by_source[source].count()
        metrics.append((args.batch_id, source, f"{source}_standard",
                        rows_in, rows_passed, max(0, rows_in - rows_passed)))
    dq_rows = [
        (b, s_, r, "error", int(i), int(p), int(f)) for (b, s_, r, i, p, f) in metrics
    ]
    dq_df = spark.createDataFrame(
        dq_rows,
        "batch_id STRING, source STRING, rule STRING, severity STRING, "
        "rows_in BIGINT, rows_passed BIGINT, rows_failed BIGINT",
    ).withColumn("evaluated_at", F.current_timestamp())
    # Idempotent per batch_id: clear any rows a previous run of this batch
    # appended before appending again, so re-runs never duplicate DQ rows
    # (same guard as the quarantine and KPI writes below).
    spark.sql(f"DELETE FROM {catalog}.ops.ops_dq_results "
              f"WHERE batch_id = '{args.batch_id}'")
    (dq_df.write.format("delta").mode("append")
     .saveAsTable(f"{catalog}.ops.ops_dq_results"))

    # Quarantine: standardised rows excluded by the DQ filters above.
    # Delete this batch's rows ONCE here (not per source): the loop below
    # appends up to three sources for the same batch_id, and deleting
    # again between sources would wipe the rows just written.
    spark.sql(f"DELETE FROM {catalog}.silver.silver_quarantine "
              f"WHERE batch_id = '{args.batch_id}'")
    for source, _flatten_fn, key, _failed in silver_specs:
        # Only this batch's failed rows are (re-)written: older bad rows
        # already sit in quarantine from their own batch, and the DELETE
        # above is batch-scoped, so appending the cumulative invalid set
        # would duplicate them on every daily run.
        invalid = invalid_by_source[source]
        if "_batch_id" in invalid.columns:
            invalid = invalid.filter(F.col("_batch_id") == args.batch_id)
        if invalid.isEmpty():
            continue
        # ``to_json`` over an explicit struct of the Silver columns (never
        # ``struct("*")``, and never on a STRING column).
        payload_cols = silver_payload_cols[source]
        payload_expr = (
            F.to_json(F.struct(*[F.col(c) for c in payload_cols]))
            if payload_cols else F.lit("null")
        )
        quarantine_df = invalid.select(
            F.lit(source).alias("source"),
            F.col(key).cast("string").alias("natural_key"),
            F.col("_failed_rules").alias("failed_rules"),
            payload_expr.alias("payload_json"),
            F.lit(args.batch_id).alias("batch_id"),
            F.current_timestamp().alias("quarantined_at"),
        )
        (quarantine_df.write.format("delta").mode("append")
         .saveAsTable(f"{catalog}.silver.silver_quarantine"))

    build_gold(spark, catalog)
    # ANSI-safe KPIs: COUNT/COUNT_IF over an empty table are 0 (no error),
    # and avg_hospital_rating is a guarded ratio -- TRY_DIVIDE(SUM, COUNT)
    # yields NULL when COUNT(overall_rating) is 0 (empty or all-unrated
    # hospitals), which COALESCE turns into 0 instead of raising
    # DIVIDE_BY_ZERO under spark.sql.ansi.enabled=true. No other numeric
    # cast/division exists in this entrypoint: DQ rows above are Python
    # ints from ``count()``, and the only other casts are STRING casts.
    # Idempotent per batch_id (as above): a re-run replaces this batch's
    # KPI rows instead of appending duplicates for the same batch_id.
    spark.sql(f"DELETE FROM {catalog}.gold.gold_exec_kpis "
              f"WHERE batch_id = '{args.batch_id}'")
    # Metric names/ratios mirror the local DuckDB pipeline
    # (``run_gold`` in local_duckdb.py, consumed by
    # sql/gold_analytics_queries.sql Q1): counts are never NULL, and the
    # two percentages are TRY_DIVIDE-guarded + COALESCE'd to 0 so an empty
    # Silver batch yields 0.0 rather than NULL / DIVIDE_BY_ZERO.
    # ``dq_pass_rate_pct`` is SUM(rows_passed)/SUM(rows_in) over this
    # batch's ops rows just written above -- equivalent to the local
    # passed/(passed+failed) formula because rows_in = passed + failed.
    spark.sql(f"""
        INSERT INTO {catalog}.gold.gold_exec_kpis
        SELECT '{args.batch_id}' AS batch_id, DATE('{args.batch_date}') AS metric_date,
               m.metric_name, m.metric_value FROM (
          SELECT 'adverse_events_total' AS metric_name,
                 COUNT(*) AS metric_value FROM {catalog}.silver.silver_adverse_events
          UNION ALL SELECT 'serious_adverse_events',
                 COUNT_IF(is_serious) FROM {catalog}.silver.silver_adverse_events
          UNION ALL SELECT 'serious_pct',
                 COALESCE(TRY_DIVIDE(100.0 * COUNT_IF(is_serious), COUNT(*)), 0)
                   FROM {catalog}.silver.silver_adverse_events
          UNION ALL SELECT 'drug_recalls_total',
                 COUNT(*) FROM {catalog}.silver.silver_drug_recalls
          UNION ALL SELECT 'class_i_recalls',
                 COUNT_IF(classification = 'Class I')
                   FROM {catalog}.silver.silver_drug_recalls
          UNION ALL SELECT 'hospitals_total',
                 COUNT(*) FROM {catalog}.silver.silver_hospitals
          UNION ALL SELECT 'avg_hospital_rating',
                 COALESCE(TRY_DIVIDE(SUM(overall_rating),
                                     COUNT(overall_rating)), 0)
                   FROM {catalog}.silver.silver_hospitals
          UNION ALL SELECT 'quarantined_rows',
                 COUNT(*) FROM {catalog}.silver.silver_quarantine
          UNION ALL SELECT 'dq_pass_rate_pct',
                 COALESCE(TRY_DIVIDE(100.0 * SUM(rows_passed), SUM(rows_in)), 0)
                   FROM {catalog}.ops.ops_dq_results
                   WHERE batch_id = '{args.batch_id}'
        ) m
    """)
    # Run metadata -- same ``ops.ops_pipeline_runs`` schema as local mode
    # (one row per batch_id, replaced on re-run), so Databricks runs are
    # auditable next to local ones instead of leaving no ops trail.
    finished_at = datetime.now(UTC).replace(tzinfo=None)
    silver_rows_total = sum(m[4] for m in metrics)
    quarantined_total = spark.table(
        f"{catalog}.silver.silver_quarantine").count()
    run_detail = json.dumps(
        {"bronze_inserted": bronze_inserted,
         "silver_rows": silver_rows_total,
         "quarantined_rows": int(quarantined_total), "dq": dq_rows},
        default=str)
    spark.sql(f"DELETE FROM {catalog}.ops.ops_pipeline_runs "
              f"WHERE batch_id = '{args.batch_id}'")
    run_df = spark.createDataFrame(
        [(args.batch_id, started_at, finished_at, "databricks", "success",
          "adverse_events,drug_recalls,hospitals", "",
          int(sum(bronze_inserted.values())), int(silver_rows_total),
          int(quarantined_total), run_detail)],
        "batch_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, "
        "mode STRING, status STRING, sources_ok STRING, "
        "sources_failed STRING, bronze_rows BIGINT, silver_rows BIGINT, "
        "quarantined_rows BIGINT, detail_json STRING",
    )
    (run_df.write.format("delta").mode("append")
     .saveAsTable(f"{catalog}.ops.ops_pipeline_runs"))

    print(json.dumps({"batch_id": args.batch_id, "catalog": catalog,
                      "status": "success", "dq": dq_rows,
                      "bronze_inserted": bronze_inserted}, default=str))
    return 0


if __name__ == "__main__":
    rc = main()
    if rc != 0:
        sys.exit(rc)
