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
from datetime import date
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
        flatten_adverse,
        flatten_hospitals,
        flatten_recalls,
        scd2_merge_sql,
        silver_ddl,
    )

    catalog = args.catalog
    landing = args.landing_volume or f"/Volumes/{catalog}/landing/raw_files"
    spark = SparkSession.builder.getOrCreate()
    for stmt in bronze_ddl(catalog) + silver_ddl(catalog) + gold_ddl(catalog):
        if stmt.strip():
            spark.sql(stmt)

    # Bronze. ``ingest_batch`` re-checks emptiness itself, so direct callers
    # are safe too; checking here first avoids even building audit columns
    # for a 0-byte landing file.
    for source in ("adverse_events", "drug_recalls", "hospitals"):
        path = f"{landing}/{source}/{args.batch_id}.ndjson"
        raw = _read_raw_ndjson(spark, path)
        if not getattr(raw, "columns", None) or raw.isEmpty():
            continue
        ingest_batch(spark, raw, catalog, source, args.batch_id)

    # Silver (standardise Bronze of this batch; DQ split to quarantine).
    # Bronze tables were created by ``bronze_ddl`` above even when a batch
    # was empty, and ``flatten_*`` carries an explicit ``from_json`` schema,
    # so every frame here has its full output schema even with 0 rows.
    bronze = {src: spark.table(f"{catalog}.bronze.raw_{src}")
              .filter(F.col("_batch_id") == args.batch_id) for src in
              ("adverse_events", "drug_recalls", "hospitals")}
    silver = {
        "adverse_events": flatten_adverse(bronze["adverse_events"]),
        "drug_recalls": flatten_recalls(bronze["drug_recalls"]),
        "hospitals": flatten_hospitals(bronze["hospitals"]),
    }
    valid_ae = silver["adverse_events"].filter(
        F.col("safety_report_id").isNotNull() & F.col("drug_name").isNotNull()
        & F.col("event_date").isNotNull())
    (valid_ae.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_adverse_events"))
    valid_rec = silver["drug_recalls"].filter(
        F.col("recall_number").isNotNull() & F.col("event_date").isNotNull())
    (valid_rec.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_drug_recalls"))

    # NB: the ``== 2`` needs parentheses -- ``&`` binds tighter than ``==``
    # in Python, so without them this would be ``(a & b & length) == 2``.
    hospitals = _hospital_row_hash(spark, silver["hospitals"].filter(
        F.col("facility_id").isNotNull() & F.col("facility_name").isNotNull()
        & (F.length(F.col("state")) == 2)))
    (hospitals.drop("row_hash").write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_hospitals"))
    # MERGE close-changed must see the new row_hash on the staging table:
    (hospitals.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_hospitals_staging"))
    # Skip the SCD2 MERGE entirely when this batch has no valid hospitals
    # (e.g. CMS 403 upstream) instead of merging from an empty source.
    if not hospitals.isEmpty():
        for stmt in scd2_merge_sql(catalog, args.batch_date):
            if stmt.strip() and not stmt.strip().startswith("--"):
                spark.sql(stmt)

    # DQ metrics (invalid = silver rows excluded above vs bronze batch rows)
    metrics = []
    for source, valid_df in (("adverse_events", valid_ae), ("drug_recalls", valid_rec),
                             ("hospitals", hospitals)):
        rows_in = bronze[source].count()
        rows_passed = valid_df.count()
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
    for source, key, valid_df in (
        ("adverse_events", "safety_report_id", valid_ae),
        ("drug_recalls", "recall_number", valid_rec),
        ("hospitals", "facility_id", hospitals),
    ):
        invalid = silver[source].join(
            valid_df.select(key).distinct(), on=key, how="left_anti")
        if invalid.isEmpty():
            continue
        # ``to_json`` over an explicit struct of the Silver columns (never
        # ``struct("*")``, and never on a STRING column).
        payload_cols = silver[source].columns
        payload_expr = (
            F.to_json(F.struct(*[F.col(c) for c in payload_cols]))
            if payload_cols else F.lit("null")
        )
        quarantine_df = invalid.select(
            F.lit(source).alias("source"),
            F.col(key).cast("string").alias("natural_key"),
            F.lit(f"{source}_missing_key_or_required_fields").alias("failed_rules"),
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
    print(json.dumps({"batch_id": args.batch_id, "catalog": catalog,
                      "status": "success", "dq": dq_rows}, default=str))
    return 0


if __name__ == "__main__":
    rc = main()
    if rc != 0:
        sys.exit(rc)
