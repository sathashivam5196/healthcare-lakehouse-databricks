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


def _hospital_row_hash(spark, df):  # pragma: no cover - Databricks only
    from pyspark.sql import functions as F

    from src.transformations.silver import TRACKED_HOSPITAL_COLS

    tracked = F.to_json(F.struct(*[F.col(c) for c in TRACKED_HOSPITAL_COLS]))
    return df.withColumn("row_hash", F.sha2(tracked, 256))


def main(argv: list[str] | None = None) -> int:  # pragma: no cover - Databricks only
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

    # Bronze
    for source in ("adverse_events", "drug_recalls", "hospitals"):
        path = f"{landing}/{source}/{args.batch_id}.ndjson"
        raw = spark.read.json(path)
        ingest_batch(spark, raw, catalog, source, args.batch_id)

    # Silver (standardise Bronze of this batch; DQ split to quarantine)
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

    hospitals = _hospital_row_hash(spark, silver["hospitals"].filter(
        F.col("facility_id").isNotNull() & F.col("facility_name").isNotNull()
        & F.length(F.col("state")) == 2))
    (hospitals.drop(columns=["row_hash"]).write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_hospitals"))
    # MERGE close-changed must see the new row_hash on the staging table:
    (hospitals.write.format("delta").mode("overwrite")
     .saveAsTable(f"{catalog}.silver.silver_hospitals_staging"))
    for stmt in scd2_merge_sql(catalog, args.batch_date):
        if stmt.strip() and not stmt.strip().startswith("--"):
            spark.sql(stmt.replace("silver.silver_hospitals s",
                                   "silver.silver_hospitals_staging s"))

    # DQ metrics (invalid = silver rows excluded above vs bronze batch rows)
    metrics = []
    for source, valid_df in (("adverse_events", valid_ae), ("drug_recalls", valid_rec),
                             ("hospitals", hospitals)):
        rows_in = bronze[source].count()
        rows_passed = valid_df.count()
        metrics.append((args.batch_id, source, f"{source}_standard",
                        rows_in, rows_passed, rows_in - rows_passed))
    dq_rows = [
        (b, s_, r, "error", int(i), int(p), int(f)) for (b, s_, r, i, p, f) in metrics
    ]
    dq_df = spark.createDataFrame(
        dq_rows,
        "batch_id STRING, source STRING, rule STRING, severity STRING, "
        "rows_in BIGINT, rows_passed BIGINT, rows_failed BIGINT",
    ).withColumn("evaluated_at", F.current_timestamp())
    (dq_df.write.format("delta").mode("append")
     .saveAsTable(f"{catalog}.ops.ops_dq_results"))

    # Quarantine: standardised rows excluded by the DQ filters above.
    for source, key, valid_df in (
        ("adverse_events", "safety_report_id", valid_ae),
        ("drug_recalls", "recall_number", valid_rec),
        ("hospitals", "facility_id", hospitals),
    ):
        invalid = silver[source].join(
            valid_df.select(key).distinct(), on=key, how="left_anti")
        quarantine_df = invalid.select(
            F.lit(source).alias("source"),
            F.col(key).cast("string").alias("natural_key"),
            F.lit(f"{source}_missing_key_or_required_fields").alias("failed_rules"),
            F.to_json(F.struct("*")).alias("payload_json"),
            F.lit(args.batch_id).alias("batch_id"),
            F.current_timestamp().alias("quarantined_at"),
        )
        (quarantine_df.write.format("delta").mode("append")
         .saveAsTable(f"{catalog}.silver.silver_quarantine"))

    build_gold(spark, catalog)
    spark.sql(f"""
        INSERT INTO {catalog}.gold.gold_exec_kpis
        SELECT '{args.batch_id}' AS batch_id, DATE('{args.batch_date}') AS metric_date,
               m.metric_name, m.metric_value FROM (
          SELECT 'adverse_events_total' AS metric_name,
                 COUNT(*) AS metric_value FROM {catalog}.silver.silver_adverse_events
          UNION ALL SELECT 'serious_adverse_events',
                 COUNT_IF(is_serious) FROM {catalog}.silver.silver_adverse_events
          UNION ALL SELECT 'drug_recalls_total',
                 COUNT(*) FROM {catalog}.silver.silver_drug_recalls
          UNION ALL SELECT 'class_i_recalls',
                 COUNT_IF(classification = 'Class I')
                   FROM {catalog}.silver.silver_drug_recalls
          UNION ALL SELECT 'hospitals_total',
                 COUNT(*) FROM {catalog}.silver.silver_hospitals
          UNION ALL SELECT 'avg_hospital_rating',
                 COALESCE(AVG(overall_rating), 0)
                   FROM {catalog}.silver.silver_hospitals
          UNION ALL SELECT 'quarantined_rows',
                 COUNT(*) FROM {catalog}.silver.silver_quarantine
        ) m
    """)
    print(json.dumps({"batch_id": args.batch_id, "catalog": catalog,
                      "status": "success", "dq": dq_rows}, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
