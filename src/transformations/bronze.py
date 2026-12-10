"""Bronze layer for Databricks (PySpark / Delta, Unity Catalog).

Append-only Delta tables with ``_batch_id``, ``_ingested_at``, ``_source``
and ``_payload_hash``. Idempotency: rows whose payload hash already exists
in the target (or repeats inside the batch) are dropped before append, so
re-running a day's job is a no-op. PySpark is imported lazily -- this module
is importable (and lintable) on a laptop without Spark installed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

BRONZE_TABLES = {
    "adverse_events": "raw_adverse_events",
    "drug_recalls": "raw_drug_recalls",
    "hospitals": "raw_hospitals",
}


def payload_hash_expr():  # pragma: no cover - exercised on Databricks
    """Spark expression: sha2 over canonical stringified payload."""
    from pyspark.sql import functions as F

    return F.sha2(F.to_json(F.col("_raw_payload")), 256)


def add_audit_columns(df: DataFrame, batch_id: str, source: str) -> DataFrame:  # pragma: no cover
    from pyspark.sql import functions as F

    return (
        df.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(source))
        .withColumn("_payload_hash", payload_hash_expr())
    )


def ingest_batch(  # pragma: no cover - exercised on Databricks
    spark: SparkSession,
    df: DataFrame,
    catalog: str,
    source: str,
    batch_id: str,
) -> int:
    """Append ``df`` to a Bronze Delta table, deduped by payload hash."""
    from pyspark.sql import functions as F

    table = f"{catalog}.bronze.{BRONZE_TABLES[source]}"
    prepared = add_audit_columns(df.withColumnRenamed("_raw_payload", "_raw_payload")
                                 if "_raw_payload" in df.columns
                                 else df.withColumn("_raw_payload", F.to_json(F.struct("*"))),
                                 batch_id, source)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
    prepared = prepared.dropDuplicates(["_payload_hash"])

    exists = spark.catalog.tableExists(table)
    if exists:
        existing_hashes = spark.table(table).select("_payload_hash").distinct()
        prepared = prepared.join(
            existing_hashes, on="_payload_hash", how="left_anti")
    (
        prepared.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(table)
    )
    return spark.table(table).filter(F.col("_batch_id") == batch_id).count()


def bronze_ddl(catalog: str) -> list[str]:
    """DDL for Bronze tables (Delta, liquid-clustering ready)."""
    out = [
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.landing",
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze",
    ]
    for table in BRONZE_TABLES.values():
        out.append(
            f"CREATE TABLE IF NOT EXISTS {catalog}.bronze.{table} ("
            "_batch_id STRING, _ingested_at TIMESTAMP, _source STRING, "
            "_payload_hash STRING, _raw_payload STRING) "
            "USING DELTA CLUSTER BY (_batch_id)"
        )
    return out
