"""Bronze layer for Databricks (PySpark / Delta, Unity Catalog).

Append-only Delta tables with ``_batch_id``, ``_ingested_at``, ``_source``,
``_payload_hash`` and ``_raw_payload``. ``_raw_payload`` is always a STRING
holding one raw NDJSON line (see ``ensure_raw_payload``): Silver parses it
with ``from_json``. Idempotency: rows whose payload hash already exists in
the target (or repeats inside the batch) are dropped before append, so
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

# Exact Bronze Delta schema (see ``bronze_ddl``). ``prepared`` frames are
# narrowed to these columns before ``saveAsTable`` so the write aligns with
# the pre-created table instead of drifting it via ``mergeSchema``.
BRONZE_COLUMNS = ("_batch_id", "_ingested_at", "_source", "_payload_hash", "_raw_payload")


def _field_type_name(field) -> str:
    """Lower-case Spark type name for a StructField (real or fake).

    Prefer the type's class name (``StringType``, ``StructType``, ...) --
    ``simpleString()`` of a struct *containing* a string field also
    contains the word "string", so it cannot be substring-matched safely.
    """
    data_type = getattr(field, "dataType", None)
    if data_type is None:
        return ""
    if isinstance(data_type, str):
        return data_type.lower()
    class_name = type(data_type).__name__.lower()
    if class_name.endswith("type"):
        return class_name
    for attr in ("simpleString", "typeName"):
        method = getattr(data_type, attr, None)
        if callable(method):
            try:
                return str(method()).lower()
            except Exception:  # noqa: BLE001 - fall through to class name
                continue
    return class_name


def _is_string_column(df: DataFrame, name: str) -> bool:
    """True if ``name`` exists on ``df`` and is a STRING column.

    ``to_json`` must never be applied to a STRING (Spark raises
    ``DATATYPE_MISMATCH.INVALID_JSON_SCHEMA``), so callers need this check
    before wrapping a column in ``to_json``. When no schema metadata is
    available, a present ``_raw_payload`` is treated as STRING -- the text
    (NDJSON line) path is the only producer of that column.
    """
    fields = getattr(getattr(df, "schema", None), "fields", None)
    if fields:
        for field in fields:
            if getattr(field, "name", None) == name:
                type_name = _field_type_name(field)
                return type_name in ("string", "stringtype") \
                    or type_name.startswith("varchar")
        return False
    return name in getattr(df, "columns", [])


def ensure_raw_payload(df: DataFrame) -> DataFrame:
    """Return ``df`` with ``_raw_payload`` guaranteed to be a STRING column.

    * already a STRING ``_raw_payload`` (``spark.read.text`` path): keep the
      line as-is (identity cast only) -- never ``to_json`` a string;
    * a non-STRING ``_raw_payload``: serialise that one column with
      ``to_json``;
    * a ``value`` STRING column (raw ``spark.read.text`` output): trimmed
      lines become ``_raw_payload``;
    * anything else (e.g. a ``spark.read.json`` frame): ``to_json`` over an
      explicit struct of the frame's columns.
    """
    from pyspark.sql import functions as F

    if "_raw_payload" in df.columns:
        if _is_string_column(df, "_raw_payload"):
            return df.withColumn("_raw_payload", F.col("_raw_payload").cast("string"))
        return df.withColumn("_raw_payload", F.to_json(F.col("_raw_payload")))
    if "value" in df.columns and _is_string_column(df, "value"):
        return df.withColumn("_raw_payload", F.trim(F.col("value")))
    if not df.columns:
        return df
    payload = F.to_json(F.struct(*[F.col(c) for c in df.columns]))
    return df.withColumn("_raw_payload", payload)


def payload_hash_expr(df: DataFrame | None = None):
    """Spark expression: sha2 directly over the ``_raw_payload`` STRING.

    ``_raw_payload`` is a STRING by the time this runs (see
    ``ensure_raw_payload``), so it must NOT be wrapped in ``to_json`` again
    -- Spark rejects ``to_json`` on a STRING input. The optional ``df``
    argument only preserves the old struct-column behaviour for callers
    that hand us a still-non-STRING ``_raw_payload``.
    """
    from pyspark.sql import functions as F

    if df is not None and "_raw_payload" in df.columns \
            and not _is_string_column(df, "_raw_payload"):
        return F.sha2(F.to_json(F.col("_raw_payload")), 256)
    return F.sha2(F.col("_raw_payload"), 256)


def add_audit_columns(df: DataFrame, batch_id: str, source: str) -> DataFrame:
    """Add Bronze audit columns and narrow to the exact Bronze schema."""
    from pyspark.sql import functions as F

    prepared = ensure_raw_payload(df)
    prepared = (
        prepared.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(source))
        .withColumn("_payload_hash", payload_hash_expr(prepared))
        # Drop blank/whitespace-only lines (e.g. a trailing newline or a
        # wholly empty NDJSON file) before they can land in Bronze.
        .filter(F.col("_raw_payload").isNotNull()
                & (F.length(F.trim(F.col("_raw_payload"))) > 0))
    )
    return prepared.select(*BRONZE_COLUMNS)


def ingest_batch(
    spark: SparkSession,
    df: DataFrame,
    catalog: str,
    source: str,
    batch_id: str,
) -> int:
    """Append ``df`` to a Bronze Delta table, deduped by payload hash.

    Empty inputs (no columns, or 0 rows -- e.g. hospitals when CMS returns
    HTTP 403 and an empty NDJSON file is uploaded) skip the Bronze write
    cleanly and return 0. The Bronze tables themselves are created up front
    by ``bronze_ddl`` in the job entrypoint, so downstream Silver reads of
    an untouched table still see the full Bronze schema with 0 rows.
    """
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None) or df.isEmpty():
        return 0

    table = f"{catalog}.bronze.{BRONZE_TABLES[source]}"
    prepared = add_audit_columns(df, batch_id, source)
    if prepared.isEmpty():
        return 0
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
    prepared = prepared.dropDuplicates(["_payload_hash"])

    exists = spark.catalog.tableExists(table)
    if exists:
        existing_hashes = spark.table(table).select("_payload_hash").distinct()
        prepared = prepared.join(
            existing_hashes, on="_payload_hash", how="left_anti")
    if prepared.isEmpty():
        # Everything was a duplicate; Bronze already holds this batch.
        return (spark.table(table).filter(F.col("_batch_id") == batch_id).count()
                if exists else 0)
    (
        prepared.write.format("delta")
        .mode("append")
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
