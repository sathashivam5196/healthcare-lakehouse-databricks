"""Silver layer for Databricks (PySpark): standardise, DQ, SCD Type 2.

DQ routing mirrors ``src.quality.dq_checks`` (local engine): rows failing an
error rule go to ``silver.silver_quarantine`` with rule names, metrics go to
``ops.ops_dq_results``. Hospitals use SCD Type 2 via ``MERGE INTO`` on a
tracked-column hash -- changed hospitals close the prior version
(``valid_to`` = day before the new version) and insert a new current row.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

TRACKED_HOSPITAL_COLS = (
    "facility_name", "address", "city", "state", "zip_code", "county",
    "hospital_type", "hospital_owner", "emergency_service", "overall_rating",
)


def flatten_adverse(df: DataFrame) -> DataFrame:  # pragma: no cover
    from pyspark.sql import functions as F

    return df.select(
        F.col("safetyreportid").alias("safety_report_id"),
        F.to_date(F.col("receivedate"), "yyyyMMdd").alias("event_date"),
        F.upper(F.col("patient.drug")[0]["medicinalproduct"]).alias("drug_name"),
        F.transform(F.col("patient.reaction"),
                    lambda r: F.upper(r["reactionmeddrapt"])).alias("reactions"),
        F.upper(F.col("patient.reaction")[0]["reactionmeddrapt"])
        .alias("primary_reaction"),
        F.col("serious").isin("1", "2").alias("is_serious"),
        (F.col("seriousnessdeath") == "1").alias("seriousness_death"),
        F.col("patient.patientsex").alias("patient_sex"),
        F.col("primarysource.reportercountry").alias("reporter_country"),
    )


def flatten_recalls(df: DataFrame) -> DataFrame:  # pragma: no cover
    from pyspark.sql import functions as F

    return df.select(
        F.col("recall_number"),
        F.to_date(F.col("report_date"), "yyyyMMdd").alias("event_date"),
        F.to_date(F.col("recall_initiation_date"), "yyyyMMdd").alias("initiation_date"),
        F.col("classification"), F.col("status"), F.col("recalling_firm"),
        F.col("product_description"), F.col("reason_for_recall"),
        F.upper(F.col("state")).alias("state"), F.col("city"),
        F.col("distribution_pattern"), F.col("product_type"),
        F.col("voluntary_mandated"),
    )


def flatten_hospitals(df: DataFrame) -> DataFrame:  # pragma: no cover
    from pyspark.sql import functions as F

    rating = F.col("`Hospital overall rating`")
    return df.select(
        F.col("`Facility ID`").alias("facility_id"),
        F.col("`Facility Name`").alias("facility_name"),
        F.col("Address").alias("address"),
        F.col("City").alias("city"),
        F.upper(F.col("State")).alias("state"),
        F.col("`ZIP Code`").alias("zip_code"),
        F.col("`County/Parish`").alias("county"),
        F.col("`Hospital Type`").alias("hospital_type"),
        F.col("`Hospital Ownership`").alias("hospital_owner"),
        F.col("`Emergency Services`").alias("emergency_service"),
        F.when(rating.isin("1", "2", "3", "4", "5"), F.col(rating).cast("int"))
        .alias("overall_rating"),
    )


def scd2_merge_sql(catalog: str, batch_date: str) -> list[str]:
    """MERGE INTO statements for SCD2 (run in order: close changed, insert new)."""
    target = f"{catalog}.silver.silver_hospitals_scd2"
    hash_note = (
        "-- row_hash maintained by the job: sha256 of tracked columns "
        f"{TRACKED_HOSPITAL_COLS} (see databricks_main._hospital_row_hash)"
    )
    return [
        hash_note,
        f"""
        MERGE INTO {target} t
        USING {catalog}.silver.silver_hospitals s
          ON t.facility_id = s.facility_id AND t.is_current = TRUE
        WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
          t.valid_to = DATE('{batch_date}') - INTERVAL 1 DAY,
          t.is_current = FALSE
        """,
        f"""
        MERGE INTO {target} t
        USING {catalog}.silver.silver_hospitals s
          ON t.facility_id = s.facility_id AND t.is_current = TRUE
        WHEN NOT MATCHED THEN INSERT (
          facility_id, facility_name, address, city, state, zip_code, county,
          hospital_type, hospital_owner, emergency_service, overall_rating,
          row_hash, valid_from, valid_to, is_current)
        VALUES (
          s.facility_id, s.facility_name, s.address, s.city, s.state, s.zip_code,
          s.county, s.hospital_type, s.hospital_owner, s.emergency_service,
          s.overall_rating, s.row_hash, DATE('{batch_date}'), NULL, TRUE)
        """,
    ]


def silver_ddl(catalog: str) -> list[str]:
    s = f"{catalog}.silver"
    return [
        f"CREATE SCHEMA IF NOT EXISTS {s}",
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_quarantine (
            source STRING, natural_key STRING, failed_rules STRING,
            payload_json STRING, batch_id STRING, quarantined_at TIMESTAMP)
            USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.ops_dq_results (
            batch_id STRING, source STRING, rule STRING, severity STRING,
            rows_in BIGINT, rows_passed BIGINT, rows_failed BIGINT,
            evaluated_at TIMESTAMP) USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_hospitals_scd2 (
            facility_id STRING, facility_name STRING, address STRING,
            city STRING, state STRING, zip_code STRING, county STRING,
            hospital_type STRING, hospital_owner STRING,
            emergency_service STRING, overall_rating INT, row_hash STRING,
            valid_from DATE, valid_to DATE, is_current BOOLEAN)
            USING DELTA CLUSTER BY (facility_id, valid_from)""",
    ]
