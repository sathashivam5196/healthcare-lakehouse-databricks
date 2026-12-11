"""Gold star schema for Databricks (Delta + Liquid Clustering).

Tables: ``dim_hospital``, ``dim_drug``, ``dim_date``,
``fact_adverse_events_daily``, ``fact_drug_recalls``, ``gold_exec_kpis``.
Liquid Clustering (``CLUSTER BY``) replaces manual partitioning -- it works
on serverless/Free workspaces and adapts as query patterns evolve.

ANSI safety (Serverless ``spark.sql.ansi.enabled=true``): every numeric
cast uses ``TRY_CAST`` and every ratio uses ``TRY_DIVIDE`` (NULL instead of
``DIVIDE_BY_ZERO`` when the denominator is 0), so a 0-row Silver input --
e.g. an empty ``silver_hospitals`` after a CMS 403 -- produces empty Gold
tables instead of failing the job. The ``dim_date`` spine is additionally
bounded (floor 1990-01-01, at most ~40 years -- see ``DIM_DATE_MAX_DAYS``),
mirroring local mode, so an outlier date cannot explode ``SEQUENCE``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

# ``dim_date`` spine bounds, mirroring local DuckDB mode
# (``local_duckdb.run_gold``): never start before 1990-01-01 and never
# span more than ~40 years of daily rows, so one outlier Silver date
# cannot explode the ``SEQUENCE`` spine.
DIM_DATE_FLOOR = "1990-01-01"
DIM_DATE_MAX_DAYS = 365 * 40


def gold_ddl(catalog: str) -> list[str]:
    g = f"{catalog}.gold"
    return [
        f"CREATE SCHEMA IF NOT EXISTS {g}",
        f"""CREATE TABLE IF NOT EXISTS {g}.dim_hospital (
            facility_id STRING, facility_name STRING, city STRING, state STRING,
            zip_code STRING, county STRING, hospital_type STRING,
            hospital_owner STRING, emergency_service STRING,
            overall_rating INT)
            USING DELTA CLUSTER BY (state, overall_rating)""",
        f"""CREATE TABLE IF NOT EXISTS {g}.dim_drug (drug_name STRING)
            USING DELTA CLUSTER BY (drug_name)""",
        f"""CREATE TABLE IF NOT EXISTS {g}.dim_date (
            date_key INT, full_date DATE, year INT, month INT, day INT,
            year_month STRING, iso_weekday INT)
            USING DELTA CLUSTER BY (year_month)""",
        f"""CREATE TABLE IF NOT EXISTS {g}.fact_adverse_events_daily (
            event_date DATE, drug_name STRING, primary_reaction STRING,
            event_count BIGINT, serious_count BIGINT, serious_pct DOUBLE)
            USING DELTA CLUSTER BY (event_date, drug_name)""",
        f"""CREATE TABLE IF NOT EXISTS {g}.fact_drug_recalls (
            recall_number STRING, event_date DATE, classification STRING,
            state STRING, status STRING, recalling_firm STRING,
            product_description STRING)
            USING DELTA CLUSTER BY (event_date, classification)""",
        f"""CREATE TABLE IF NOT EXISTS {g}.gold_exec_kpis (
            batch_id STRING, metric_date DATE, metric_name STRING,
            metric_value DOUBLE)
            USING DELTA CLUSTER BY (metric_date, metric_name)""",
    ]


def build_gold(spark: SparkSession, catalog: str) -> None:
    """Rebuild Gold from Silver (daily job; volumes here are modest).

    Every statement is safe on 0-row Silver inputs: the SELECTs simply
    produce empty Gold tables (Silver tables are pre-created by
    ``silver_ddl`` with concrete types, so even an empty ``silver_hospitals``
    / ``silver_adverse_events`` keeps its schema), and ``dim_date`` below
    guards its MIN/MAX bounds instead of feeding NULLs into ``SEQUENCE``.
    Numeric conversions are ANSI-safe: ``TRY_CAST`` for the ``dim_date``
    key and ``TRY_DIVIDE`` (coalesced to 0) for the serious-event
    percentage, so no statement raises ``DIVIDE_BY_ZERO`` / a cast error
    on an empty input. ``dim_hospital`` is a pure passthrough of the
    already-INT Silver rating -- no cast or division -- so a 0-row
    ``silver_hospitals`` simply yields a 0-row dimension.
    """
    for stmt in gold_ddl(catalog):
        spark.sql(stmt)
    s, g = f"{catalog}.silver", f"{catalog}.gold"
    # dim_hospital: ANSI-safe passthrough (no cast/division on the already
    # INT Silver rating), so 0-row silver_hospitals -> 0-row dim_hospital.
    spark.sql(f"CREATE OR REPLACE TABLE {g}.dim_hospital AS "
              "SELECT facility_id, facility_name, city, state, zip_code, county, "
              f"hospital_type, hospital_owner, emergency_service, overall_rating "
              f"FROM {s}.silver_hospitals")
    spark.sql(f"CREATE OR REPLACE TABLE {g}.dim_drug AS "
              f"SELECT DISTINCT drug_name FROM {s}.silver_adverse_events "
              "WHERE drug_name IS NOT NULL")
    # Empty adverse events => MIN/MAX(event_date) are NULL; the bounds CTE
    # filters those out so SEQUENCE/EXPLODE never see NULL bounds and
    # dim_date is simply empty instead of raising a NULL-type error.
    # DAYOFWEEK is Sunday=1..Saturday=7, so shift it to ISO (Mon=1..Sun=7),
    # matching ``date.isoweekday()`` in the local DuckDB pipeline.
    spark.sql(
        f"""CREATE OR REPLACE TABLE {g}.dim_date AS
            WITH bounds AS (
              SELECT MIN(event_date) AS mn, MAX(event_date) AS mx
              FROM {s}.silver_adverse_events
            ), bounded AS (
              SELECT GREATEST(mn, DATE '{DIM_DATE_FLOOR}') AS lo,
                     LEAST(mx,
                           GREATEST(mn, DATE '{DIM_DATE_FLOOR}')
                           + INTERVAL {DIM_DATE_MAX_DAYS} DAY) AS hi
              FROM bounds
              WHERE mn IS NOT NULL AND mx IS NOT NULL
            )
            SELECT TRY_CAST(DATE_FORMAT(d, 'yyyyMMdd') AS INT) AS date_key, d AS full_date,
                   YEAR(d) AS year, MONTH(d) AS month, DAY(d) AS day,
                   DATE_FORMAT(d, 'yyyy-MM') AS year_month,
                   CASE WHEN DAYOFWEEK(d) = 1 THEN 7
                        ELSE DAYOFWEEK(d) - 1 END AS iso_weekday
            FROM bounded
            LATERAL VIEW EXPLODE(SEQUENCE(lo, hi, INTERVAL 1 DAY)) t AS d
            WHERE lo IS NOT NULL AND hi IS NOT NULL"""
    )
    # TRY_DIVIDE guards the percentage ratio: a 0 denominator (only
    # reachable on a degenerate group) yields NULL instead of raising
    # DIVIDE_BY_ZERO under ANSI mode, and COALESCE turns that into 0.
    # An empty Silver table produces no groups at all -- an empty fact.
    spark.sql(
        f"""CREATE OR REPLACE TABLE {g}.fact_adverse_events_daily AS
            SELECT event_date, drug_name, primary_reaction, COUNT(*) AS event_count,
                   SUM(CASE WHEN is_serious THEN 1 ELSE 0 END) AS serious_count,
                   COALESCE(100.0 * TRY_DIVIDE(
                       SUM(CASE WHEN is_serious THEN 1 ELSE 0 END), COUNT(*)), 0.0)
                       AS serious_pct
            FROM {s}.silver_adverse_events
            GROUP BY event_date, drug_name, primary_reaction"""
    )
    spark.sql(
        f"""CREATE OR REPLACE TABLE {g}.fact_drug_recalls AS
            SELECT recall_number, event_date, classification, state, status,
                   recalling_firm, product_description
            FROM {s}.silver_drug_recalls"""
    )
