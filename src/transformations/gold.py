"""Gold star schema for Databricks (Delta + Liquid Clustering).

Tables: ``dim_hospital``, ``dim_drug``, ``dim_date``,
``fact_adverse_events_daily``, ``fact_drug_recalls``, ``gold_exec_kpis``.
Liquid Clustering (``CLUSTER BY``) replaces manual partitioning -- it works
on serverless/Free workspaces and adapts as query patterns evolve.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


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
            event_count BIGINT, serious_count BIGINT)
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


def build_gold(spark: SparkSession, catalog: str) -> None:  # pragma: no cover
    """Rebuild Gold from Silver (daily job; volumes here are modest)."""
    for stmt in gold_ddl(catalog):
        spark.sql(stmt)
    s, g = f"{catalog}.silver", f"{catalog}.gold"
    spark.sql(f"CREATE OR REPLACE TABLE {g}.dim_hospital AS "
              "SELECT facility_id, facility_name, city, state, zip_code, county, "
              f"hospital_type, hospital_owner, emergency_service, overall_rating "
              f"FROM {s}.silver_hospitals")
    spark.sql(f"CREATE OR REPLACE TABLE {g}.dim_drug AS "
              f"SELECT DISTINCT drug_name FROM {s}.silver_adverse_events "
              "WHERE drug_name IS NOT NULL")
    spark.sql(
        f"""CREATE OR REPLACE TABLE {g}.dim_date AS
            SELECT CAST(DATE_FORMAT(d, 'yyyyMMdd') AS INT) AS date_key, d AS full_date,
                   YEAR(d) AS year, MONTH(d) AS month, DAY(d) AS day,
                   DATE_FORMAT(d, 'yyyy-MM') AS year_month, DAYOFWEEK(d) AS iso_weekday
            FROM (
              SELECT EXPLODE(SEQUENCE(
                (SELECT MIN(event_date) FROM {s}.silver_adverse_events),
                (SELECT MAX(event_date) FROM {s}.silver_adverse_events),
                INTERVAL 1 DAY)) AS d
            )"""
    )
    spark.sql(
        f"""CREATE OR REPLACE TABLE {g}.fact_adverse_events_daily AS
            SELECT event_date, drug_name, primary_reaction, COUNT(*) AS event_count,
                   SUM(CASE WHEN is_serious THEN 1 ELSE 0 END) AS serious_count
            FROM {s}.silver_adverse_events
            GROUP BY event_date, drug_name, primary_reaction"""
    )
    spark.sql(
        f"""CREATE OR REPLACE TABLE {g}.fact_drug_recalls AS
            SELECT recall_number, event_date, classification, state, status,
                   recalling_firm, product_description
            FROM {s}.silver_drug_recalls"""
    )
