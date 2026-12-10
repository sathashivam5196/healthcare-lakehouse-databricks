"""Offline checks for Databricks-mode helpers and emitted artifacts."""

from pathlib import Path

from src.ingestion.databricks_mode import batch_paths, to_ndjson_bytes
from src.transformations.gold import gold_ddl
from src.transformations.silver import scd2_merge_sql

ROOT = Path(__file__).resolve().parents[1]


def test_batch_paths_and_ndjson():
    data, manifest = batch_paths("/Volumes/healthcare_dev/landing/raw_files/",
                                 "hospitals", "b1")
    assert data.endswith("hospitals/b1.ndjson")
    assert manifest.endswith("hospitals/b1.manifest.json")
    assert to_ndjson_bytes([{"a": 1}, {"b": 2}]) == b'{"a": 1}\n{"b": 2}\n'
    assert to_ndjson_bytes([]) == b""


def test_gold_ddl_uses_liquid_clustering():
    ddl = "\n".join(gold_ddl("healthcare_dev"))
    for table in ("dim_hospital", "dim_drug", "dim_date",
                  "fact_adverse_events_daily", "fact_drug_recalls",
                  "gold_exec_kpis"):
        assert table in ddl
    assert "CLUSTER BY" in ddl
    assert "healthcare_dev.gold" in ddl


def test_scd2_sql_is_merge_into():
    sql = "\n".join(scd2_merge_sql("healthcare_prod", "2026-12-11"))
    assert "MERGE INTO healthcare_prod.silver.silver_hospitals_scd2" in sql
    assert "is_current = FALSE" in sql


def test_bundle_and_sql_files_exist():
    assert (ROOT / "databricks.yml").exists()
    assert (ROOT / "resources" / "healthcare_daily_job.yml").exists()
    queries = (ROOT / "sql" / "gold_analytics_queries.sql").read_text(encoding="utf-8")
    assert queries.count("SELECT") >= 5
    assert "gold_exec_kpis" in queries
    bundle = (ROOT / "databricks.yml").read_text(encoding="utf-8")
    assert "healthcare_dev" in bundle and "healthcare_prod" in bundle
    job = (ROOT / "resources" / "healthcare_daily_job.yml").read_text(encoding="utf-8")
    assert "0 0 2 * * ?" in job  # 02:00 UTC daily
    assert "environment_key: Default" in job  # serverless
