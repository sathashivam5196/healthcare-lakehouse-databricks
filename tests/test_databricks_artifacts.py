"""Offline checks for Databricks-mode helpers and emitted artifacts."""

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.ingestion.config import Settings
from src.ingestion.databricks_mode import (
    DatabricksModeError,
    _find_job_id,
    batch_paths,
    to_ndjson_bytes,
    upload_and_run,
)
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


def test_bundle_uses_include_and_env_auth():
    bundle = (ROOT / "databricks.yml").read_text(encoding="utf-8").replace("\r\n", "\n")
    # Job pulled in via a top-level include glob, not an invalid `file:` ref.
    assert "include:\n  - resources/*.yml" in bundle
    assert "file: ./resources/healthcare_daily_job.yml" not in bundle
    # Interpolation is unsupported for workspace.host; the CLI must fall
    # back to the DATABRICKS_HOST / DATABRICKS_TOKEN environment variables.
    # (prod may still set workspace.root_path, which production mode requires.)
    assert "${env.DATABRICKS_HOST}" not in bundle
    assert "host:" not in bundle


def test_job_file_wraps_job_and_is_serverless():
    job = (ROOT / "resources" / "healthcare_daily_job.yml").read_text(
        encoding="utf-8").replace("\r\n", "\n")
    assert "resources:\n  jobs:\n    healthcare_daily_job:" in job
    # ${var.*} is the bundle-variable substitution; it resolves at deploy
    # time to the target's catalog/landing_volume (quoted = YAML string).
    assert '"${var.catalog}"' in job
    assert '"${var.landing_volume}"' in job
    # Free Edition serverless: an environment spec, and no cluster fields
    # (which serverless compute does not support).
    assert "environments:" in job and "environment_version:" in job
    for field in ("job_cluster_key:", "job_clusters:", "spark_version:",
                  "node_type_id:", "driver_node_type_id:", "num_workers:",
                  "autoscale:", "data_security_mode:", "runtime_engine:",
                  "custom_tags:", "spark_conf:", "enable_elastic_disk:"):
        assert field not in job, field


class _FakeJobs:
    def __init__(self, jobs):
        self._jobs = jobs
        self.run_now_calls = []

    def list(self, name=None):
        # Mirror the Jobs API: the name filter is exact (case-insensitive).
        if name is not None:
            return [j for j in self._jobs if j.name == name]
        return list(self._jobs)

    def run_now(self, job_id, job_parameters):
        self.run_now_calls.append({"job_id": job_id, "job_parameters": job_parameters})
        return SimpleNamespace(run_id=99)

    def get_run(self, run_id):
        state = SimpleNamespace(
            life_cycle_state=SimpleNamespace(name="TERMINATED"),
            result_state=SimpleNamespace(name="SUCCESS"))
        return SimpleNamespace(state=state)


class _FakeWorkspace:
    def __init__(self, jobs):
        self.jobs = _FakeJobs(jobs)
        self.files = SimpleNamespace(upload=lambda *a, **kw: None)


def _job(name, job_id):
    return SimpleNamespace(name=name, job_id=job_id)


def test_find_job_id_matches_exact_name():
    ws = _FakeWorkspace([_job("other_job", 1), _job("healthcare_daily_job", 7)])
    assert _find_job_id(ws, "healthcare_daily_job") == "7"


def test_find_job_id_matches_bundle_dev_prefixed_name():
    ws = _FakeWorkspace([
        _job("other healthcare_daily_job", 1),
        _job("healthcare_daily_job_v2", 2),
        _job("[dev alice@example.com] healthcare_daily_job", 42),
    ])
    assert _find_job_id(ws, "healthcare_daily_job") == "42"


def test_find_job_id_resolves_dab_prefixed_name_when_no_exact_match():
    ws = _FakeWorkspace([
        _job("healthcare_daily_job_v2", 2),
        _job("[dev bob@example.com] healthcare_daily_job", 42),
    ])
    assert _find_job_id(ws, "healthcare_daily_job") == "42"


def test_find_job_id_prefers_exact_name_over_dab_prefixed_name():
    ws = _FakeWorkspace([
        _job("[dev bob@example.com] healthcare_daily_job", 42),
        _job("healthcare_daily_job", 7),
    ])
    assert _find_job_id(ws, "healthcare_daily_job") == "7"


def test_find_job_id_returns_none_without_match():
    ws = _FakeWorkspace([
        _job("[dev alice@example.com] healthcare_daily_job_v2", 2),
        _job("other_job", 3),
    ])
    assert _find_job_id(ws, "healthcare_daily_job") is None


def test_upload_and_run_finds_dev_prefixed_job_without_job_id():
    settings = Settings(
        databricks_host="https://dbc.example.com", databricks_token="token",
        databricks_job_id="", databricks_job_name="healthcare_daily_job")
    ws = _FakeWorkspace([_job("[dev alice@example.com] healthcare_daily_job", 42)])
    result = upload_and_run(
        settings, {"hospitals": [{"a": 1}]}, "b1", date(2026, 12, 11),
        poll_interval_seconds=1, sleep=lambda _: None, workspace=ws)
    assert result["job_id"] == 42
    assert result["status"] == "success"
    assert ws.jobs.run_now_calls[0]["job_id"] == 42


def test_upload_and_run_without_matching_job_raises():
    settings = Settings(
        databricks_host="https://dbc.example.com", databricks_token="token",
        databricks_job_id="", databricks_job_name="healthcare_daily_job")
    ws = _FakeWorkspace([_job("other_job", 3)])
    with pytest.raises(DatabricksModeError, match="healthcare_daily_job"):
        upload_and_run(
            settings, {"hospitals": [{"a": 1}]}, "b1", date(2026, 12, 11),
            poll_interval_seconds=1, sleep=lambda _: None, workspace=ws)
