"""Regression tests for the audit Must-Fix Blockers / Quick Wins (#2-#6).

Covers: cumulative Databricks Silver across two batches, 0-row hospital
preservation, bounded ``dim_date`` SQL, Spark future-date quarantine with
explicit rule names, ``databricks_mode`` polling failure/timeout paths,
and the hardened workflow/job/licence artifacts.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.ingestion.config import Settings
from src.ingestion.databricks_mode import DatabricksModeError, upload_and_run
from src.transformations import databricks_main
from src.transformations.gold import DIM_DATE_FLOOR, DIM_DATE_MAX_DAYS, build_gold
from src.transformations.silver import (
    adverse_failed_rules,
    flatten_adverse,
    recall_failed_rules,
    silver_ddl,
    split_valid_invalid,
)
from tests.conftest import adverse_payload, hospital_payload, recall_payload
from tests.test_spark_transformations import (
    CATALOG,
    StringType,
    _bronze_df,
    _df,
    _fake_spark_env,
    _FakeSpark,
    _main_argv,
    _table_rows,
)

ROOT = Path(__file__).resolve().parents[1]


def _run_batch(spark, batch_id: str) -> None:
    with _fake_spark_env(spark):
        assert databricks_main.main(_main_argv(batch_id)) == 0


# --------------------------------------------------------------------------- #
# Cumulative Silver + empty-batch hospital preservation
# --------------------------------------------------------------------------- #
def test_cumulative_silver_preserved_across_two_batches_and_latest_wins():
    spark = _FakeSpark(text_lines={
        "adverse_events": [json.dumps(adverse_payload(safety_id="TEST-1"))],
        "drug_recalls": [json.dumps(recall_payload(number="D-001-2026"))],
        "hospitals": [json.dumps(hospital_payload(fid="111111"))],
    })
    _run_batch(spark, "b1")

    updated_recall = recall_payload(number="D-001-2026")
    updated_recall["status"] = "Completed"
    spark.text_lines = {
        "adverse_events": [json.dumps(adverse_payload(safety_id="TEST-2"))],
        "drug_recalls": [
            json.dumps(updated_recall),
            json.dumps(recall_payload(number="D-002-2026")),
        ],
        "hospitals": [],  # second day: CMS returned nothing (e.g. 403)
    }
    _run_batch(spark, "b2")

    adverse = _table_rows(spark, f"{CATALOG}.silver.silver_adverse_events")
    assert {r["safety_report_id"] for r in adverse} == {"TEST-1", "TEST-2"}

    recalls = _table_rows(spark, f"{CATALOG}.silver.silver_drug_recalls")
    assert {r["recall_number"] for r in recalls} == {"D-001-2026", "D-002-2026"}
    # Same natural key in batch 2 wins over batch 1 (latest _ingested_at /
    # _batch_id), without duplicating the recall number.
    d001 = next(r for r in recalls if r["recall_number"] == "D-001-2026")
    assert d001["status"] == "Completed"

    # 0-row hospitals batch must not wipe current Silver hospitals.
    hospitals = _table_rows(spark, f"{CATALOG}.silver.silver_hospitals")
    assert [r["facility_id"] for r in hospitals] == ["111111"]

    # Run metadata is recorded in Databricks mode too.
    runs = _table_rows(spark, f"{CATALOG}.ops.ops_pipeline_runs")
    assert {(r["batch_id"], r["mode"], r["status"]) for r in runs} == {
        ("b1", "databricks", "success"), ("b2", "databricks", "success")}


def test_zero_row_hospital_batch_preserves_scd2_staging_and_skips_merge():
    spark = _FakeSpark(text_lines={
        "adverse_events": [json.dumps(adverse_payload())],
        "drug_recalls": [json.dumps(recall_payload())],
        "hospitals": [json.dumps(hospital_payload(fid="222222"))],
    })
    _run_batch(spark, "h1")
    merges_after_h1 = [s for s in spark.sql_calls if "MERGE INTO" in s]
    assert len(merges_after_h1) == 2
    staging_after_h1 = _table_rows(
        spark, f"{CATALOG}.silver.silver_hospitals_staging")
    assert [r["facility_id"] for r in staging_after_h1] == ["222222"]

    spark.text_lines = {
        "adverse_events": [json.dumps(adverse_payload(safety_id="TEST-9"))],
        "drug_recalls": [],
        "hospitals": [],
    }
    _run_batch(spark, "h2")

    # No new MERGE, staging untouched, Silver hospitals preserved -- so the
    # Gold dim_hospital rebuild still reads the preserved Silver table.
    assert [s for s in spark.sql_calls if "MERGE INTO" in s] == merges_after_h1
    assert _table_rows(
        spark, f"{CATALOG}.silver.silver_hospitals_staging") == staging_after_h1
    assert [r["facility_id"] for r in _table_rows(
        spark, f"{CATALOG}.silver.silver_hospitals")] == ["222222"]
    assert any(
        "CREATE OR REPLACE TABLE" in s and "dim_hospital" in s
        and f"FROM {CATALOG}.silver.silver_hospitals" in s
        for s in spark.sql_calls)


def test_ops_pipeline_runs_ddl_matches_local_schema():
    ddl = "\n".join(silver_ddl(CATALOG))
    assert f"{CATALOG}.ops.ops_pipeline_runs" in ddl
    for col in ("batch_id", "started_at", "finished_at", "mode", "status",
                "sources_ok", "sources_failed", "bronze_rows", "silver_rows",
                "quarantined_rows", "detail_json"):
        assert col in ddl


# --------------------------------------------------------------------------- #
# Bounded dim_date
# --------------------------------------------------------------------------- #
def test_dim_date_spine_is_bounded_in_sql():
    assert DIM_DATE_FLOOR == "1990-01-01"
    assert DIM_DATE_MAX_DAYS == 365 * 40
    spark = _FakeSpark()
    build_gold(spark, CATALOG)
    dim_date_sql = next(
        s for s in spark.sql_calls if "CREATE OR REPLACE TABLE" in s
        and "dim_date" in s)
    assert "DATE '1990-01-01'" in dim_date_sql
    assert f"INTERVAL {365 * 40} DAY" in dim_date_sql
    assert "GREATEST(mn, DATE '1990-01-01')" in dim_date_sql
    assert "LEAST(mx," in dim_date_sql
    assert "mn IS NOT NULL AND mx IS NOT NULL" in dim_date_sql
    assert "SEQUENCE(lo, hi, INTERVAL 1 DAY)" in dim_date_sql
    assert "lo IS NOT NULL AND hi IS NOT NULL" in dim_date_sql


# --------------------------------------------------------------------------- #
# Spark DQ parity: future dates and explicit rule names
# --------------------------------------------------------------------------- #
def test_spark_dq_split_future_date_with_explicit_today():
    future = adverse_payload(safety_id="TEST-FUTURE")
    future["receivedate"] = "20261212"  # day after the explicit "today"
    lines = [json.dumps(adverse_payload()), json.dumps(future)]
    with _fake_spark_env(_FakeSpark()):
        flat = flatten_adverse(_bronze_df(lines))
        valid, invalid = split_valid_invalid(
            flat, adverse_failed_rules(today=date(2026, 12, 11)))
    assert [r["safety_report_id"] for r in valid._rows] == ["TEST-1"]
    assert [r["safety_report_id"] for r in invalid._rows] == ["TEST-FUTURE"]
    assert invalid._rows[0]["_failed_rules"] == "ae_future_event_date"


def test_spark_dq_recall_bad_classification_and_future_date():
    bad_class = recall_payload(number="D-BADCLASS-2026",
                               classification="Class IV")
    future = recall_payload(number="D-FUTURE-2026")
    future["report_date"] = "20990101"
    lines = [json.dumps(recall_payload()), json.dumps(bad_class),
             json.dumps(future)]
    with _fake_spark_env(_FakeSpark()):
        from src.transformations.silver import flatten_recalls

        flat = flatten_recalls(_bronze_df(lines))
        valid, invalid = split_valid_invalid(
            flat, recall_failed_rules(today=date(2026, 12, 11)))
    assert [r["recall_number"] for r in valid._rows] == ["D-001-2026"]
    rules = {r["recall_number"]: r["_failed_rules"] for r in invalid._rows}
    assert rules == {
        "D-BADCLASS-2026": "recall_bad_classification",
        "D-FUTURE-2026": "recall_future_event_date",
    }


def test_main_future_dated_rows_quarantined_with_rule_names():
    future_ae = adverse_payload(safety_id="TEST-FUTURE")
    future_ae["receivedate"] = "20990101"
    future_ae["transmissiondate"] = "20990101"
    future_rec = recall_payload(number="D-FUTURE-2026")
    future_rec["report_date"] = "20990101"
    spark = _FakeSpark(text_lines={
        "adverse_events": [json.dumps(adverse_payload()),
                           json.dumps(future_ae)],
        "drug_recalls": [json.dumps(recall_payload()),
                         json.dumps(future_rec)],
        "hospitals": [],
    })
    _run_batch(spark, "b-future")

    assert [r["safety_report_id"] for r in _table_rows(
        spark, f"{CATALOG}.silver.silver_adverse_events")] == ["TEST-1"]
    assert [r["recall_number"] for r in _table_rows(
        spark, f"{CATALOG}.silver.silver_drug_recalls")] == ["D-001-2026"]
    quarantine = _table_rows(spark, f"{CATALOG}.silver.silver_quarantine")
    by_key = {r["natural_key"]: r["failed_rules"] for r in quarantine}
    assert by_key == {
        "TEST-FUTURE": "ae_future_event_date",
        "D-FUTURE-2026": "recall_future_event_date",
    }


def test_deduplicate_latest_prefers_latest_ingested_at():
    from src.transformations.silver import deduplicate_latest

    rows = [
        {"k": "A", "_ingested_at": "2026-12-01", "_batch_id": "b1",
         "v": "old"},
        {"k": "A", "_ingested_at": "2026-12-02", "_batch_id": "b2",
         "v": "new"},
        {"k": "B", "_ingested_at": "2026-12-01", "_batch_id": "b1",
         "v": "only"},
    ]
    df = _df(rows, ("k", StringType), ("_ingested_at", StringType),
             ("_batch_id", StringType), ("v", StringType))
    with _fake_spark_env(_FakeSpark()):
        out = deduplicate_latest(df, "k")
    assert {r["k"]: r["v"] for r in out._rows} == {"A": "new", "B": "only"}
    assert "_dq_rn" not in out.columns


# --------------------------------------------------------------------------- #
# databricks_mode polling failure / timeout
# --------------------------------------------------------------------------- #
class _PollingJobs:
    def __init__(self, result_name):
        self._result_name = result_name

    def list(self, name=None):
        return [SimpleNamespace(name="healthcare_daily_job", job_id=7)]

    def run_now(self, job_id, job_parameters):
        return SimpleNamespace(run_id=5)

    def get_run(self, run_id):
        state = SimpleNamespace(
            life_cycle_state=SimpleNamespace(name="TERMINATED"),
            result_state=(
                SimpleNamespace(name=self._result_name) if self._result_name
                else None))
        return SimpleNamespace(state=state)


class _PollingWorkspace:
    def __init__(self, result_name):
        self.jobs = _PollingJobs(result_name)
        self.files = SimpleNamespace(upload=lambda *a, **kw: None)


def _polling_settings(**overrides):
    base = {"databricks_host": "https://dbc.example.com",
            "databricks_token": "token", "databricks_job_id": "7",
            "databricks_poll_timeout_seconds": 1800}
    return Settings(**{**base, **overrides})


@pytest.mark.parametrize("result", ["FAILED", "CANCELED", "TIMEDOUT"])
def test_upload_and_run_raises_on_terminal_failure_states(result):
    with pytest.raises(DatabricksModeError, match=result):
        upload_and_run(
            _polling_settings(), {"hospitals": [{"a": 1}]}, "b1",
            date(2026, 12, 11), poll_interval_seconds=1,
            sleep=lambda _: None, workspace=_PollingWorkspace(result))


def test_upload_and_run_times_out_when_run_never_finishes():
    with pytest.raises(DatabricksModeError, match="Timed out"):
        upload_and_run(
            _polling_settings(databricks_poll_timeout_seconds=2),
            {"hospitals": [{"a": 1}]}, "b1", date(2026, 12, 11),
            poll_interval_seconds=1, sleep=lambda _: None,
            workspace=_PollingWorkspace(None))


def test_databricks_mode_logs_volume_path_not_s3():
    src = (ROOT / "src" / "ingestion" / "databricks_mode.py").read_text(
        encoding="utf-8")
    assert "s3://" not in src
    assert "Unity Catalog Volume" in src


# --------------------------------------------------------------------------- #
# Artifacts: paused cron, hardened workflows, hygiene, licence, README
# --------------------------------------------------------------------------- #
def _workflow_steps(text: str) -> list[str]:
    chunks, current = [], []
    for line in text.splitlines():
        if line.startswith("      - name:") or line.startswith("      - uses:"):
            if current:
                chunks.append("\n".join(current))
            current = [line]
        elif current:
            current.append(line)
    if current:
        chunks.append("\n".join(current))
    return chunks


def test_databricks_job_cron_is_paused_with_explanation():
    job = (ROOT / "resources" / "healthcare_daily_job.yml").read_text(
        encoding="utf-8")
    assert "pause_status: PAUSED" in job
    assert "pause_status: UNPAUSED" not in job
    assert "daily_sync.yml" in job
    assert "batch_id" in job and "batch_date" in job


def test_workflows_least_privilege_and_pipefail_every_shell_step():
    for rel in (".github/workflows/daily_sync.yml", ".github/workflows/ci.yml"):
        text = (ROOT / rel).read_text(encoding="utf-8")
        assert "permissions:\n  contents: read" in text, rel
        for chunk in _workflow_steps(text):
            if "run:" in chunk:
                assert "set -euo pipefail" in chunk, (rel, chunk[:200])


def test_daily_sync_separates_token_from_local_and_auto_selects_mode():
    text = (ROOT / ".github" / "workflows" / "daily_sync.yml").read_text(
        encoding="utf-8")
    steps = {c.splitlines()[0]: c for c in _workflow_steps(text)}
    local_step = next(c for c in steps.values() if "--mode local" in c)
    databricks_step = next(c for c in steps.values()
                           if "--mode databricks" in c)
    assert "DATABRICKS_TOKEN" not in local_step
    assert "DATABRICKS_TOKEN" in databricks_step
    assert "DATABRICKS_HOST" in databricks_step

    determine = next(c for c in steps.values() if "Determine mode" in c)
    assert 'mode=databricks' in determine
    assert 'mode=local' in determine
    assert "DATABRICKS_HOST" in determine and "DATABRICKS_TOKEN" in determine
    assert "inputs.mode" in text  # manual choice respected


def test_daily_sync_validation_fails_hard_but_warns_on_cms_only():
    text = (ROOT / ".github" / "workflows" / "daily_sync.yml").read_text(
        encoding="utf-8")
    validate = next(c for c in _workflow_steps(text)
                    if "Validate sync summary" in c)
    assert '"failed"' in validate
    assert "total == 0" in validate
    assert 'failed == ["hospitals"]' in validate
    assert "::warning::" in validate
    assert "::error::" in validate
    assert "sys.exit(1)" in validate


def test_code_hygiene_dead_code_removed_and_mit_licence_present():
    assert "class PatientInfo" not in (
        ROOT / "src" / "ingestion" / "schemas.py").read_text(encoding="utf-8")
    assert "databricks_configured" not in (
        ROOT / "src" / "ingestion" / "config.py").read_text(encoding="utf-8")
    for path in (ROOT / "src").rglob("*.py"):
        assert "s3://" not in path.read_text(encoding="utf-8"), path
    licence = (ROOT / "LICENSE").read_text(encoding="utf-8")
    assert "MIT License" in licence
    assert "Permission is hereby granted" in licence


def test_readme_screenshots_diagrams_and_tradeoffs_are_honest():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for img in ("docs/images/aibi_dashboard.png",
                "docs/images/databricks_job_run.png",
                "docs/images/unity_catalog_lineage.png"):
        assert img in readme
    # daily_brief reads the local DuckDB only -- no Gold/ops -> agent edges.
    assert "GOLD --> AGENT" not in readme
    assert "OPS --> AGENT" not in readme
    assert "DUCK --> AGENT" in readme
    # No cross-layer dim_hospital -> SCD2 star relationship.
    assert "dim_hospital ||--o{ silver_hospitals_scd2" not in readme
    assert "Enterprise Production Trade-Offs (Scoped Out for Free Edition)" \
        in readme
    for topic in ("Terraform", "PrivateLink", "Service principal",
                  "Unity Catalog", "PagerDuty", "VACUUM", "multi-workspace",
                  "OAuth", "ABAC", "retention"):
        assert topic in readme, topic
    assert "pause_status: PAUSED" in readme
