from datetime import date

from src.quality.dq_checks import evaluate_rows, validate_hospital, validate_recall
from src.transformations.local_duckdb import run_pipeline_from_batches
from tests.conftest import hospital_payload

BATCH_DATE = date(2026, 12, 11)


def test_dq_validators():
    good = {"facility_id": "123456", "facility_name": "Example", "state": "CA",
            "overall_rating": 4}
    bad = {"facility_id": "", "facility_name": "Example", "state": "California",
           "overall_rating": 9}
    assert validate_hospital(good) == []
    failures = validate_hospital(bad)
    assert "hospital_missing_facility_id" in failures
    valid, quarantined, metrics = evaluate_rows("hospitals", [good, bad])
    assert len(valid) == 1 and len(quarantined) == 1
    assert {m.rule for m in metrics} >= {"hospital_missing_facility_id"}
    # Live-feed nuance: interim "Not Yet Classified" recalls are legitimate.
    recall = {"recall_number": "D-1", "event_date": date(2026, 12, 1),
              "product_description": "x", "classification": "Not Yet Classified"}
    assert validate_recall(recall) == []


def test_local_pipeline_end_to_end_and_idempotency(tmp_path, batches):
    db = tmp_path / "test.duckdb"
    summary = run_pipeline_from_batches(db, batches, "local-2026-12-11",
                                        batch_date=BATCH_DATE)
    assert summary["status"] == "success"
    assert summary["bronze_inserted"] == {
        "adverse_events": 3, "drug_recalls": 2, "hospitals": 2}
    # The drug-less adverse event is quarantined; everything else passes.
    assert summary["silver"]["silver_adverse_events"] == 2
    assert summary["silver"]["silver_drug_recalls"] == 2
    assert summary["silver"]["silver_hospitals"] == 2
    assert summary["counts"]["quarantined_rows"] == 1
    assert summary["counts"]["dim_hospital_rows"] == 2
    assert summary["counts"]["dim_drug_rows"] == 1  # both valid events use TESTDRUG
    assert summary["counts"]["fact_recall_rows"] == 2
    assert summary["kpis"]["class_i_recalls"] == 1.0
    assert summary["kpis"]["avg_hospital_rating"] == 4.0
    assert summary["kpis"]["serious_pct"] == 50.0

    # Re-running the identical batch is a no-op in Bronze and Gold.
    again = run_pipeline_from_batches(db, batches, "local-2026-12-11",
                                      batch_date=BATCH_DATE)
    assert again["bronze_inserted"] == {
        "adverse_events": 0, "drug_recalls": 0, "hospitals": 0}
    assert again["counts"] == summary["counts"]


def test_hospital_scd2_closes_changed_version(tmp_path, batches):
    db = tmp_path / "scd2.duckdb"
    run_pipeline_from_batches(db, batches, "local-2026-12-11", batch_date=BATCH_DATE)
    changed = {"hospitals": [hospital_payload(rating="2")]}  # 123456: 4 -> 2 stars
    run_pipeline_from_batches(db, changed, "local-2026-12-12",
                              batch_date=date(2026, 12, 12))

    import duckdb

    conn = duckdb.connect(str(db), read_only=True)
    rows = conn.execute(
        "SELECT overall_rating, valid_from, valid_to, is_current "
        "FROM silver.silver_hospitals_scd2 WHERE facility_id = '123456' "
        "ORDER BY valid_from").fetchall()
    conn.close()
    # Prior version (4 stars) closed the day before the new version starts.
    assert rows[0] == (4, date(2026, 12, 11), date(2026, 12, 11), False)
    assert rows[1] == (2, date(2026, 12, 12), None, True)


def test_brief_reads_pipeline(tmp_path, batches):
    db = tmp_path / "brief.duckdb"
    run_pipeline_from_batches(db, batches, "local-2026-12-11", batch_date=BATCH_DATE)

    from src.agent_ops.daily_brief import build_brief, render_markdown

    brief = build_brief(db, brief_date=BATCH_DATE)
    assert brief["status"] == "success"
    assert brief["kpis"]["hospitals_total"] == 2.0
    assert brief["row_counts"]["dim_hospital"] == 2
    markdown = render_markdown(brief)
    assert "Daily Executive Brief" in markdown
    assert "adverse_events_total" in markdown


def test_brief_no_run(tmp_path):
    from src.agent_ops.daily_brief import build_brief

    brief = build_brief(tmp_path / "missing.duckdb")
    assert brief["status"] == "NO_RUN"
