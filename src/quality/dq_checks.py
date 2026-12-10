"""Data-quality rule engine.

Pure-Python rules over standardised Silver-bound rows (``dict``). The same
rule intent is implemented in SQL/Spark in ``src.transformations.silver`` for
Databricks; here it runs in the local DuckDB pipeline and in unit tests.

Routing contract (identical in both engines):
* any ``error``-severity failure -> row goes to ``silver_quarantine`` with
  the failing rule names, and a row is written to ``ops_dq_results``;
* ``warn`` failures are logged in metrics but the row still passes.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from typing import Any

Row = dict[str, Any]
Validator = Callable[[Row], list[str]]


@dataclass(frozen=True)
class DqMetric:
    source: str
    rule: str
    severity: str
    rows_in: int
    rows_passed: int
    rows_failed: int


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def _future(v: Any, today: date | None = None) -> bool:
    if not isinstance(v, date):
        return False
    return v > (today or date.today())


def validate_adverse_event(row: Row) -> list[str]:
    failures: list[str] = []
    if _blank(row.get("safety_report_id")):
        failures.append("ae_missing_safety_report_id")
    if not isinstance(row.get("event_date"), date):
        failures.append("ae_missing_or_bad_event_date")
    elif _future(row["event_date"]):
        failures.append("ae_future_event_date")
    if _blank(row.get("drug_name")):
        failures.append("ae_missing_drug_name")
    if not row.get("reactions"):
        failures.append("ae_missing_reaction")
    if row.get("serious") not in (None, "0", "1", "2"):
        failures.append("ae_bad_serious_flag")
    return failures


def validate_recall(row: Row) -> list[str]:
    failures: list[str] = []
    if _blank(row.get("recall_number")):
        failures.append("recall_missing_recall_number")
    if not isinstance(row.get("event_date"), date):
        failures.append("recall_missing_or_bad_event_date")
    elif _future(row["event_date"]):
        failures.append("recall_future_event_date")
    if _blank(row.get("product_description")):
        failures.append("recall_missing_product_description")
    classification = row.get("classification")
    # "Not Yet Classified" is a legitimate interim enforcement value.
    if classification is not None and str(classification).strip() not in (
        "",
        "Class I",
        "Class II",
        "Class III",
        "Not Yet Classified",
    ):
        failures.append("recall_bad_classification")
    return failures


def validate_hospital(row: Row) -> list[str]:
    failures: list[str] = []
    if _blank(row.get("facility_id")):
        failures.append("hospital_missing_facility_id")
    if _blank(row.get("facility_name")):
        failures.append("hospital_missing_facility_name")
    state = row.get("state")
    if _blank(state) or len(str(state).strip()) != 2:
        failures.append("hospital_bad_state")
    rating = row.get("overall_rating")
    if rating is not None and rating not in (1, 2, 3, 4, 5):
        failures.append("hospital_bad_rating")
    return failures


VALIDATORS: dict[str, Validator] = {
    "adverse_events": validate_adverse_event,
    "drug_recalls": validate_recall,
    "hospitals": validate_hospital,
}


def evaluate_rows(
    source: str, rows: list[Row]
) -> tuple[list[Row], list[tuple[Row, list[str]]], list[DqMetric]]:
    """Split rows into (valid, quarantined[(row, rules)], per-rule metrics)."""
    validator = VALIDATORS[source]
    valid: list[Row] = []
    quarantined: list[tuple[Row, list[str]]] = []
    failures_by_rule: dict[str, int] = {}
    for row in rows:
        failed = validator(row)
        if failed:
            quarantined.append((row, failed))
            for rule in failed:
                failures_by_rule[rule] = failures_by_rule.get(rule, 0) + 1
        else:
            valid.append(row)
    metrics = [
        DqMetric(
            source=source,
            rule=rule,
            severity="error",
            rows_in=len(rows),
            rows_passed=len(rows) - count,
            rows_failed=count,
        )
        for rule, count in sorted(failures_by_rule.items())
    ]
    return valid, quarantined, metrics
