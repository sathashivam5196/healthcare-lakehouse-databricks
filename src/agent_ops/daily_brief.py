"""AI Agent Ops script -- the single CLI a local ``pc-ai-agent`` calls daily.

    python -m src.agent_ops.daily_brief              # brief from latest local run
    python -m src.agent_ops.daily_brief --run        # run today's sync, then brief
    python -m src.agent_ops.daily_brief --json-only  # machine-readable stdout
    python -m src.agent_ops.daily_brief --sync-json sync-summary.json --output daily_brief.md
    python -m src.agent_ops.daily_brief --sync-json sync-summary.json \
        --mode databricks --ai-summary --output daily_brief.md

Outputs ``data/reports/daily_brief_<date>.json`` and ``.md`` (executive
Markdown: pipeline status, DQ pass/fail, Gold KPIs, degraded sources).
If no local run exists yet the brief says so explicitly (status ``NO_RUN``)
instead of inventing numbers.

AI Ops automation (GitHub Actions ``daily_sync.yml``) passes ``--sync-json``
with the summary written by ``python -m src.ingestion`` so the brief works
identically after a local DuckDB sync and after a Databricks sync. With
``--mode databricks`` (and ``DATABRICKS_HOST``/``DATABRICKS_TOKEN`` set) the
brief optionally enriches itself from ``<catalog>.gold.gold_exec_kpis`` and
``<catalog>.ops.ops_dq_results`` via the Databricks SQL Statement Execution
API; any failure there (e.g. a paused SQL warehouse) falls back to the sync
JSON. With ``--ai-summary`` only aggregated metrics (zero PHI, no raw
payloads) are sent to the Gemini REST API; a missing key or a rate-limited /
failed call falls back to a deterministic Markdown summary -- the workflow
never fails because of the optional AI/Databricks enrichments.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx

from src.ingestion.config import DEFAULT_GEMINI_MODEL, Settings

logger = logging.getLogger(__name__)

__all__ = [
    "DEFAULT_GEMINI_MODEL",
    "DatabricksQueryError",
    "build_aggregated_metrics",
    "build_brief",
    "build_brief_from_databricks",
    "build_brief_from_sync",
    "build_brief_from_sync_json",
    "build_executive_bullets",
    "collect_aggregated_metrics",
    "fetch_databricks_metrics",
    "generate_ai_summary",
    "read_sync_summary",
    "render_executive_bullets",
    "render_markdown",
]

GEMINI_API_URL = (
    "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
)
KNOWN_SOURCES = ("adverse_events", "drug_recalls", "hospitals")
# Bronze row-count keys used in the local pipeline's ``counts`` mapping.
_BRONZE_COUNT_KEYS = {
    "bronze_adverse_events": "adverse_events",
    "bronze_drug_recalls": "drug_recalls",
    "bronze_hospitals": "hospitals",
}
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class DatabricksQueryError(RuntimeError):
    """A Databricks SQL Statement Execution lookup could not complete."""


# --------------------------------------------------------------------------- #
# Small normalisation helpers
# --------------------------------------------------------------------------- #


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, (date, datetime)):
        return obj.isoformat()
    return obj


def _to_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _to_int(value: Any) -> int | None:
    number = _to_float(value)
    return int(number) if number is not None else None


def _as_int(value: Any, default: int = 0) -> int:
    result = _to_int(value)
    return default if result is None else result


def _float_dict(value: Any) -> dict[str, float]:
    if not isinstance(value, dict):
        return {}
    out: dict[str, float] = {}
    for key, item in value.items():
        number = _to_float(item)
        if number is not None:
            out[str(key)] = number
    return out


def _int_dict(value: Any) -> dict[str, int]:
    if not isinstance(value, dict):
        return {}
    out: dict[str, int] = {}
    for key, item in value.items():
        number = _to_int(item)
        if number is not None:
            out[str(key)] = number
    return out


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [part.strip() for part in value.split(",") if part.strip()]
    if isinstance(value, (list, tuple, set)):
        return [str(item).strip() for item in value if str(item).strip()]
    return [str(value)]


def _first_int(*values: Any) -> int | None:
    for value in values:
        result = _to_int(value)
        if result is not None:
            return result
    return None


def _dq_summary(
    dq_results: Any,
    kpis: dict[str, float],
    quarantined_rows: int | None = None,
) -> dict[str, Any]:
    rows_in = rows_passed = rows_failed = 0
    if isinstance(dq_results, list):
        for row in dq_results:
            if not isinstance(row, dict):
                continue
            rows_in += _as_int(row.get("rows_in"))
            rows_passed += _as_int(row.get("rows_passed"))
            rows_failed += _as_int(row.get("rows_failed"))
    if rows_in:
        pass_rate: float | None = round(100.0 * rows_passed / rows_in, 2)
    else:
        pass_rate = _to_float(kpis.get("dq_pass_rate_pct"))
    quarantined = quarantined_rows
    if quarantined is None:
        quarantined = _to_int(kpis.get("quarantined_rows"))
    return {
        "rows_in": rows_in,
        "rows_passed": rows_passed,
        "rows_failed": rows_failed,
        "pass_rate_pct": pass_rate,
        "quarantined_rows": quarantined,
    }


def _build_warnings(status: str, failed_sources: list[str]) -> list[str]:
    warnings: list[str] = []
    if "hospitals" in failed_sources:
        warnings.append(
            "CMS hospitals source failed (possible Akamai HTTP 403 bot-blocking); "
            "downstream hospitals data is preserved and the CMS watermark was "
            "not advanced."
        )
    other_failed = [s for s in failed_sources if s != "hospitals"]
    if other_failed:
        warnings.append(f"Degraded sources: {', '.join(other_failed)}.")
    if status == "failed":
        warnings.append("Daily sync failed; investigate before publishing KPIs.")
    if status == "NO_RUN":
        warnings.append("No daily sync summary was found for this brief.")
    return warnings


def _recommendation_for(status: str, failed_sources: list[str]) -> str:
    if status == "NO_RUN":
        return (
            "Run `python -m src.ingestion --mode local --limit 100` first; "
            "do not publish KPIs yet."
        )
    if status == "failed":
        return (
            "Investigate the failed run before publishing Gold KPIs; check "
            "source availability and the workflow logs."
        )
    if failed_sources:
        return (
            "Publish with the degraded-source caveat; retry failed sources "
            "on the next run (watermarks only advance on success)."
        )
    return "Safe to publish Gold KPIs to the exec dashboard."


def _headline_for(status: str, failed_sources: list[str]) -> str:
    if status == "NO_RUN":
        return "No daily sync has run yet."
    if status == "failed":
        return "Latest daily sync FAILED -- investigate before publishing KPIs."
    if failed_sources:
        return "Daily sync completed with degraded sources (see below)."
    if status == "success":
        return "Daily sync completed; all sources healthy."
    return f"Pipeline status: {status}"


# --------------------------------------------------------------------------- #
# Local DuckDB brief (original behaviour, kept compatible)
# --------------------------------------------------------------------------- #


def _read_db(db_path: Path) -> dict[str, Any]:
    if not db_path.exists():
        return {"status": "NO_RUN", "db_path": str(db_path)}
    import duckdb

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        def rows(sql: str) -> list[dict[str, Any]]:
            cur = conn.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r, strict=False)) for r in cur.fetchall()]

        try:
            runs = rows("SELECT * FROM ops.ops_pipeline_runs "
                        "ORDER BY started_at DESC LIMIT 5")
        except Exception:
            runs = []
        try:
            kpis = rows("SELECT metric_name, metric_value, metric_date, batch_id "
                        "FROM gold.gold_exec_kpis ORDER BY metric_name")
        except Exception:
            kpis = []
        try:
            dq = rows("SELECT source, rule, rows_in, rows_passed, rows_failed "
                      "FROM ops.ops_dq_results ORDER BY source, rule")
        except Exception:
            dq = []
        counts = {}
        for label, table in (
            ("bronze_adverse_events", "bronze.raw_adverse_events"),
            ("bronze_drug_recalls", "bronze.raw_drug_recalls"),
            ("bronze_hospitals", "bronze.raw_hospitals"),
            ("silver_quarantine", "silver.silver_quarantine"),
            ("dim_hospital", "gold.dim_hospital"),
            ("dim_drug", "gold.dim_drug"),
            ("fact_adverse_events_daily", "gold.fact_adverse_events_daily"),
            ("fact_drug_recalls", "gold.fact_drug_recalls"),
        ):
            try:
                counts[label] = conn.execute(
                    f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            except Exception:
                counts[label] = None
        latest = runs[0] if runs else {}
        return {
            "status": latest.get("status", "NO_RUN"),
            "db_path": str(db_path),
            "latest_run": _jsonable(latest),
            "recent_runs": [_jsonable(r) for r in runs],
            "kpis": {k["metric_name"]: k["metric_value"] for k in kpis},
            "dq_results": _jsonable(dq),
            "row_counts": counts,
        }
    finally:
        conn.close()


def build_brief(db_path: str | Path, brief_date: date | None = None) -> dict[str, Any]:
    brief_date = brief_date or date.today()
    data = _read_db(Path(db_path))
    latest = data.get("latest_run") or {}
    failed_sources = _as_list(latest.get("sources_failed"))
    ok_sources = _as_list(latest.get("sources_ok"))
    kpis = _float_dict(data.get("kpis"))
    row_counts = data.get("row_counts") or {}
    rows_by_source = {
        source: _as_int(row_counts.get(count_key))
        for count_key, source in _BRONZE_COUNT_KEYS.items()
        if _to_int(row_counts.get(count_key)) is not None
    }
    total_rows = _first_int(latest.get("bronze_rows"))
    if total_rows is None:
        total_rows = sum(rows_by_source.values())
    quarantined = _first_int(
        kpis.get("quarantined_rows"), row_counts.get("silver_quarantine"))
    status = str(data.get("status") or "NO_RUN")
    headline = {
        "NO_RUN": "No daily sync has run locally yet.",
        "success": "Daily sync completed; all sources healthy.",
        "degraded": "Daily sync completed with degraded sources (see below).",
        "failed": "Latest daily sync FAILED -- investigate before publishing KPIs.",
    }.get(status, f"Pipeline status: {status}")
    if status == "NO_RUN":
        headline = _headline_for(status, failed_sources)
    return {
        "report": "healthcare_daily_executive_brief",
        "generated_at": datetime.now(UTC).isoformat(),
        "brief_date": brief_date.isoformat(),
        "status": status,
        "headline": headline,
        "recommendation": _recommendation_for(status, failed_sources)
        if status != "NO_RUN"
        else "Run `python -m src.ingestion --mode local --limit 100`",
        "mode": str(latest.get("mode") or "local"),
        "source": "local_db",
        "batch_id": latest.get("batch_id", ""),
        "sources_ok": ok_sources,
        "sources_failed": failed_sources,
        "failed_sources": failed_sources,
        "rows_by_source": rows_by_source,
        "bronze_inserted": rows_by_source,
        "total_rows_ingested": int(total_rows or 0),
        "rows_ingested_total": int(total_rows or 0),
        "quarantined_rows": quarantined,
        "warnings": _build_warnings(status, failed_sources),
        "dq_summary": _dq_summary(data.get("dq_results"), kpis, quarantined),
        **{k: v for k, v in data.items() if k != "status"},
        "status_detail": data.get("status"),
    }


# --------------------------------------------------------------------------- #
# Sync-JSON brief (local + Databricks modes)
# --------------------------------------------------------------------------- #


def read_sync_summary(path: str | Path) -> dict[str, Any]:
    """Read the JSON summary printed by ``python -m src.ingestion``."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("sync summary JSON must be a JSON object")
    return data


load_sync_summary = read_sync_summary


def _rows_by_source_from_sync(sync: dict[str, Any]) -> dict[str, int]:
    bronze = _int_dict(sync.get("bronze_inserted"))
    if bronze:
        return bronze
    manifest = sync.get("manifest") if isinstance(sync.get("manifest"), dict) else {}
    files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
    from_manifest: dict[str, int] = {}
    for source, entry in files.items():
        if isinstance(entry, dict):
            rows = _to_int(entry.get("rows"))
            if rows is not None:
                from_manifest[str(source)] = rows
    if from_manifest:
        return from_manifest
    counts = sync.get("counts") if isinstance(sync.get("counts"), dict) else {}
    from_counts = {
        source: _as_int(counts.get(count_key))
        for count_key, source in _BRONZE_COUNT_KEYS.items()
        if _to_int(counts.get(count_key)) is not None
    }
    if from_counts:
        return from_counts
    fetched = sync.get("fetched")
    return _int_dict(fetched)


def _failed_sources_from_sync(sync: dict[str, Any]) -> list[str]:
    for key in ("sources_failed", "failed_sources", "failed"):
        if sync.get(key) is not None:
            return _as_list(sync.get(key))
    return []


def _ok_sources_from_sync(sync: dict[str, Any], failed: list[str]) -> list[str]:
    for key in ("sources_ok", "sources_succeeded", "ok_sources"):
        if sync.get(key) is not None:
            return _as_list(sync.get(key))
    return [source for source in KNOWN_SOURCES if source not in failed]


def _infer_mode(sync: dict[str, Any], explicit: str | None = None) -> str:
    if explicit:
        return explicit
    if sync.get("mode") in ("local", "databricks"):
        return str(sync["mode"])
    batch_id = str(sync.get("batch_id") or "")
    manifest = sync.get("manifest") if isinstance(sync.get("manifest"), dict) else {}
    if manifest or "run_id" in sync or batch_id.startswith("databricks-"):
        return "databricks"
    return "local"


def _normalize_sync_summary(sync: dict[str, Any], mode: str) -> dict[str, Any]:
    manifest = sync.get("manifest") if isinstance(sync.get("manifest"), dict) else {}
    failed = _failed_sources_from_sync(sync)
    ok = _ok_sources_from_sync(sync, failed)
    rows_by_source = _rows_by_source_from_sync(sync)
    kpis = _float_dict(sync.get("kpis"))
    counts = sync.get("counts") if isinstance(sync.get("counts"), dict) else {}
    silver = sync.get("silver") if isinstance(sync.get("silver"), dict) else {}
    dq_results = sync.get("dq_results") or sync.get("dq") or []
    if not isinstance(dq_results, list):
        dq_results = []
    quarantined = _first_int(
        kpis.get("quarantined_rows"),
        counts.get("quarantined_rows"),
        counts.get("silver_quarantine"),
        silver.get("quarantined"),
        silver.get("quarantined_rows"),
    )
    status = str(sync.get("status") or "")
    if not status:
        status = "degraded" if failed else "success"
    total_rows = sum(rows_by_source.values())
    batch_id = str(sync.get("batch_id") or manifest.get("batch_id") or "")
    batch_date = str(
        sync.get("batch_date") or manifest.get("batch_date") or "")[:10]
    row_counts: dict[str, Any] = dict(counts)
    if not row_counts and rows_by_source:
        row_counts = {
            f"bronze_{source}": rows for source, rows in rows_by_source.items()
        }
    latest_run = {
        "batch_id": batch_id,
        "mode": mode,
        "started_at": sync.get("started_at") or sync.get("generated_at") or "-",
        "sources_ok": ",".join(ok),
        "sources_failed": ",".join(failed),
        "bronze_rows": total_rows,
        "silver_rows": _first_int(
            silver.get("silver_rows"), counts.get("silver_rows")) or 0,
        "quarantined_rows": quarantined if quarantined is not None else 0,
    }
    return {
        "status": status,
        "batch_id": batch_id,
        "batch_date": batch_date,
        "kpis": kpis,
        "dq_results": _jsonable(dq_results),
        "row_counts": row_counts,
        "counts": row_counts,
        "sources_ok": ok,
        "sources_failed": failed,
        "failed_sources": failed,
        "rows_by_source": rows_by_source,
        "bronze_inserted": rows_by_source,
        "total_rows_ingested": total_rows,
        "rows_ingested_total": total_rows,
        "quarantined_rows": quarantined,
        "latest_run": latest_run,
        "run_id": sync.get("run_id"),
    }


def _parse_brief_date(value: str) -> date:
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return date.today()


def _no_run_brief(
    brief_date: date,
    mode: str,
    source: str,
    **extra: Any,
) -> dict[str, Any]:
    latest_run = {
        "batch_id": "",
        "mode": mode,
        "started_at": "-",
        "sources_ok": "",
        "sources_failed": "",
        "bronze_rows": 0,
        "silver_rows": 0,
        "quarantined_rows": 0,
    }
    brief: dict[str, Any] = {
        "report": "healthcare_daily_executive_brief",
        "generated_at": datetime.now(UTC).isoformat(),
        "brief_date": brief_date.isoformat(),
        "status": "NO_RUN",
        "status_detail": "NO_RUN",
        "headline": _headline_for("NO_RUN", []),
        "recommendation": _recommendation_for("NO_RUN", []),
        "mode": mode,
        "source": source,
        "batch_id": "",
        "batch_date": "",
        "latest_run": latest_run,
        "kpis": {},
        "dq_results": [],
        "row_counts": {},
        "counts": {},
        "sources_ok": [],
        "sources_failed": [],
        "failed_sources": [],
        "rows_by_source": {},
        "bronze_inserted": {},
        "total_rows_ingested": 0,
        "rows_ingested_total": 0,
        "quarantined_rows": None,
        "warnings": _build_warnings("NO_RUN", []),
        "dq_summary": _dq_summary([], {}, None),
    }
    brief.update(extra)
    return brief


# --------------------------------------------------------------------------- #
# Databricks SQL Statement Execution lookup (optional enrichment)
# --------------------------------------------------------------------------- #


def _http_post(http_client: Any, url: str, **kwargs: Any) -> Any:
    if http_client is not None:
        return http_client.post(url, **kwargs)
    return httpx.post(url, **kwargs)


def _http_get(http_client: Any, url: str, **kwargs: Any) -> Any:
    if http_client is not None:
        return http_client.get(url, **kwargs)
    return httpx.get(url, **kwargs)


def _response_text(response: Any) -> str:
    try:
        text = response.text
    except Exception:  # noqa: BLE001 - a fake response may lack .text
        return ""
    return str(text or "")[:200]


def _execute_databricks_statement(
    *,
    host: str,
    token: str,
    warehouse_id: str,
    statement: str,
    expected_columns: tuple[str, ...] = (),
    http_client: Any = None,
    timeout: float = 90.0,
    poll_interval_seconds: float = 5.0,
    max_polls: int = 12,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Run one statement via the SQL Statement Execution REST API.

    Raises :class:`DatabricksQueryError` on any transport/HTTP/non-success
    outcome (including a paused warehouse that never succeeds) so callers
    can fall back to the sync JSON.
    """
    base_url = f"{host.rstrip('/')}/api/2.0/sql/statements"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    payload: dict[str, Any] = {
        "statement": statement,
        "wait_timeout": "50s",
    }
    if warehouse_id:
        payload["warehouse_id"] = warehouse_id
    try:
        response = _http_post(
            http_client, base_url, headers=headers, json=payload, timeout=timeout)
    except httpx.HTTPError as exc:
        raise DatabricksQueryError(f"transport error: {exc}") from exc
    if getattr(response, "status_code", 200) >= 400:
        raise DatabricksQueryError(
            f"HTTP {response.status_code}: {_response_text(response)}")
    try:
        data = response.json()
    except Exception as exc:  # noqa: BLE001
        raise DatabricksQueryError(f"invalid JSON response: {exc}") from exc
    if not isinstance(data, dict):
        raise DatabricksQueryError("statement response was not a JSON object")

    def _state(body: dict[str, Any]) -> str:
        status = body.get("status") if isinstance(body.get("status"), dict) else {}
        return str(status.get("state") or body.get("state") or "").upper()

    state = _state(data)
    polls = 0
    while state in ("PENDING", "RUNNING") and polls < max_polls:
        statement_id = data.get("statement_id")
        if not statement_id:
            break
        polls += 1
        sleep(poll_interval_seconds)
        try:
            polled = _http_get(
                http_client, f"{base_url}/{statement_id}",
                headers=headers, timeout=timeout)
        except httpx.HTTPError as exc:
            raise DatabricksQueryError(f"transport error: {exc}") from exc
        if getattr(polled, "status_code", 200) >= 400:
            raise DatabricksQueryError(
                f"HTTP {polled.status_code}: {_response_text(polled)}")
        data = polled.json()
        if not isinstance(data, dict):
            raise DatabricksQueryError("statement response was not a JSON object")
        state = _state(data)
    if state != "SUCCEEDED":
        raise DatabricksQueryError(
            f"statement ended with state {state or 'unknown'}")
    result = data.get("result") if isinstance(data.get("result"), dict) else {}
    columns = result.get("column_names")
    if not columns:
        manifest = data.get("manifest") if isinstance(data.get("manifest"), dict) else {}
        schema = manifest.get("schema") if isinstance(manifest.get("schema"), dict) else {}
        columns = [
            col.get("name") for col in schema.get("columns", [])
            if isinstance(col, dict) and col.get("name")
        ]
    if not columns:
        columns = list(expected_columns)
    data_array = result.get("data_array") or []
    rows: list[dict[str, Any]] = []
    for row in data_array:
        if row is None:
            continue
        if isinstance(row, dict):
            rows.append(dict(row))
        else:
            rows.append(dict(zip(list(columns), list(row), strict=False)))
    return rows


def _discover_databricks_warehouse_id(
    host: str,
    token: str,
    *,
    http_client: Any = None,
    timeout: float = 30.0,
) -> str:
    """Best-effort SQL warehouse discovery (``GET /api/2.0/sql/warehouses``).

    Prefers a RUNNING warehouse, else the first listed warehouse. Returns
    ``""`` on any failure so the statement attempt (and ultimately the
    sync-JSON fallback) still proceeds gracefully.
    """
    url = f"{host.rstrip('/')}/api/2.0/sql/warehouses"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    try:
        response = _http_get(http_client, url, headers=headers, timeout=timeout)
        if getattr(response, "status_code", 200) >= 400:
            return ""
        data = response.json()
    except Exception:  # noqa: BLE001 - discovery is best-effort only
        return ""
    warehouses = data.get("warehouses") if isinstance(data, dict) else None
    if not isinstance(warehouses, list):
        return ""
    running_id = ""
    first_id = ""
    for warehouse in warehouses:
        if not isinstance(warehouse, dict) or not warehouse.get("id"):
            continue
        warehouse_id = str(warehouse["id"])
        first_id = first_id or warehouse_id
        if str(warehouse.get("state") or "").upper() == "RUNNING":
            running_id = warehouse_id
            break
    return running_id or first_id


def fetch_databricks_metrics(
    host: str = "",
    token: str = "",
    catalog: str = "healthcare_dev",
    warehouse_id: str = "",
    *,
    http_client: Any = None,
    timeout: float = 90.0,
    poll_interval_seconds: float = 5.0,
    max_polls: int = 12,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Query Gold KPIs + DQ results from Databricks via Statement Execution.

    Reads ``<catalog>.gold.gold_exec_kpis`` and
    ``<catalog>.ops.ops_dq_results`` (latest batch in each). The warehouse
    id comes from the argument / ``DATABRICKS_SQL_WAREHOUSE_ID`` env var, or
    is discovered via ``GET /api/2.0/sql/warehouses`` when unset. Missing
    host/token or any API failure raises :class:`DatabricksQueryError`;
    callers turn that into a graceful sync-JSON fallback.
    """
    host_value = (host or os.environ.get("DATABRICKS_HOST", "")).strip()
    token_value = (token or os.environ.get("DATABRICKS_TOKEN", "")).strip()
    warehouse = (
        warehouse_id
        or os.environ.get("DATABRICKS_SQL_WAREHOUSE_ID", "")
        or os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
    ).strip()
    catalog_value = (catalog or "healthcare_dev").strip()
    if not host_value or not token_value:
        raise DatabricksQueryError(
            "DATABRICKS_HOST/DATABRICKS_TOKEN not configured")
    if not warehouse:
        # Host+token are sufficient: discover a warehouse (running if
        # available). If discovery finds nothing, the statement call below
        # will fail and the caller falls back to the sync JSON.
        warehouse = _discover_databricks_warehouse_id(
            host_value, token_value, http_client=http_client,
            timeout=min(timeout, 30.0))
    if not _IDENTIFIER_RE.match(catalog_value):
        raise DatabricksQueryError(f"invalid catalog name: {catalog_value!r}")
    kpi_statement = (
        f"SELECT metric_name, metric_value, metric_date, batch_id "
        f"FROM {catalog_value}.gold.gold_exec_kpis "
        f"WHERE batch_id = (SELECT MAX(batch_id) "
        f"FROM {catalog_value}.gold.gold_exec_kpis) ORDER BY metric_name"
    )
    dq_statement = (
        f"SELECT source, rule, rows_in, rows_passed, rows_failed "
        f"FROM {catalog_value}.ops.ops_dq_results "
        f"WHERE batch_id = (SELECT MAX(batch_id) "
        f"FROM {catalog_value}.ops.ops_dq_results) ORDER BY source, rule"
    )
    common: dict[str, Any] = {
        "host": host_value,
        "token": token_value,
        "warehouse_id": warehouse,
        "http_client": http_client,
        "timeout": timeout,
        "poll_interval_seconds": poll_interval_seconds,
        "max_polls": max_polls,
        "sleep": sleep,
    }
    kpi_rows = _execute_databricks_statement(
        statement=kpi_statement,
        expected_columns=("metric_name", "metric_value", "metric_date", "batch_id"),
        **common,
    )
    dq_rows = _execute_databricks_statement(
        statement=dq_statement,
        expected_columns=("source", "rule", "rows_in", "rows_passed", "rows_failed"),
        **common,
    )
    kpis: dict[str, float] = {}
    for row in kpi_rows:
        name = row.get("metric_name")
        value = _to_float(row.get("metric_value"))
        if name and value is not None:
            kpis[str(name)] = value
    dq_results = [
        {
            "source": str(row.get("source") or ""),
            "rule": str(row.get("rule") or ""),
            "rows_in": _as_int(row.get("rows_in")),
            "rows_passed": _as_int(row.get("rows_passed")),
            "rows_failed": _as_int(row.get("rows_failed")),
        }
        for row in dq_rows
    ]
    return {
        "kpis": kpis,
        "dq_results": dq_results,
        "catalog": catalog_value,
        "source": "databricks_statement_execution",
    }


query_databricks_metrics = fetch_databricks_metrics


def _try_fetch_databricks_metrics(
    settings: Settings,
    http_client: Any = None,
) -> tuple[dict[str, Any] | None, str, str]:
    """Best-effort Databricks enrichment: (data, status, detail). Never raises."""
    host = (settings.databricks_host or os.environ.get("DATABRICKS_HOST", "")).strip()
    token = (settings.databricks_token
             or os.environ.get("DATABRICKS_TOKEN", "")).strip()
    warehouse = (
        settings.databricks_sql_warehouse_id
        or os.environ.get("DATABRICKS_SQL_WAREHOUSE_ID", "")
        or os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
    ).strip()
    if not host or not token:
        return None, "skipped_no_credentials", "DATABRICKS_HOST/DATABRICKS_TOKEN not set"
    # No warehouse id is not fatal: fetch_databricks_metrics discovers one
    # via the warehouses API, and any failure there falls back below.
    try:
        data = fetch_databricks_metrics(
            host=host,
            token=token,
            catalog=settings.uc_catalog or "healthcare_dev",
            warehouse_id=warehouse,
            http_client=http_client,
        )
    except Exception as exc:  # noqa: BLE001 - paused warehouse etc. must not fail
        logger.warning(
            "Databricks KPI/DQ lookup unavailable (%s); falling back to sync JSON",
            exc)
        return None, "fallback", str(exc)[:300]
    return data, "ok", ""


def build_brief_from_sync_json(
    sync_json: str | Path | dict[str, Any],
    *,
    mode: str | None = None,
    settings: Settings | None = None,
    brief_date: date | None = None,
    http_client: Any = None,
) -> dict[str, Any]:
    """Build the executive brief from a ``python -m src.ingestion`` summary.

    ``sync_json`` may be a path to the JSON file or an already-parsed dict.
    In Databricks mode the Gold/ops tables are queried opportunistically
    and any failure falls back to the sync JSON content.
    """
    if isinstance(sync_json, dict):
        sync: dict[str, Any] | None = sync_json
        sync_path: str | None = None
        load_error: Exception | None = None
    else:
        sync_path = str(sync_json)
        try:
            sync = read_sync_summary(sync_json)
            load_error = None
        except Exception as exc:  # noqa: BLE001 - brief must not crash automation
            sync = None
            load_error = exc
    if sync is None:
        resolved = mode or "local"
        brief = _no_run_brief(
            brief_date or date.today(), resolved, "sync_json",
            sync_json_path=sync_path,
            sync_json_error=f"{type(load_error).__name__}: {load_error}"[:300],
            databricks_status=(
                "not_attempted_local_mode" if resolved == "local" else "fallback"),
        )
        return brief

    resolved_mode = _infer_mode(sync, mode)
    partial = _normalize_sync_summary(sync, resolved_mode)
    final_date = brief_date
    if final_date is None:
        final_date = (_parse_brief_date(partial["batch_date"])
                      if partial["batch_date"] else date.today())
    failed = partial["sources_failed"]
    quarantined = partial["quarantined_rows"]
    dq_summary = _dq_summary(partial["dq_results"], partial["kpis"], quarantined)
    brief: dict[str, Any] = {
        "report": "healthcare_daily_executive_brief",
        "generated_at": datetime.now(UTC).isoformat(),
        "brief_date": final_date.isoformat(),
        "status": partial["status"],
        "status_detail": partial["status"],
        "headline": _headline_for(partial["status"], failed),
        "recommendation": _recommendation_for(partial["status"], failed),
        "mode": resolved_mode,
        "source": "sync_json",
        "batch_id": partial["batch_id"],
        "batch_date": partial["batch_date"],
        "latest_run": partial["latest_run"],
        "kpis": partial["kpis"],
        "dq_results": partial["dq_results"],
        "row_counts": partial["row_counts"],
        "counts": partial["counts"],
        "sources_ok": partial["sources_ok"],
        "sources_failed": failed,
        "failed_sources": failed,
        "rows_by_source": partial["rows_by_source"],
        "bronze_inserted": partial["bronze_inserted"],
        "total_rows_ingested": partial["total_rows_ingested"],
        "rows_ingested_total": partial["total_rows_ingested"],
        "quarantined_rows": quarantined,
        "warnings": _build_warnings(partial["status"], failed),
        "dq_summary": dq_summary,
        "sync_summary": _jsonable(sync),
    }
    if partial.get("run_id") is not None:
        brief["run_id"] = partial["run_id"]
    if sync_path is not None:
        brief["sync_json_path"] = sync_path

    if resolved_mode != "databricks":
        brief["databricks_status"] = "not_attempted_local_mode"
        brief["databricks_source"] = "sync_json"
        return brief

    effective_settings = settings or Settings.from_env()
    fetched, dq_status, detail = _try_fetch_databricks_metrics(
        effective_settings, http_client=http_client)
    brief["databricks_status"] = dq_status
    if detail:
        brief["databricks_fallback"] = detail
    if fetched is None:
        brief["databricks_source"] = "sync_json"
        return brief
    if fetched.get("kpis"):
        brief["kpis"] = {**partial["kpis"], **fetched["kpis"]}
    if fetched.get("dq_results"):
        brief["dq_results"] = fetched["dq_results"]
    merged_quarantined = _first_int(
        brief["kpis"].get("quarantined_rows"), quarantined)
    brief["quarantined_rows"] = merged_quarantined
    brief["dq_summary"] = _dq_summary(
        brief["dq_results"], brief["kpis"], merged_quarantined)
    brief["databricks_source"] = "databricks_statement_execution+sync_json"
    brief["databricks_catalog"] = fetched.get("catalog")
    return brief


build_brief_from_sync = build_brief_from_sync_json


def build_brief_from_databricks(
    settings: Settings | None = None,
    *,
    brief_date: date | None = None,
    http_client: Any = None,
) -> dict[str, Any]:
    """Brief from Databricks Gold/ops alone (no sync JSON available)."""
    effective = settings or Settings.from_env()
    fetched, dq_status, detail = _try_fetch_databricks_metrics(
        effective, http_client=http_client)
    if fetched is None:
        brief = _no_run_brief(
            brief_date or date.today(), "databricks", "databricks_statement_execution",
            databricks_status=dq_status,
            databricks_source="none",
        )
        if detail:
            brief["databricks_fallback"] = detail
        return brief
    kpis = fetched.get("kpis") or {}
    dq_results = fetched.get("dq_results") or []
    quarantined = _to_int(kpis.get("quarantined_rows"))
    rows_by_source = {
        "adverse_events": _as_int(kpis.get("adverse_events_total")),
        "drug_recalls": _as_int(kpis.get("drug_recalls_total")),
        "hospitals": _as_int(kpis.get("hospitals_total")),
    }
    status = "success"
    brief = {
        "report": "healthcare_daily_executive_brief",
        "generated_at": datetime.now(UTC).isoformat(),
        "brief_date": (brief_date or date.today()).isoformat(),
        "status": status,
        "status_detail": status,
        "headline": _headline_for(status, []),
        "recommendation": _recommendation_for(status, []),
        "mode": "databricks",
        "source": "databricks_statement_execution",
        "databricks_status": dq_status,
        "databricks_source": "databricks_statement_execution",
        "databricks_catalog": fetched.get("catalog"),
        "batch_id": "",
        "batch_date": "",
        "latest_run": {
            "batch_id": "",
            "mode": "databricks",
            "started_at": "-",
            "sources_ok": ",".join(KNOWN_SOURCES),
            "sources_failed": "",
            "bronze_rows": sum(rows_by_source.values()),
            "silver_rows": 0,
            "quarantined_rows": quarantined or 0,
        },
        "kpis": kpis,
        "dq_results": dq_results,
        "row_counts": {},
        "counts": {},
        "sources_ok": list(KNOWN_SOURCES),
        "sources_failed": [],
        "failed_sources": [],
        "rows_by_source": rows_by_source,
        "bronze_inserted": rows_by_source,
        "total_rows_ingested": sum(rows_by_source.values()),
        "rows_ingested_total": sum(rows_by_source.values()),
        "quarantined_rows": quarantined,
        "warnings": [],
        "dq_summary": _dq_summary(dq_results, kpis, quarantined),
    }
    return brief


# --------------------------------------------------------------------------- #
# Aggregated metrics (the ONLY thing ever sent to Gemini: zero PHI)
# --------------------------------------------------------------------------- #


def collect_aggregated_metrics(brief: dict[str, Any]) -> dict[str, Any]:
    """Project any brief/sync dict onto aggregated, PHI-free metrics.

    Allowlist projection: pipeline status, per-source row counts, numeric
    Gold KPIs, DQ pass/quarantine totals and degraded-source names only.
    Raw payloads, payload JSON, error text, file paths and free-text fields
    from the input are deliberately dropped, so this output is safe to send
    to an external LLM API.
    """
    if not isinstance(brief, dict):
        return {
            "status": "NO_RUN", "mode": "local", "batch_id": "", "batch_date": "",
            "sources_ok": [], "sources_failed": [], "rows_ingested_total": 0,
            "rows_by_source": {}, "kpis": {},
            "dq_pass_rate_pct": None, "quarantined_rows": None,
            "dq_rows_failed": 0, "cms_degraded": False, "warnings": [],
        }
    latest = brief.get("latest_run") if isinstance(brief.get("latest_run"), dict) else {}
    status = str(brief.get("status_detail") or brief.get("status")
                 or latest.get("status") or "NO_RUN")
    failed = _as_list(
        brief.get("sources_failed") or brief.get("failed_sources")
        or _failed_sources_from_sync(brief) or latest.get("sources_failed"))
    if brief.get("sources_ok") is not None:
        ok = _as_list(brief.get("sources_ok"))
    elif status == "NO_RUN" and not failed and not latest:
        ok = []
    else:
        ok = _ok_sources_from_sync(brief, failed)
    kpis = _float_dict(brief.get("kpis"))
    rows_by_source = _int_dict(
        brief.get("rows_by_source") or brief.get("bronze_inserted"))
    if not rows_by_source:
        rows_by_source = _rows_by_source_from_sync(brief)
    if not rows_by_source:
        row_counts = brief.get("row_counts") or brief.get("counts") or {}
        if isinstance(row_counts, dict):
            rows_by_source = {
                source: _as_int(row_counts.get(count_key))
                for count_key, source in _BRONZE_COUNT_KEYS.items()
                if _to_int(row_counts.get(count_key)) is not None
            }
    total_rows = _first_int(
        brief.get("rows_ingested_total"),
        brief.get("total_rows_ingested"),
        latest.get("bronze_rows"),
    )
    if total_rows is None:
        total_rows = sum(rows_by_source.values())
    quarantined = _first_int(
        brief.get("quarantined_rows"), kpis.get("quarantined_rows"))
    dq_existing = brief.get("dq_summary") or brief.get("dq")
    if isinstance(dq_existing, dict) and (
            dq_existing.get("pass_rate_pct") is not None
            or dq_existing.get("rows_in")):
        dq_summary = {
            "rows_in": _as_int(dq_existing.get("rows_in")),
            "rows_passed": _as_int(dq_existing.get("rows_passed")),
            "rows_failed": _as_int(dq_existing.get("rows_failed")),
            "pass_rate_pct": _to_float(
                dq_existing.get("pass_rate_pct", dq_existing.get("dq_pass_rate_pct"))),
            "quarantined_rows": _to_int(dq_existing.get("quarantined_rows")),
        }
        if dq_summary["pass_rate_pct"] is None:
            dq_summary["pass_rate_pct"] = _to_float(kpis.get("dq_pass_rate_pct"))
    elif any(key in brief for key in (
            "dq_rows_in", "dq_rows_passed", "dq_rows_failed", "dq_pass_rate_pct")):
        # Re-collecting an already-aggregated metrics dict: keep its totals.
        dq_summary = {
            "rows_in": _as_int(brief.get("dq_rows_in")),
            "rows_passed": _as_int(brief.get("dq_rows_passed")),
            "rows_failed": _as_int(brief.get("dq_rows_failed")),
            "pass_rate_pct": _to_float(brief.get("dq_pass_rate_pct"))
            if _to_float(brief.get("dq_pass_rate_pct")) is not None
            else _to_float(kpis.get("dq_pass_rate_pct")),
            "quarantined_rows": _to_int(brief.get("quarantined_rows")),
        }
    else:
        dq_summary = _dq_summary(
            brief.get("dq_results") or brief.get("dq"), kpis, quarantined)
    if quarantined is None:
        quarantined = dq_summary.get("quarantined_rows")
    if dq_summary.get("quarantined_rows") is None:
        dq_summary["quarantined_rows"] = quarantined
    mode = str(brief.get("mode") or latest.get("mode")
               or _infer_mode(brief))
    batch_id = str(brief.get("batch_id") or latest.get("batch_id") or "")
    if not batch_id and isinstance(brief.get("manifest"), dict):
        batch_id = str(brief["manifest"].get("batch_id") or "")
    batch_date = str(brief.get("batch_date") or "")
    if not batch_date and isinstance(brief.get("manifest"), dict):
        batch_date = str(brief["manifest"].get("batch_date") or "")
    return {
        "status": status,
        "mode": mode,
        "batch_id": batch_id,
        "batch_date": batch_date[:10],
        "sources_ok": ok,
        "sources_failed": failed,
        "rows_ingested_total": int(total_rows or 0),
        "rows_by_source": rows_by_source,
        "kpis": kpis,
        "dq_pass_rate_pct": dq_summary.get("pass_rate_pct"),
        "quarantined_rows": quarantined,
        "dq_rows_in": dq_summary.get("rows_in", 0),
        "dq_rows_passed": dq_summary.get("rows_passed", 0),
        "dq_rows_failed": dq_summary.get("rows_failed", 0),
        "cms_degraded": "hospitals" in failed,
        # Regenerated from status/source names only -- never copied free text.
        "warnings": _build_warnings(status, failed),
    }


build_aggregated_metrics = collect_aggregated_metrics


def _fmt_pct(value: Any) -> str:
    number = _to_float(value)
    return "not available" if number is None else f"{number:.1f}%"


def build_executive_bullets(brief_or_metrics: dict[str, Any]) -> list[str]:
    """Deterministic 5-bullet Executive Brief (the Gemini fallback)."""
    metrics = collect_aggregated_metrics(brief_or_metrics)
    status = metrics["status"]
    failed = metrics["sources_failed"]
    rows_by_source = metrics["rows_by_source"]
    per_source = ""
    if rows_by_source:
        per_source = " (" + ", ".join(
            f"{source}: {rows}" for source, rows in sorted(rows_by_source.items())
        ) + ")"
    pass_rate = _fmt_pct(metrics.get("dq_pass_rate_pct"))
    quarantined = metrics.get("quarantined_rows")
    quarantined_text = "unknown" if quarantined is None else str(quarantined)
    if "hospitals" in failed:
        degraded_bullet = (
            "**CMS 403 / degraded warning:** CMS hospitals failed (possible "
            "Akamai HTTP 403 bot-blocking); downstream hospitals data is "
            "preserved -- retry on the next run."
        )
    elif failed:
        degraded_bullet = (
            f"**Degraded sources:** {', '.join(failed)} failed; healthy "
            "sources still published."
        )
    else:
        degraded_bullet = "**Degraded sources:** none -- all sources healthy."
    batch = metrics.get("batch_id") or "-"
    return [
        f"**Pipeline status:** {status} ({metrics['mode']} mode, batch `{batch}`)",
        f"**Rows ingested:** {metrics['rows_ingested_total']} total{per_source}",
        f"**DQ health:** pass rate {pass_rate}, quarantined rows "
        f"{quarantined_text}, DQ rows failed {metrics.get('dq_rows_failed', 0)}",
        degraded_bullet,
        f"**Recommended action:** {_recommendation_for(status, failed)}",
    ]


executive_bullets = build_executive_bullets


def render_executive_bullets(brief_or_metrics: dict[str, Any]) -> str:
    return "\n".join(f"- {b}" for b in build_executive_bullets(brief_or_metrics))


# --------------------------------------------------------------------------- #
# Gemini AI summary (aggregated metrics only; graceful fallback to bullets)
# --------------------------------------------------------------------------- #


def _resolve_gemini_api_key(explicit: str | None) -> str:
    if explicit is not None:
        return explicit.strip()
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if key:
        return key
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:  # pragma: no cover - dotenv is a core dep
        return key
    return os.environ.get("GEMINI_API_KEY", "").strip()


def _generate_ai_summary_with_status(
    brief_or_metrics: dict[str, Any],
    *,
    api_key: str | None = None,
    model: str | None = None,
    http_client: Any = None,
    timeout: float = 30.0,
) -> tuple[str | None, str]:
    resolved_key = _resolve_gemini_api_key(api_key)
    if not resolved_key:
        logger.warning(
            "GEMINI_API_KEY is not set; using deterministic Executive Brief")
        return None, "missing_api_key"
    resolved_model = (
        (model or "").strip()
        or os.environ.get("GEMINI_MODEL", "").strip()
        or DEFAULT_GEMINI_MODEL
    )
    # Re-project here so even a direct call with a raw brief/sync dict can
    # only ever send aggregated metrics -- never raw payloads.
    metrics = collect_aggregated_metrics(brief_or_metrics)
    prompt = (
        "You are an AI Ops analyst for a zero-PHI healthcare data platform.\n"
        "Using ONLY the aggregated metrics JSON below (no raw payloads are "
        "provided), write a crisp Executive Brief as exactly 5 bullet points, "
        "one per line, starting with '- '. Cover, in order: "
        "1) pipeline status, 2) rows ingested, 3) DQ pass rate/quarantine "
        "health, 4) CMS 403/degraded-source warnings, 5) recommended action. "
        "Be concise, do not invent numbers, and do not mention PHI.\n"
        f"Aggregated metrics:\n{json.dumps(metrics, sort_keys=True, default=str)}"
    )
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2, "maxOutputTokens": 512},
    }
    url = GEMINI_API_URL.format(model=resolved_model)
    headers = {
        "x-goog-api-key": resolved_key,
        "Content-Type": "application/json",
    }
    try:
        response = _http_post(
            http_client, url, headers=headers, json=payload, timeout=timeout)
    except httpx.HTTPError as exc:
        logger.warning(
            "Gemini request failed (%s); using deterministic Executive Brief", exc)
        return None, "transport_error"
    except Exception as exc:  # noqa: BLE001 - AI summary must never fail the workflow
        logger.warning(
            "Gemini request failed (%s); using deterministic Executive Brief", exc)
        return None, "transport_error"
    status_code = int(getattr(response, "status_code", 200) or 200)
    if status_code == 429:
        logger.warning(
            "Gemini rate-limited (HTTP 429); using deterministic Executive Brief")
        return None, "rate_limited"
    if status_code >= 400:
        logger.warning(
            "Gemini HTTP %s; using deterministic Executive Brief", status_code)
        return None, f"http_{status_code}"
    try:
        data = response.json()
    except Exception:  # noqa: BLE001
        logger.warning("Gemini returned invalid JSON; using deterministic summary")
        return None, "invalid_response"
    try:
        candidates = data.get("candidates") or []
        parts = candidates[0].get("content", {}).get("parts", [])
        text = "\n".join(
            str(part.get("text", "")) for part in parts if isinstance(part, dict))
    except (AttributeError, IndexError, KeyError, TypeError):
        logger.warning("Gemini returned an unexpected shape; using deterministic")
        return None, "invalid_response"
    text = text.strip()
    if not text:
        return None, "empty_response"
    return text, "ok"


def generate_ai_summary(
    brief_or_metrics: dict[str, Any],
    *,
    api_key: str | None = None,
    model: str | None = None,
    http_client: Any = None,
    timeout: float = 30.0,
) -> str | None:
    """Return a Gemini 5-bullet brief, or ``None`` to signal fallback.

    Only aggregated metrics (see :func:`collect_aggregated_metrics`) are
    sent. A missing ``GEMINI_API_KEY``, rate limiting (HTTP 429), any other
    HTTP/transport error, or an empty/malformed response returns ``None``
    so callers fall back to the deterministic Markdown summary.
    """
    text, _status = _generate_ai_summary_with_status(
        brief_or_metrics, api_key=api_key, model=model,
        http_client=http_client, timeout=timeout)
    return text


gemini_summary = generate_ai_summary
summarize_with_gemini = generate_ai_summary


def build_ai_summary(
    brief_or_metrics: dict[str, Any],
    *,
    api_key: str | None = None,
    model: str | None = None,
    http_client: Any = None,
    timeout: float = 30.0,
) -> tuple[str | None, str]:
    """Like :func:`generate_ai_summary` but also returns a fallback status."""
    return _generate_ai_summary_with_status(
        brief_or_metrics, api_key=api_key, model=model,
        http_client=http_client, timeout=timeout)


# --------------------------------------------------------------------------- #
# Markdown rendering
# --------------------------------------------------------------------------- #


def render_markdown(brief: dict[str, Any]) -> str:
    latest = brief.get("latest_run") or {}
    failed_display = ", ".join(
        _as_list(latest.get("sources_failed") or brief.get("sources_failed")))
    ok_display = ", ".join(
        _as_list(latest.get("sources_ok") or brief.get("sources_ok")))
    lines = [
        "# Healthcare Data Platform - Daily Executive Brief "
        f"({brief.get('brief_date') or date.today().isoformat()})",
        "",
        f"**Status:** {brief.get('status_detail') or brief.get('status')}  ",
        f"**Generated:** {brief.get('generated_at', '')}  ",
        f"**Headline:** {brief.get('headline', '')}",
        "",
    ]
    ai_summary = brief.get("ai_summary")
    if ai_summary:
        lines += ["## Executive Brief (AI)", "", str(ai_summary).strip(), ""]
    else:
        lines += ["## Executive Brief", ""]
        lines += [f"- {bullet}" for bullet in build_executive_bullets(brief)]
        lines.append("")
        ai_status = brief.get("ai_summary_status")
        if ai_status and ai_status != "ok":
            lines += [
                f"_AI summary unavailable ({ai_status}); deterministic "
                "summary shown._",
                "",
            ]
    warnings = brief.get("warnings") or []
    degraded_warnings = [
        str(w) for w in warnings
        if w and "No daily sync summary" not in str(w)
    ]
    if degraded_warnings:
        lines += ["## Degraded-source warnings", ""]
        lines += [f"- {warning}" for warning in degraded_warnings]
        lines.append("")
    lines += [
        "## Pipeline",
        "",
        f"- Latest batch: `{latest.get('batch_id', '-')}` "
        f"({latest.get('mode', brief.get('mode', '-'))}, "
        f"started {latest.get('started_at', '-')})",
        f"- Sources OK: {ok_display or '-'}",
        f"- Sources failed: {failed_display or 'none'}",
        f"- Bronze rows inserted: {latest.get('bronze_rows', '-')} | "
        f"Silver rows: {latest.get('silver_rows', '-')} | "
        f"Quarantined: {latest.get('quarantined_rows', '-')}",
        "",
        "## Executive KPIs (Gold)",
        "",
    ]
    kpis: dict[str, Any] = brief.get("kpis") or {}
    if kpis:
        lines += ["| Metric | Value |", "|---|---|"]
        lines += [f"| {k} | {v} |" for k, v in sorted(kpis.items())]
    else:
        lines.append("_No KPIs yet - run a sync first._")
    lines += ["", "## Data Quality (latest batch rules)", ""]
    dq = brief.get("dq_results") or []
    if dq:
        lines += ["| Source | Rule | In | Passed | Failed |",
                  "|---|---|---|---|---|"]
        lines += [
            f"| {r.get('source', '')} | {r.get('rule', '')} | "
            f"{r.get('rows_in', '')} | {r.get('rows_passed', '')} | "
            f"{r.get('rows_failed', '')} |"
            for r in dq if isinstance(r, dict)
        ]
    else:
        lines.append("_No DQ results recorded._")
    lines += ["", "## Row counts by layer", ""]
    counts: dict[str, Any] = brief.get("row_counts") or brief.get("counts") or {}
    if counts:
        lines += ["| Table | Rows |", "|---|---|"]
        lines += [f"| {k} | {v} |" for k, v in sorted(counts.items())]
    lines += ["", "## Recommendation", "", str(brief.get("recommendation", "")), "",
              "_Zero PHI: openFDA public-use + CMS public provider data only._", ""]
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Healthcare daily executive brief")
    parser.add_argument("--db-path", default="", help="DuckDB path (default: env/local)")
    parser.add_argument("--run", action="store_true", help="run today's local sync first")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--output-dir", default="data/reports")
    parser.add_argument("--json-only", action="store_true")
    parser.add_argument(
        "--sync-json", default="",
        help="path to the JSON summary written by `python -m src.ingestion` "
             "(takes precedence over --db-path/--run)")
    parser.add_argument(
        "--mode", choices=["local", "databricks"], default=None,
        help="sync mode for --sync-json (default: infer from the summary); "
             "'databricks' optionally queries Gold KPIs/DQ via Databricks SQL")
    parser.add_argument(
        "--ai-summary", action="store_true",
        help="ask Gemini for a 5-bullet Executive Brief from aggregated "
             "metrics only (falls back to a deterministic summary)")
    parser.add_argument(
        "--output", default="",
        help="also write the Markdown brief to this file path")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    settings = Settings.from_env()
    db_path = Path(args.db_path) if args.db_path else settings.local_db_path
    if args.sync_json:
        brief = build_brief_from_sync_json(
            args.sync_json, mode=args.mode, settings=settings)
    elif args.run:
        from src.ingestion.local_pipeline import run_daily_local

        run_daily_local(settings, limit=args.limit)
        brief = build_brief(db_path)
    elif args.mode == "databricks":
        brief = build_brief_from_databricks(settings)
    else:
        brief = build_brief(db_path)

    if args.ai_summary:
        metrics = collect_aggregated_metrics(brief)
        brief["aggregated_metrics"] = metrics
        ai_text, ai_status = _generate_ai_summary_with_status(
            metrics,
            api_key=settings.gemini_api_key or None,
            model=settings.gemini_model or None,
        )
        brief["ai_summary"] = ai_text
        brief["ai_summary_status"] = ai_status
        brief["ai_summary_model"] = (
            settings.gemini_model
            or os.environ.get("GEMINI_MODEL", "").strip()
            or DEFAULT_GEMINI_MODEL
        )

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = brief.get("brief_date") or date.today().isoformat()
    (out_dir / f"daily_brief_{stamp}.json").write_text(
        json.dumps(brief, indent=2, default=str), encoding="utf-8")
    markdown = render_markdown(brief)
    (out_dir / f"daily_brief_{stamp}.md").write_text(markdown, encoding="utf-8")
    if args.output:
        output_path = Path(args.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(markdown, encoding="utf-8")
    print(json.dumps(brief, indent=2, default=str) if args.json_only else markdown)
    return 0


if __name__ == "__main__":
    sys.exit(main())
