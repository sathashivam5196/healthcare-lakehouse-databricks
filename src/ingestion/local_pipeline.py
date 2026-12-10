"""Local mode: fetch -> Bronze -> Silver -> Gold -> DQ, entirely in DuckDB.

Each source is fetched independently: if CMS is unreachable (e.g. Akamai
403 on some networks) the run is recorded as ``degraded``, the FDA sources
still publish, and the watermark only advances for sources that succeeded.
Pass ``strict=True`` to fail the run when any source fails.
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import Any

from src.ingestion.clients import CMSClient, OpenFDAClient, SourceUnavailableError
from src.ingestion.config import Settings
from src.ingestion.watermark import WatermarkStore
from src.transformations.local_duckdb import run_pipeline_from_batches

logger = logging.getLogger(__name__)


def fetch_all_sources(
    settings: Settings, limit: int, watermark: WatermarkStore
) -> tuple[dict[str, list[dict[str, Any]]], list[str], list[str], dict[str, date | None]]:
    """Returns (batches, sources_ok, sources_failed, latest_event_dates)."""
    batches: dict[str, list[dict[str, Any]]] = {}
    ok: list[str] = []
    failed: list[str] = []
    latest: dict[str, date | None] = {}

    fda = OpenFDAClient(
        api_key=settings.fda_api_key, timeout=settings.http_timeout_seconds,
        max_retries=settings.max_retries,
    )
    try:
        try:
            events = fda.fetch_adverse_events(
                limit=limit, since=watermark.get("adverse_events"))
            batches["adverse_events"] = [
                e.model_dump(by_alias=True, mode="json") for e in events]
            latest["adverse_events"] = max(
                (e.event_date for e in events if e.event_date), default=None)
            ok.append("adverse_events")
        except SourceUnavailableError as exc:
            logger.warning("%s", exc)
            failed.append("adverse_events")
            batches["adverse_events"] = []
        try:
            recalls = fda.fetch_enforcements(
                limit=limit, since=watermark.get("drug_recalls"))
            batches["drug_recalls"] = [
                r.model_dump(by_alias=True, mode="json") for r in recalls]
            latest["drug_recalls"] = max(
                (r.event_date for r in recalls if r.event_date), default=None)
            ok.append("drug_recalls")
        except SourceUnavailableError as exc:
            logger.warning("%s", exc)
            failed.append("drug_recalls")
            batches["drug_recalls"] = []
    finally:
        fda.close()

    cms = CMSClient(
        dataset_id=settings.cms_hospital_dataset_id,
        csv_url=settings.cms_hospital_csv_url,
        timeout=settings.http_timeout_seconds, max_retries=settings.max_retries,
    )
    try:
        try:
            hospitals = cms.fetch_hospitals(limit=limit)
            batches["hospitals"] = [
                h.model_dump(by_alias=True, mode="json") for h in hospitals]
            ok.append("hospitals")
        except SourceUnavailableError as exc:
            logger.warning("%s", exc)
            failed.append("hospitals")
            batches["hospitals"] = []
    finally:
        cms.close()
    return batches, ok, failed, latest


def run_daily_local(
    settings: Settings,
    limit: int = 500,
    batch_date: date | None = None,
    strict: bool = False,
) -> dict[str, Any]:
    batch_date = batch_date or date.today()
    batch_id = f"local-{batch_date.isoformat()}"
    watermark = WatermarkStore(settings.watermark_path)
    batches, ok, failed, latest = fetch_all_sources(settings, limit, watermark)
    summary = run_pipeline_from_batches(
        settings.local_db_path, batches, batch_id, batch_date=batch_date,
        mode="local", sources_ok=ok, sources_failed=failed,
        detail={"limit": limit, "fetched": {k: len(v) for k, v in batches.items()}},
    )
    for source in ok:
        if latest.get(source):
            watermark.advance(source, latest[source], batch_id)  # type: ignore[arg-type]
    summary["watermarks"] = {
        s: (watermark.get(s).isoformat() if watermark.get(s) else None)
        for s in ("adverse_events", "drug_recalls", "hospitals")
    }
    summary["db_path"] = str(Path(settings.local_db_path))
    if failed and strict:
        summary["status"] = "failed"
        raise RuntimeError(
            f"Strict local run failed sources: {failed} (summary={summary})")
    return summary
