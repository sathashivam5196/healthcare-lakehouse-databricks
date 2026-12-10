"""Daily ingestion CLI.

Examples
--------
Local end-to-end (DuckDB, offline-demoable) smoke test::

    python -m src.ingestion --mode local --limit 100

Databricks                         (uploads NDJSON to a UC Volume and
triggers + polls the Asset-Bundle job)::

    python -m src.ingestion --mode databricks --limit 500
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

from src.ingestion.clients import SourceUnavailableError
from src.ingestion.config import Settings
from src.ingestion.databricks_mode import (
    DatabricksModeError,
    require_databricks_settings,
    upload_and_run,
)
from src.ingestion.local_pipeline import fetch_all_sources, run_daily_local
from src.ingestion.watermark import WatermarkStore


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Healthcare daily ingestion (openFDA + CMS)")
    p.add_argument("--mode", choices=["local", "databricks"], default="local")
    p.add_argument("--limit", type=int, default=500,
                   help="max rows per source per run (default 500)")
    p.add_argument("--batch-date", default="",
                   help="YYYY-MM-DD (default today)")
    p.add_argument("--db-path", default="", help="local DuckDB path (overrides env)")
    p.add_argument("--watermark-file", default="", help="watermark JSON (overrides env)")
    p.add_argument("--strict", action="store_true",
                   help="local: exit non-zero if any source failed")
    return p


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    settings = Settings.from_env()
    if args.db_path:
        settings = Settings(**{**settings.__dict__, "local_db_path": Path(args.db_path)})
    if args.watermark_file:
        settings = Settings(
            **{**settings.__dict__, "watermark_path": Path(args.watermark_file)})
    batch_date = (date.fromisoformat(args.batch_date) if args.batch_date
                  else date.today())

    if args.mode == "local":
        summary = run_daily_local(settings, limit=args.limit,
                                  batch_date=batch_date, strict=args.strict)
        print(json.dumps(summary, indent=2, default=str))
        return 0 if summary["status"] != "failed" else 1

    # Databricks mode
    try:
        require_databricks_settings(settings)  # fail fast before any network fetch
        batch_id = f"databricks-{batch_date.isoformat()}"
        watermark = WatermarkStore(settings.watermark_path)
        batches, ok, failed, latest = fetch_all_sources(settings, args.limit, watermark)
        if failed and args.strict:
            print(json.dumps({"status": "failed", "failed": failed}, indent=2))
            return 1
        result = upload_and_run(settings, batches, batch_id, batch_date)
        for source in ok:
            if latest.get(source):
                watermark.advance(source, latest[source], batch_id)  # type: ignore[arg-type]
        print(json.dumps({"status": result["status"], "run_id": result["run_id"],
                          "failed_sources": failed, "manifest": result["manifest"]},
                         indent=2, default=str))
        return 0
    except (DatabricksModeError, SourceUnavailableError) as exc:
        print(json.dumps({"status": "failed", "error": str(exc)}, indent=2))
        return 2


if __name__ == "__main__":
    sys.exit(main())
