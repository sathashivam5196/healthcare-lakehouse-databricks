"""AI Agent Ops script -- the single CLI a local ``pc-ai-agent`` calls daily.

    python -m src.agent_ops.daily_brief              # brief from latest local run
    python -m src.agent_ops.daily_brief --run        # run today's sync, then brief
    python -m src.agent_ops.daily_brief --json-only  # machine-readable stdout

Outputs ``data/reports/daily_brief_<date>.json`` and ``.md`` (executive
Markdown: pipeline status, DQ pass/fail, Gold KPIs, degraded sources).
If no local run exists yet the brief says so explicitly (status ``NO_RUN``)
instead of inventing numbers.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from src.ingestion.config import Settings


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


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, (date, datetime)):
        return obj.isoformat()
    return obj


def build_brief(db_path: str | Path, brief_date: date | None = None) -> dict[str, Any]:
    brief_date = brief_date or date.today()
    data = _read_db(Path(db_path))
    headline = {
        "NO_RUN": "No daily sync has run locally yet.",
        "success": "Daily sync completed; all sources healthy.",
        "degraded": "Daily sync completed with degraded sources (see below).",
        "failed": "Latest daily sync FAILED -- investigate before publishing KPIs.",
    }.get(str(data.get("status")), f"Pipeline status: {data.get('status')}")
    return {
        "report": "healthcare_daily_executive_brief",
        "generated_at": datetime.now(UTC).isoformat(),
        "brief_date": brief_date.isoformat(),
        "status": data.get("status"),
        "headline": headline,
        "recommendation": (
            "Run `python -m src.ingestion --mode local --limit 100`"
            if data.get("status") == "NO_RUN"
            else "Safe to publish Gold KPIs to the exec dashboard."
            if data.get("status") == "success"
            else "Publish with the degraded-source caveat; retry failed sources "
                 "on the next run (watermarks only advance on success)."),
        **{k: v for k, v in data.items() if k != "status"},
        "status_detail": data.get("status"),
    }


def render_markdown(brief: dict[str, Any]) -> str:
    latest = brief.get("latest_run") or {}
    failed = latest.get("sources_failed") or ""
    lines = [
        f"# Healthcare Data Platform - Daily Executive Brief ({brief['brief_date']})",
        "",
        f"**Status:** {brief.get('status_detail')}  ",
        f"**Generated:** {brief['generated_at']}  ",
        f"**Headline:** {brief['headline']}",
        "",
        "## Pipeline",
        "",
        f"- Latest batch: `{latest.get('batch_id', '-')}` "
        f"({latest.get('mode', '-')}, started {latest.get('started_at', '-')})",
        f"- Sources OK: {latest.get('sources_ok') or '-'}",
        f"- Sources failed: {failed or 'none'}",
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
            f"| {r['source']} | {r['rule']} | {r['rows_in']} | "
            f"{r['rows_passed']} | {r['rows_failed']} |" for r in dq
        ]
    else:
        lines.append("_No DQ results recorded._")
    lines += ["", "## Row counts by layer", ""]
    counts: dict[str, Any] = brief.get("row_counts") or {}
    if counts:
        lines += ["| Table | Rows |", "|---|---|"]
        lines += [f"| {k} | {v} |" for k, v in sorted(counts.items())]
    lines += ["", "## Recommendation", "", str(brief.get("recommendation", "")), "",
              "_Zero PHI: openFDA public-use + CMS public provider data only._", ""]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Healthcare daily executive brief")
    parser.add_argument("--db-path", default="", help="DuckDB path (default: env/local)")
    parser.add_argument("--run", action="store_true", help="run today's local sync first")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--output-dir", default="data/reports")
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    db_path = Path(args.db_path) if args.db_path else settings.local_db_path
    if args.run:
        from src.ingestion.local_pipeline import run_daily_local

        run_daily_local(settings, limit=args.limit)
    brief = build_brief(db_path)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = brief["brief_date"]
    (out_dir / f"daily_brief_{stamp}.json").write_text(
        json.dumps(brief, indent=2, default=str), encoding="utf-8")
    markdown = render_markdown(brief)
    (out_dir / f"daily_brief_{stamp}.md").write_text(markdown, encoding="utf-8")
    print(json.dumps(brief, indent=2, default=str) if args.json_only else markdown)
    return 0


if __name__ == "__main__":
    sys.exit(main())
