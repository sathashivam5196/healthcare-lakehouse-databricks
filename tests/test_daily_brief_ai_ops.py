"""AI Ops daily brief: sync-JSON input, Databricks enrichment, Gemini summary.

All HTTP is mocked (``httpx.MockTransport`` / monkeypatched ``httpx.post``);
no network, no real secrets. Covers the Gemini happy path (only aggregated
metrics leave the process), the missing-key and rate-limited fallbacks, and
the Databricks Statement Execution lookup with its sync-JSON fallback.
"""

import json
from pathlib import Path
from types import SimpleNamespace

import httpx

from src.agent_ops.daily_brief import (
    build_ai_summary,
    build_brief_from_sync_json,
    build_executive_bullets,
    collect_aggregated_metrics,
    generate_ai_summary,
)
from src.ingestion.config import Settings

ROOT = Path(__file__).resolve().parents[1]

LOCAL_SYNC = {
    "batch_id": "local-2026-12-11",
    "batch_date": "2026-12-11",
    "status": "degraded",
    "bronze_inserted": {"adverse_events": 10, "drug_recalls": 5, "hospitals": 0},
    "kpis": {
        "adverse_events_total": 9.0,
        "drug_recalls_total": 5.0,
        "hospitals_total": 120.0,
        "quarantined_rows": 2.0,
        "dq_pass_rate_pct": 93.3,
    },
    "counts": {"quarantined_rows": 2, "silver_rows": 14},
    "sources_ok": ["adverse_events", "drug_recalls"],
    "sources_failed": ["hospitals"],
    # Poison fields: must never be sent to Gemini.
    "payload_json": "PATIENT-SECRET-123",
    "raw_payload": {"patient_secret": "PATIENT-SECRET-123"},
}

DATABRICKS_SYNC = {
    "status": "success",
    "run_id": 4242,
    "failed_sources": [],
    "manifest": {
        "batch_id": "databricks-2026-12-11",
        "batch_date": "2026-12-11",
        "catalog": "healthcare_dev",
        "files": {
            "adverse_events": {"path": "/Volumes/x/adverse.ndjson", "rows": 100},
            "drug_recalls": {"path": "/Volumes/x/recalls.ndjson", "rows": 5},
            "hospitals": {"path": "/Volumes/x/hospitals.ndjson", "rows": 7},
        },
    },
}

AI_BULLETS = (
    "- Pipeline status: degraded (CMS hospitals down).\n"
    "- Rows ingested: 15 total.\n"
    "- DQ pass rate 93.3% with 2 quarantined rows.\n"
    "- CMS hospitals degraded, possible HTTP 403 bot-blocking.\n"
    "- Recommended action: publish with caveat, retry CMS next run."
)


def _write_sync(tmp_path: Path, payload: dict, name: str = "sync-summary.json") -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _gemini_response(text: str = AI_BULLETS, status_code: int = 200) -> httpx.Response:
    return httpx.Response(
        status_code,
        json={
            "candidates": [
                {"content": {"parts": [{"text": text}]}},
            ]
        },
    )


def _databricks_settings(**overrides) -> Settings:
    values = {
        "databricks_host": "https://dbc.example.invalid",
        "databricks_token": "test-token",
        "databricks_sql_warehouse_id": "wh-123",
        "uc_catalog": "healthcare_dev",
    }
    values.update(overrides)
    return Settings(**values)


def _databricks_handler(captured: list[dict]):
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else {}
        captured.append({"url": str(request.url), "body": body,
                         "headers": dict(request.headers),
                         "method": request.method})
        if request.method == "GET":  # warehouse discovery
            return httpx.Response(200, json={
                "warehouses": [{"id": "wh-running", "state": "RUNNING"}]})
        statement = body.get("statement", "")
        if "gold_exec_kpis" in statement:
            return httpx.Response(200, json={
                "statement_id": "s-kpi",
                "status": {"state": "SUCCEEDED"},
                "result": {
                    "column_names": [
                        "metric_name", "metric_value", "metric_date", "batch_id"],
                    "data_array": [
                        ["adverse_events_total", "100", "2026-12-11",
                         "databricks-2026-12-11"],
                        ["drug_recalls_total", "5", "2026-12-11",
                         "databricks-2026-12-11"],
                        ["hospitals_total", "7", "2026-12-11",
                         "databricks-2026-12-11"],
                        ["quarantined_rows", "2", "2026-12-11",
                         "databricks-2026-12-11"],
                        ["dq_pass_rate_pct", "98.0", "2026-12-11",
                         "databricks-2026-12-11"],
                    ],
                },
            })
        if "ops_dq_results" in statement:
            return httpx.Response(200, json={
                "statement_id": "s-dq",
                "status": {"state": "SUCCEEDED"},
                "result": {
                    "column_names": [
                        "source", "rule", "rows_in", "rows_passed", "rows_failed"],
                    "data_array": [
                        ["adverse_events", "adverse_standard", "100", "98", "2"],
                        ["drug_recalls", "recall_standard", "5", "5", "0"],
                    ],
                },
            })
        return httpx.Response(404, json={"error": "unexpected statement"})

    return handler


# --------------------------------------------------------------------------- #
# Sync JSON -> deterministic brief
# --------------------------------------------------------------------------- #


def test_sync_json_local_brief_and_deterministic_bullets(tmp_path):
    path = _write_sync(tmp_path, LOCAL_SYNC)
    brief = build_brief_from_sync_json(path, mode="local")
    assert brief["status"] == "degraded"
    assert brief["mode"] == "local"
    assert brief["total_rows_ingested"] == 15
    assert brief["sources_failed"] == ["hospitals"]
    assert brief["databricks_status"] == "not_attempted_local_mode"

    bullets = build_executive_bullets(brief)
    assert len(bullets) == 5
    assert "degraded" in bullets[0]
    assert "15 total" in bullets[1]
    assert "93.3%" in bullets[2]
    assert "quarantined" in bullets[2] and "2" in bullets[2]
    assert "CMS" in bullets[3] and "403" in bullets[3]
    assert "Recommended action" in bullets[4]

    metrics = collect_aggregated_metrics(brief)
    assert metrics["rows_ingested_total"] == 15
    assert metrics["cms_degraded"] is True
    assert "PATIENT-SECRET" not in json.dumps(metrics)


def test_sync_json_databricks_manifest_inferred_without_mode(tmp_path):
    path = _write_sync(tmp_path, DATABRICKS_SYNC)
    # Every Databricks call fails -> graceful fallback to the sync JSON.
    # (Injected client: no real network regardless of local .env values.)
    client = httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(503, json={})))
    brief = build_brief_from_sync_json(
        path, settings=Settings(databricks_host="", databricks_token=""),
        http_client=client)
    assert brief["mode"] == "databricks"
    assert brief["batch_id"] == "databricks-2026-12-11"
    assert brief["total_rows_ingested"] == 112
    assert brief["run_id"] == 4242
    assert brief["databricks_status"] in ("skipped_no_credentials", "fallback")


# --------------------------------------------------------------------------- #
# Gemini: mocked success, only aggregated metrics sent
# --------------------------------------------------------------------------- #


def test_gemini_mocked_success_sends_only_aggregated_metrics():
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append({
            "url": str(request.url),
            "body": json.loads(request.content),
            "api_key": request.headers.get("x-goog-api-key"),
        })
        return _gemini_response()

    brief = build_brief_from_sync_json(dict(LOCAL_SYNC), mode="local")
    client = httpx.Client(transport=httpx.MockTransport(handler))
    text = generate_ai_summary(
        brief, api_key="test-key", model="gemini-test-flash", http_client=client)
    assert text == AI_BULLETS
    assert len(captured) == 1
    assert "gemini-test-flash" in captured[0]["url"]
    assert captured[0]["api_key"] == "test-key"
    sent = json.dumps(captured[0]["body"])
    assert "PATIENT-SECRET" not in sent
    assert "payload_json" not in sent
    prompt = captured[0]["body"]["contents"][0]["parts"][0]["text"]
    assert "rows_ingested_total" in prompt and "dq_pass_rate_pct" in prompt


def test_gemini_model_env_override(monkeypatch):
    captured: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(str(request.url))
        return _gemini_response("- Pipeline status: ok")

    monkeypatch.setenv("GEMINI_API_KEY", "env-key")
    monkeypatch.setenv("GEMINI_MODEL", "gemini-custom-flash")
    brief = build_brief_from_sync_json(dict(LOCAL_SYNC), mode="local")
    client = httpx.Client(transport=httpx.MockTransport(handler))
    text = generate_ai_summary(brief, http_client=client)
    assert text == "- Pipeline status: ok"
    assert captured and "gemini-custom-flash" in captured[0]


def test_gemini_missing_key_and_rate_limit_fall_back(monkeypatch):
    brief = build_brief_from_sync_json(dict(LOCAL_SYNC), mode="local")

    def exploding_handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Gemini must not be called without a key")

    client = httpx.Client(transport=httpx.MockTransport(exploding_handler))
    assert generate_ai_summary(brief, api_key="", http_client=client) is None
    text, status = build_ai_summary(brief, api_key="", http_client=client)
    assert text is None and status == "missing_api_key"

    rate_limited = httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(429, json={})))
    assert generate_ai_summary(
        brief, api_key="k", http_client=rate_limited) is None
    text, status = build_ai_summary(brief, api_key="k", http_client=rate_limited)
    assert text is None and status == "rate_limited"


# --------------------------------------------------------------------------- #
# CLI: --sync-json / --output / --ai-summary (mocked at httpx level)
# --------------------------------------------------------------------------- #


def test_cli_ai_summary_writes_output_file(tmp_path, monkeypatch):
    sync_path = _write_sync(tmp_path, LOCAL_SYNC)
    out_md = tmp_path / "daily_brief.md"
    reports = tmp_path / "reports"
    captured: dict = {}

    def fake_post(url, headers=None, json=None, timeout=None):  # noqa: A002 - httpx kwarg
        captured["url"] = url
        captured["headers"] = headers or {}
        captured["payload"] = json
        return SimpleNamespace(
            status_code=200,
            text="",
            json=lambda: {
                "candidates": [
                    {"content": {"parts": [{"text": AI_BULLETS}]}}],
            },
        )

    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    monkeypatch.delenv("GEMINI_MODEL", raising=False)
    monkeypatch.setattr(httpx, "post", fake_post)
    from src.agent_ops.daily_brief import main

    assert main([
        "--sync-json", str(sync_path), "--mode", "local", "--ai-summary",
        "--output", str(out_md), "--output-dir", str(reports),
    ]) == 0
    markdown = out_md.read_text(encoding="utf-8")
    assert "Executive Brief (AI)" in markdown
    assert "Pipeline status: degraded (CMS hospitals down)" in markdown
    assert "PATIENT-SECRET" not in json.dumps(captured["payload"])
    assert "gemini-2.5-flash" in captured["url"]
    assert captured["headers"].get("x-goog-api-key") == "test-key"


def test_cli_without_gemini_key_falls_back_to_deterministic(tmp_path, monkeypatch):
    sync_path = _write_sync(tmp_path, LOCAL_SYNC)
    out_md = tmp_path / "daily_brief.md"
    reports = tmp_path / "reports"

    def fail_post(*args, **kwargs):
        raise AssertionError("Gemini must not be called without a key")

    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setattr(httpx, "post", fail_post)
    from src.agent_ops.daily_brief import main

    assert main([
        "--sync-json", str(sync_path), "--ai-summary",
        "--output", str(out_md), "--output-dir", str(reports),
    ]) == 0
    markdown = out_md.read_text(encoding="utf-8")
    assert "## Executive Brief" in markdown
    assert "- **Pipeline status:** degraded" in markdown
    assert "CMS" in markdown and "403" in markdown
    brief_json = json.loads(
        (reports / "daily_brief_2026-12-11.json").read_text(encoding="utf-8"))
    assert brief_json["ai_summary"] is None
    assert brief_json["ai_summary_status"] == "missing_api_key"


# --------------------------------------------------------------------------- #
# Databricks enrichment + warehouse-paused fallback
# --------------------------------------------------------------------------- #


def test_databricks_mode_queries_kpis_and_dq(tmp_path):
    path = _write_sync(tmp_path, DATABRICKS_SYNC)
    captured: list[dict] = []
    client = httpx.Client(
        transport=httpx.MockTransport(_databricks_handler(captured)))
    brief = build_brief_from_sync_json(
        path, mode="databricks", settings=_databricks_settings(),
        http_client=client)
    assert brief["databricks_status"] == "ok"
    assert brief["kpis"]["adverse_events_total"] == 100.0
    assert brief["kpis"]["dq_pass_rate_pct"] == 98.0
    assert brief["dq_results"][0]["rows_failed"] == 2
    assert brief["total_rows_ingested"] == 112
    statements = [c["body"].get("statement", "") for c in captured]
    assert any("healthcare_dev.gold.gold_exec_kpis" in s for s in statements)
    assert any("healthcare_dev.ops.ops_dq_results" in s for s in statements)
    assert all(c["body"].get("warehouse_id") == "wh-123" for c in captured)


def test_databricks_warehouse_down_falls_back_to_sync_json(tmp_path):
    path = _write_sync(tmp_path, DATABRICKS_SYNC)

    def paused_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"error_code": "ENDPOINT_UNAVAILABLE"})

    client = httpx.Client(transport=httpx.MockTransport(paused_handler))
    brief = build_brief_from_sync_json(
        path, mode="databricks", settings=_databricks_settings(),
        http_client=client)
    assert brief["status"] == "success"
    assert brief["total_rows_ingested"] == 112
    assert brief["databricks_status"] == "fallback"
    assert brief["databricks_source"] == "sync_json"
    bullets = build_executive_bullets(brief)
    assert "112 total" in bullets[1]


def test_databricks_no_warehouse_id_falls_back(tmp_path):
    path = _write_sync(tmp_path, DATABRICKS_SYNC)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":  # discovery finds no warehouse
            return httpx.Response(200, json={"warehouses": []})
        return httpx.Response(400, json={"error": "no warehouse"})

    settings = _databricks_settings(databricks_sql_warehouse_id="")
    client = httpx.Client(transport=httpx.MockTransport(handler))
    brief = build_brief_from_sync_json(
        path, mode="databricks", settings=settings, http_client=client)
    assert brief["databricks_status"] == "fallback"
    assert brief["total_rows_ingested"] == 112


def test_databricks_warehouse_discovered_when_id_not_configured(tmp_path):
    path = _write_sync(tmp_path, DATABRICKS_SYNC)
    captured: list[dict] = []
    client = httpx.Client(
        transport=httpx.MockTransport(_databricks_handler(captured)))
    settings = _databricks_settings(databricks_sql_warehouse_id="")
    brief = build_brief_from_sync_json(
        path, mode="databricks", settings=settings, http_client=client)
    assert brief["databricks_status"] == "ok"
    assert brief["kpis"]["adverse_events_total"] == 100.0
    assert any(c["method"] == "GET" for c in captured)
    posts = [c for c in captured if c["method"] == "POST"]
    assert posts and all(
        c["body"].get("warehouse_id") == "wh-running" for c in posts)


# --------------------------------------------------------------------------- #
# Workflow artifact wiring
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


def test_daily_sync_workflow_ai_ops_brief_step():
    text = (ROOT / ".github" / "workflows" / "daily_sync.yml").read_text(
        encoding="utf-8")
    # Off-peak minute (17 past 02:00 UTC) to avoid the congested top-of-hour.
    assert 'cron: "17 2 * * *"' in text
    steps = _workflow_steps(text)
    validate_idx = next(
        i for i, c in enumerate(steps) if "Validate sync summary" in c)
    brief_idx = next(
        i for i, c in enumerate(steps) if "AI Ops Executive Brief" in c)
    upload_idx = next(
        i for i, c in enumerate(steps)
        if "upload-artifact" in c and "daily_brief.md" in c)
    assert validate_idx < brief_idx < upload_idx

    brief_step = steps[brief_idx]
    assert "set -euo pipefail" in brief_step
    assert "python -m src.agent_ops.daily_brief --sync-json sync-summary.json" \
        in brief_step
    assert "--ai-summary" in brief_step
    assert "--output daily_brief.md" in brief_step
    assert "GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}" in brief_step
    assert 'cat daily_brief.md >> "$GITHUB_STEP_SUMMARY"' in brief_step

    determine = next(c for c in steps if "Determine mode" in c)
    assert "mode=databricks" in determine and "mode=local" in determine
    assert "DATABRICKS_HOST" in determine and "DATABRICKS_TOKEN" in determine
