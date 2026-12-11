"""Databricks mode: upload NDJSON batches to a Unity Catalog Volume via the
Databricks SDK Files API, trigger the daily job, and poll to completion.

Files land at ``<volume>/<source>/<batch_id>.ndjson`` (one JSON object per
line, raw API payloads preserved) plus a ``<batch_id>.manifest.json``.
The job (``src.transformations.databricks_main``) consumes exactly that
layout. NDJSON is used instead of Parquet so the client needs no
pandas/pyarrow -- the Spark job reads it natively.
"""

from __future__ import annotations

import io
import json
import logging
import time
from collections.abc import Callable, Iterable
from datetime import date
from typing import Any

from src.ingestion.config import Settings

logger = logging.getLogger(__name__)


class DatabricksModeError(RuntimeError):
    pass


def batch_paths(volume: str, source: str, batch_id: str) -> tuple[str, str]:
    clean = volume.rstrip("/")
    return (f"{clean}/{source}/{batch_id}.ndjson",
            f"{clean}/{source}/{batch_id}.manifest.json")


def to_ndjson_bytes(payloads: list[dict[str, Any]]) -> bytes:
    lines = [json.dumps(p, default=str) for p in payloads]
    return ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")


def _find_job_id(workspace: Any, target: str) -> str | None:
    """Job id for ``target``, including Asset Bundle dev-renamed jobs.

    The Jobs API ``name`` filter is exact, so a dev job renamed to
    ``[dev <user>] <target>`` is missed by a name-filtered list. Try the exact
    lookup first, then scan all jobs matching ``name == target`` or a
    bundle-dev suffix ``name.endswith(f"] {target}")``.
    """
    def collect(jobs: Iterable[Any]) -> list[Any]:
        matches = []
        for job in jobs:
            name = getattr(job, "name", None)
            if name and (name == target or name.endswith(f"] {target}")):
                matches.append(job)
        return matches

    matches = collect(workspace.jobs.list(name=target))
    if not matches:
        matches = collect(workspace.jobs.list())
    return str(matches[0].job_id) if matches else None


def require_databricks_settings(settings: Settings) -> None:
    missing = [n for n, v in (("DATABRICKS_HOST", settings.databricks_host),
                              ("DATABRICKS_TOKEN", settings.databricks_token))
               if not v]
    if missing:
        raise DatabricksModeError(
            f"Databricks mode needs {', '.join(missing)} set (see .env.example). "
            "Use --mode local for an offline DuckDB run.")


def upload_and_run(
    settings: Settings,
    batches: dict[str, list[dict[str, Any]]],
    batch_id: str,
    batch_date: date,
    *,
    poll_interval_seconds: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
    workspace: Any | None = None,
) -> dict[str, Any]:
    """Upload batches, trigger the job, poll until terminal. Returns run info."""
    require_databricks_settings(settings)
    if workspace is None:
        try:
            from databricks.sdk import WorkspaceClient
        except ImportError as exc:  # pragma: no cover
            raise DatabricksModeError(
                "databricks-sdk is not installed; pip install -e .") from exc
        workspace = WorkspaceClient(
            host=settings.databricks_host, token=settings.databricks_token)

    manifest: dict[str, Any] = {"batch_id": batch_id, "batch_date": batch_date.isoformat(),
                                "catalog": settings.uc_catalog, "files": {}}
    for source, payloads in batches.items():
        data_path, manifest_path = batch_paths(
            settings.uc_landing_volume, source, batch_id)
        workspace.files.upload(data_path, io.BytesIO(to_ndjson_bytes(payloads)),
                               overwrite=True)
        entry = {"path": data_path, "rows": len(payloads)}
        workspace.files.upload(
            manifest_path,
            io.BytesIO(json.dumps({**manifest, "source": source, **entry},
                                  indent=2).encode()),
            overwrite=True)
        manifest["files"][source] = entry
        logger.info("uploaded to Unity Catalog Volume %s rows=%d",
                    data_path, len(payloads))

    job_id = settings.databricks_job_id
    if not job_id:
        target = settings.databricks_job_name
        found = _find_job_id(workspace, target)
        if found is None:
            raise DatabricksModeError(
                f"no Databricks job named {target!r}; set "
                "DATABRICKS_JOB_ID or deploy the Asset Bundle "
                "(databricks bundle deploy -t dev).")
        job_id = found
    parameters = {"catalog": settings.uc_catalog, "batch_id": batch_id,
                  "batch_date": batch_date.isoformat(),
                  "landing_volume": settings.uc_landing_volume}
    run = workspace.jobs.run_now(job_id=int(job_id), job_parameters=parameters)
    run_id = run.run_id
    logger.info("triggered job %s run %s", job_id, run_id)

    deadline_polls = int(settings.databricks_poll_timeout_seconds
                         / max(poll_interval_seconds, 1)) + 1
    for _ in range(deadline_polls):
        current = workspace.jobs.get_run(run_id)
        state = getattr(getattr(current, "state", None), "life_cycle_state", None)
        state_name = getattr(state, "name", str(state))
        result = getattr(getattr(current, "state", None), "result_state", None)
        result_name = getattr(result, "name", None)
        logger.info("run %s state=%s result=%s", run_id, state_name, result_name)
        if result_name == "SUCCESS":
            return {"run_id": run_id, "job_id": int(job_id), "status": "success",
                    "manifest": manifest}
        if result_name in ("FAILED", "CANCELED", "TIMEDOUT"):
            raise DatabricksModeError(
                f"Databricks run {run_id} ended {result_name}; see job run output.")
        sleep(poll_interval_seconds)
    raise DatabricksModeError(
        f"Timed out polling Databricks run {run_id} after "
        f"{settings.databricks_poll_timeout_seconds}s.")
