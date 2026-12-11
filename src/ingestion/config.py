"""Runtime settings (env-driven, no secrets in code)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


#: Default Gemini model for the AI Ops executive brief (free-tier Flash model).
#: Overridable via the ``GEMINI_MODEL`` env var / repo variable.
DEFAULT_GEMINI_MODEL = "gemini-2.5-flash"


@dataclass(frozen=True)
class Settings:
    """All tunables for a daily sync. Loaded via :meth:`from_env`."""

    fda_api_key: str = ""
    cms_hospital_dataset_id: str = "e9ca9364-c91a-4a83-9e4b-081d0fb1c97f"
    cms_hospital_csv_url: str = ""
    databricks_host: str = ""
    databricks_token: str = ""
    uc_catalog: str = "healthcare_dev"
    uc_landing_volume: str = "/Volumes/healthcare_dev/landing/raw_files"
    databricks_job_id: str = ""
    databricks_job_name: str = "healthcare_daily_job"
    databricks_poll_timeout_seconds: int = 1800
    # Optional SQL warehouse for the AI Ops brief's Databricks KPI/DQ lookup
    # (Statement Execution API). Empty = discover one via the warehouses API;
    # any failure (paused/unconfigured) falls back to the sync JSON alone.
    databricks_sql_warehouse_id: str = ""
    gemini_api_key: str = ""
    gemini_model: str = DEFAULT_GEMINI_MODEL
    local_db_path: Path = Path("data/healthcare_local.duckdb")
    watermark_path: Path = Path("data/state/watermark.json")
    http_timeout_seconds: float = 60.0
    max_retries: int = 4

    @classmethod
    def from_env(cls) -> Settings:
        try:
            from dotenv import load_dotenv

            load_dotenv()
        except ImportError:  # pragma: no cover - dotenv is a core dep
            pass
        volume = _env("UC_LANDING_VOLUME", "/Volumes/healthcare_dev/landing/raw_files")
        catalog = _env("UC_CATALOG", "healthcare_dev")
        if catalog not in volume:
            volume = f"/Volumes/{catalog}/landing/raw_files"
        return cls(
            fda_api_key=_env("FDA_API_KEY"),
            cms_hospital_dataset_id=_env(
                "CMS_HOSPITAL_DATASET_ID", "e9ca9364-c91a-4a83-9e4b-081d0fb1c97f"
            ),
            cms_hospital_csv_url=_env("CMS_HOSPITAL_CSV_URL"),
            databricks_host=_env("DATABRICKS_HOST"),
            databricks_token=_env("DATABRICKS_TOKEN"),
            uc_catalog=catalog,
            uc_landing_volume=volume,
            databricks_job_id=_env("DATABRICKS_JOB_ID"),
            databricks_job_name=_env("DATABRICKS_JOB_NAME", "healthcare_daily_job"),
            databricks_poll_timeout_seconds=int(
                _env("DATABRICKS_POLL_TIMEOUT_SECONDS", "1800") or "1800"
            ),
            databricks_sql_warehouse_id=(
                _env("DATABRICKS_SQL_WAREHOUSE_ID")
                or _env("DATABRICKS_WAREHOUSE_ID")
            ),
            gemini_api_key=_env("GEMINI_API_KEY"),
            gemini_model=_env("GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
            or DEFAULT_GEMINI_MODEL,
            local_db_path=Path(_env("LOCAL_DB_PATH", "data/healthcare_local.duckdb")),
            watermark_path=Path(_env("WATERMARK_PATH", "data/state/watermark.json")),
        )
