"""Medallion transformations: PySpark for Databricks, DuckDB for local mode.

``run_pipeline_from_batches`` is imported lazily (PEP 562): importing this
package -- e.g. ``src.transformations.bronze`` on Databricks Serverless --
must not require local-only packages such as ``duckdb`` or ``pydantic``
(pulled in by ``local_duckdb`` / ``src.ingestion.schemas``).
"""

from __future__ import annotations

from typing import Any

__all__ = ["run_pipeline_from_batches"]


def __getattr__(name: str) -> Any:
    if name == "run_pipeline_from_batches":
        from src.transformations.local_duckdb import run_pipeline_from_batches

        globals()[name] = run_pipeline_from_batches
        return run_pipeline_from_batches
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
