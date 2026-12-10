"""Medallion transformations: PySpark for Databricks, DuckDB for local mode."""

from src.transformations.local_duckdb import run_pipeline_from_batches

__all__ = ["run_pipeline_from_batches"]
