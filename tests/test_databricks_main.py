"""Databricks entrypoint: bundle-root sys.path bootstrap + exit handling."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from src.transformations import databricks_main

ROOT = Path(__file__).resolve().parents[1]
MAIN = ROOT / "src" / "transformations" / "databricks_main.py"


def _exec_source(namespace: dict) -> dict:
    source = MAIN.read_text(encoding="utf-8")
    exec(compile(source, str(MAIN), "exec"), namespace)
    return namespace


def _run_as_main(rc: int) -> None:
    # Exec the real ``__main__`` block with main() stubbed to return ``rc``.
    source = MAIN.read_text(encoding="utf-8")
    stub = f"main = lambda: {rc}\n"
    source = source.replace('if __name__ == "__main__":',
                            stub + 'if __name__ == "__main__":', 1)
    ns = {"__name__": "__main__", "__file__": str(MAIN)}
    exec(compile(source, str(MAIN), "exec"), ns)


def test_resolve_bundle_root_from_dunder_file():
    assert databricks_main._resolve_bundle_root() == ROOT


def test_ensure_bundle_root_inserts_once_at_syspath_zero():
    saved = list(sys.path)
    try:
        sys.path[:] = [p for p in sys.path if p != str(ROOT)]
        assert databricks_main._ensure_bundle_root_on_syspath() == ROOT
        assert sys.path[0] == str(ROOT)
        databricks_main._ensure_bundle_root_on_syspath()
        assert sys.path.count(str(ROOT)) == 1
    finally:
        sys.path[:] = saved


def test_fallback_walks_up_from_cwd_without_dunder_file(monkeypatch):
    monkeypatch.delattr(databricks_main, "__file__", raising=False)
    monkeypatch.chdir(ROOT / "src" / "transformations")
    assert databricks_main._resolve_bundle_root() == ROOT


def test_exec_without_dunder_file_finds_bundle_root_from_cwd(monkeypatch):
    # IPython/serverless kernels may exec the file with no __file__.
    saved = list(sys.path)
    try:
        sys.path[:] = [p for p in sys.path if p != str(ROOT)]
        monkeypatch.chdir(ROOT / "src" / "transformations")
        ns = _exec_source({"__name__": "exec_without_file"})
        assert ns["_resolve_bundle_root"]() == ROOT
        assert sys.path[0] == str(ROOT)
    finally:
        sys.path[:] = saved


def test_exec_with_dunder_file_resolves_root_from_any_cwd(tmp_path, monkeypatch):
    saved = list(sys.path)
    try:
        sys.path[:] = [p for p in sys.path if p != str(ROOT)]
        monkeypatch.chdir(tmp_path)
        ns = _exec_source({"__name__": "exec_with_file", "__file__": str(MAIN)})
        assert ns["_resolve_bundle_root"]() == ROOT
        assert sys.path[0] == str(ROOT)
    finally:
        sys.path[:] = saved


def test_bootstrap_precedes_src_imports():
    source = MAIN.read_text(encoding="utf-8")
    assert "Path(__file__).resolve().parents[2]" in source
    assert source.index("_ensure_bundle_root_on_syspath()") < source.index("\n    from src.")


def test_main_block_success_does_not_raise_system_exit():
    _run_as_main(0)  # must not raise SystemExit on the serverless kernel


def test_main_block_failure_exits_with_rc():
    with pytest.raises(SystemExit) as excinfo:
        _run_as_main(3)
    assert excinfo.value.code == 3


def test_databricks_modules_import_without_duckdb():
    """Bronze/Silver/Gold/entrypoint import in a fresh interpreter with
    ``duckdb`` (and the other local-only deps) blocked, mimicking Databricks
    Serverless where those packages are unavailable. A subprocess is used so
    already-imported modules in this test process cannot mask an eager import.
    """
    code = textwrap.dedent(
        """
        import importlib
        import importlib.abc
        import sys

        BLOCKED = {"duckdb", "httpx", "pydantic", "dotenv", "databricks"}


        class Blocker(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname.split(".")[0] in BLOCKED:
                    raise ModuleNotFoundError(
                        f"No module named {fullname!r}", name=fullname
                    )
                return None


        sys.meta_path.insert(0, Blocker())
        for mod in list(sys.modules):
            if mod.split(".")[0] in BLOCKED:
                del sys.modules[mod]

        for name in (
            "src.transformations.bronze",
            "src.transformations.silver",
            "src.transformations.gold",
            "src.transformations.databricks_main",
        ):
            module = importlib.import_module(name)
            assert module is not None, name

        assert "duckdb" not in sys.modules
        print("ok")
        """
    )
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""),
    }
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert "ok" in result.stdout


def test_run_pipeline_from_batches_still_importable_from_package():
    """The lazy ``__getattr__`` preserves the public package-level import."""
    import src.transformations as transformations
    from src.transformations.local_duckdb import (
        run_pipeline_from_batches as direct,
    )

    assert "run_pipeline_from_batches" in transformations.__all__
    assert transformations.run_pipeline_from_batches is direct
