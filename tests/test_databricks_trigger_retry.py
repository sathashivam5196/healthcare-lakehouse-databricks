"""Tests for transient-error retry around Databricks ``run_now``/``get_run``.

The Dec-2026 outage ("Triggering new runs ... temporarily disabled") failed
the whole daily sync on the first API error; these tests lock in the
exponential-backoff retry that now absorbs transient faults while still
failing fast on real configuration errors.
"""

from datetime import date
from types import SimpleNamespace

import pytest

from src.ingestion.config import Settings
from src.ingestion.databricks_mode import (
    _call_with_transient_retry,
    is_transient_databricks_error,
    upload_and_run,
)


class _TransientError(RuntimeError):
    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        if status_code is not None:
            self.status_code = status_code


class _ScriptedJobs:
    def __init__(self, run_now_effects=(), get_run_effects=()):
        self.run_now_effects = list(run_now_effects)
        self.get_run_effects = list(get_run_effects)
        self.run_now_calls = 0
        self.get_run_calls = 0

    def run_now(self, job_id, job_parameters):
        self.run_now_calls += 1
        if self.run_now_effects:
            effect = self.run_now_effects.pop(0)
            if isinstance(effect, Exception):
                raise effect
        return SimpleNamespace(run_id=555)

    def get_run(self, run_id):
        self.get_run_calls += 1
        if self.get_run_effects:
            effect = self.get_run_effects.pop(0)
            if isinstance(effect, Exception):
                raise effect
        state = SimpleNamespace(
            life_cycle_state=SimpleNamespace(name="TERMINATED"),
            result_state=SimpleNamespace(name="SUCCESS"))
        return SimpleNamespace(state=state)


class _FakeWorkspace:
    def __init__(self, jobs):
        self.jobs = jobs
        self.files = SimpleNamespace(upload=lambda *a, **k: None)


def _settings() -> Settings:
    return Settings(
        databricks_host="https://dbc.example.com",
        databricks_token="token",
        databricks_job_id="123",
        databricks_poll_timeout_seconds=60)


def test_classifies_known_transient_messages_and_statuses():
    assert is_transient_databricks_error(_TransientError(
        "NotFound: Triggering new runs for organization 747 is currently "
        "disabled temporarily."))
    assert is_transient_databricks_error(_TransientError("429 Too Many Requests"))
    assert is_transient_databricks_error(_TransientError("boom", status_code=503))
    assert is_transient_databricks_error(_TransientError("connection reset by peer"))


def test_does_not_retry_configuration_errors():
    assert not is_transient_databricks_error(
        _TransientError("no Databricks job named 'healthcare_daily_job'"))
    assert not is_transient_databricks_error(
        _TransientError("InvalidSchema: No connection adapters were found"))
    assert not is_transient_databricks_error(
        _TransientError("401 Unauthorized", status_code=401))
    assert not is_transient_databricks_error(
        _TransientError("403 Forbidden", status_code=403))


def test_retry_helper_retries_transient_then_succeeds():
    calls = {"n": 0}
    sleeps: list[float] = []

    def operation():
        calls["n"] += 1
        if calls["n"] < 3:
            raise _TransientError("temporarily disabled")
        return "ok"

    result = _call_with_transient_retry(
        operation, what="test", attempts=5,
        base_delay_seconds=1.0, sleep=sleeps.append)

    assert result == "ok"
    assert calls["n"] == 3
    assert sleeps == [1.0, 2.0]  # exponential backoff


def test_retry_helper_fails_fast_on_non_transient_error():
    calls = {"n": 0}
    sleeps: list[float] = []

    def operation():
        calls["n"] += 1
        raise _TransientError("no Databricks job named 'x'")

    with pytest.raises(_TransientError, match="no Databricks job"):
        _call_with_transient_retry(
            operation, what="test", attempts=5,
            base_delay_seconds=1.0, sleep=sleeps.append)

    assert calls["n"] == 1
    assert sleeps == []


def test_retry_helper_exhausts_budget_and_reraises():
    calls = {"n": 0}

    def operation():
        calls["n"] += 1
        raise _TransientError("HTTP 503 Service Unavailable")

    with pytest.raises(_TransientError):
        _call_with_transient_retry(
            operation, what="test", attempts=3,
            base_delay_seconds=0.0, sleep=lambda _: None)

    assert calls["n"] == 3


def test_upload_and_run_retries_disabled_trigger_until_success():
    jobs = _ScriptedJobs(run_now_effects=[
        _TransientError("Triggering new runs ... temporarily disabled."),
        _TransientError("HTTP 500 Internal Server Error"),
        None,  # third call succeeds
    ])
    workspace = _FakeWorkspace(jobs)

    result = upload_and_run(
        _settings(), {"adverse_events": [{"id": 1}]}, "batch-1",
        date(2026, 12, 28), poll_interval_seconds=0,
        sleep=lambda _: None, workspace=workspace)

    assert result["status"] == "success"
    assert result["run_id"] == 555
    assert jobs.run_now_calls == 3


def test_upload_and_run_does_not_retry_bad_job_config():
    jobs = _ScriptedJobs(run_now_effects=[
        _TransientError("no Databricks job named 'healthcare_daily_job'"),
    ])
    workspace = _FakeWorkspace(jobs)

    with pytest.raises(_TransientError, match="no Databricks job"):
        upload_and_run(
            _settings(), {"adverse_events": [{"id": 1}]}, "batch-2",
            date(2026, 12, 11), poll_interval_seconds=0,
            sleep=lambda _: None, workspace=workspace)

    assert jobs.run_now_calls == 1


def test_poll_get_run_transient_error_is_retried():
    jobs = _ScriptedJobs(get_run_effects=[
        _TransientError("connection reset by peer"),
        None,  # second poll succeeds
    ])
    workspace = _FakeWorkspace(jobs)

    result = upload_and_run(
        _settings(), {"drug_recalls": [{"id": 9}]}, "batch-3",
        date(2026, 12, 28), poll_interval_seconds=0,
        sleep=lambda _: None, workspace=workspace)

    assert result["status"] == "success"
    assert jobs.get_run_calls == 2
