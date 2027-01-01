"""Offline tests for the GitHub auto-healer (decisions + orchestration)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from src.agent_ops import auto_heal as ah

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _run(run_id=1001, *, attempt=1, conclusion="failure", status="completed",
         created=None, event="schedule"):
    return {
        "id": run_id,
        "name": ah.WORKFLOW_NAME,
        "status": status,
        "conclusion": conclusion,
        "run_attempt": attempt,
        "event": event,
        "head_branch": "main",
        "head_sha": "2a5bd47014802e64c3c0fea5f52f388b513887e3",
        "created_at": _iso(created or (NOW - timedelta(hours=2))),
        "html_url": f"https://github.com/o/r/actions/runs/{run_id}",
    }


class FakeApi:
    """In-memory GitHubApi-compatible double."""

    def __init__(self, runs=None, jobs=None, logs=None, issues=None):
        self.runs = runs or []
        self.by_id = {r["id"]: r for r in self.runs}
        self.jobs = jobs or {}
        self.logs = logs or {}
        self.issues = issues or []
        self.reruns: list[int] = []
        self.created: list[dict] = []
        self.comments: list[tuple] = []
        self.closed: list[int] = []
        self.dispatches: list[tuple] = []
        self.labels: list[str] = []

    def list_daily_runs(self):
        return self.runs

    def get_run(self, run_id):
        return self.by_id[run_id]

    def list_jobs(self, run_id):
        return self.jobs.get(run_id, [])

    def job_log_tail(self, job_id, max_chars=12000):
        return self.logs.get(job_id, "")[-max_chars:]

    def rerun_failed_jobs(self, run_id):
        self.reruns.append(run_id)
        return 201

    def list_open_issues(self):
        return self.issues

    def ensure_label(self, name, color="0e8a16"):
        self.labels.append(name)

    def create_issue(self, title, body, labels):
        issue = {"number": 500 + len(self.created) + 1,
                 "title": title, "body": body, "labels": labels}
        self.created.append(issue)
        self.issues.append(issue)
        return issue

    def comment_issue(self, number, body):
        self.comments.append((number, body))

    def close_issue(self, number):
        self.closed.append(number)

    def dispatch_daily(self, ref, inputs):
        self.dispatches.append((ref, inputs))
        return 204


def _failed_job(job_id=9001, name="daily-sync"):
    return {"id": job_id, "name": name, "conclusion": "failure",
            "steps": [{"name": "Daily sync (Databricks)", "conclusion": "failure"}]}


# --------------------------------------------------------------------------- #
# Pure decision logic
# --------------------------------------------------------------------------- #


def test_heal_action_thresholds():
    assert ah.heal_action(_run(attempt=1), max_attempts=3) == "rerun"
    assert ah.heal_action(_run(attempt=2), max_attempts=3) == "rerun"
    assert ah.heal_action(_run(attempt=3), max_attempts=3) == "escalate"
    assert ah.heal_action(_run(status="in_progress", conclusion=None),
                          max_attempts=3) == "wait"
    assert ah.heal_action(_run(conclusion="success"), max_attempts=3) == "none"
    assert ah.heal_action(_run(conclusion="cancelled"), max_attempts=3) == "none"


def test_lookback_filter():
    recent = _run(created=NOW - timedelta(hours=2))
    old = _run(run_id=2, created=NOW - timedelta(hours=48))
    assert ah.within_lookback(recent, NOW, 36) is True
    assert ah.within_lookback(old, NOW, 36) is False
    assert ah.within_lookback({"created_at": None}, NOW, 36) is True


def test_classify_the_real_dec_outage():
    diagnosis = ah.classify_failure(
        "databricks.sdk.errors.platform.NotFound: Triggering new runs for "
        "organization 7474652984568042 is currently disabled temporarily.")
    assert diagnosis["class"] == "transient"
    assert diagnosis["code"] == "databricks_trigger_disabled"


def test_classify_config_and_quality_failures():
    assert ah.classify_failure(
        'error: no Databricks job named \'healthcare_daily_job\'')["code"] == \
        "missing_databricks_job"
    assert ah.classify_failure(
        "requests.exceptions.InvalidSchema: No connection adapters were found"
    )["code"] == "malformed_host"
    assert ah.classify_failure(
        "::error::Daily sync ingested 0 total rows; refusing to report success"
    )["class"] == "data_or_code"
    assert ah.classify_failure("something completely new")["class"] == "unknown"


def test_classify_ignores_timestamp_status_fragments():
    # The millisecond fragment "...6544500Z" contains "500"; it must NOT be
    # read as an HTTP 500. The real error is the missing Databricks job.
    noisy = "\n".join([
        "2027-01-01T07:11:08.6544500Z   Python_ROOT_DIR=/opt/hostedtoolcache",
        "2027-01-01T07:11:08.6546860Z   DATABRICKS_JOB_ID: ",
        "2027-01-01T07:11:09.8389829Z INFO httpx: HTTP Request: GET "
        "https://api.fda.gov/drug/event.json?limit=500&sort=x "
        '"HTTP/1.1 200 OK"',
        "2027-01-01T07:11:09.9000000Z INFO httpx: HTTP Request: GET "
        "https://data.cms.gov/...?limit=500&offset=0 "
        '"HTTP/1.1 404 Not Found"',
        "2027-01-01T07:12:00.0000000Z Traceback (most recent call last):",
        "2027-01-01T07:12:00.1000000Z   File 'src/ingestion/databricks_mode.py'",
        "2027-01-01T07:12:00.2000000Z     raise DatabricksModeError(",
        "2027-01-01T07:12:00.3000000Z "
        "DatabricksModeError: \"error\": \"no Databricks job named "
        "'healthcare_daily_job'; set DATABRICKS_JOB_ID\".",
        "2027-01-01T07:12:01.0000000Z ##[error]Process completed with exit code 2.",
        "2027-01-01T07:12:02.0000000Z Uploading artifact daily-brief-123.zip",
    ])
    diagnosis = ah.classify_failure(noisy)
    assert diagnosis["code"] == "missing_databricks_job"


def test_classify_real_http_status_codes_still_match():
    assert ah.classify_failure(
        "2027-01-01T07:00:00Z requests.exceptions.HTTPError: 503 Server Error"
    )["code"] == "upstream_unavailable"
    assert ah.classify_failure(
        "2027-01-01T07:00:00Z Error: 429 Too Many Requests"
    )["code"] == "rate_limited"


def test_dispatch_gate():
    assert ah.should_dispatch_daily([], NOW.replace(hour=1))[0] is False
    should, reason = ah.should_dispatch_daily([], NOW.replace(hour=12))
    assert should is True and "no run" in reason
    runs = [_run(created=NOW.replace(hour=9))]
    assert ah.should_dispatch_daily(runs, NOW.replace(hour=12))[0] is False


def test_latest_success_age():
    runs = [_run(conclusion="success", created=NOW - timedelta(hours=5)),
            _run(run_id=2, conclusion="failure", created=NOW - timedelta(hours=1))]
    assert ah.latest_success_age_hours(runs, NOW) == pytest.approx(5.0)
    assert ah.latest_success_age_hours(
        [_run(conclusion="failure")], NOW) is None


def test_issue_body_contains_marker_and_diagnosis():
    run = _run()
    body = ah.build_issue_body(
        run, failed_job=_failed_job(), log_tail="boom",
        diagnosis=ah.classify_failure("temporarily disabled"),
        gemini_text="check status", now=NOW)
    assert ah.run_marker(1001) in body
    assert "1001" in body and "daily-sync" in body
    assert "check status" in body and "boom" in body


def test_gemini_diagnose_paths():
    assert ah.gemini_diagnose("log", api_key="", model="m") is None

    class _Resp:
        status_code = 200

        def json(self):
            return {"candidates": [{"content": {"parts": [{"text": "fix it"}]}}]}

    assert ah.gemini_diagnose(
        "log", api_key="k", model="m", post=lambda *a, **k: _Resp()) == "fix it"

    class _RateLimited:
        status_code = 429

        def json(self):
            return {}

    assert ah.gemini_diagnose(
        "log", api_key="k", model="m", post=lambda *a, **k: _RateLimited()) is None

    def _boom(*a, **k):
        raise RuntimeError("network down")

    assert ah.gemini_diagnose(
        "log", api_key="k", model="m", post=_boom) is None


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #


def test_event_failure_attempt_one_reruns_without_issue():
    api = FakeApi(runs=[_run(attempt=1)])
    cfg = ah.HealConfig(target_run_id=1001)
    summary = ah.run_cycle(api, cfg, NOW)
    assert api.reruns == [1001]
    assert api.created == []
    assert summary["rerun"][0]["http"] == 201


def test_event_failure_attempt_three_escalates_to_issue():
    run = _run(attempt=3)
    api = FakeApi(
        runs=[run],
        jobs={1001: [_failed_job()]},
        logs={9001: "Triggering new runs ... disabled temporarily."})
    cfg = ah.HealConfig(target_run_id=1001, max_attempts=3)
    summary = ah.run_cycle(api, cfg, NOW)
    assert api.reruns == []
    assert len(api.created) == 1
    body = api.created[0]["body"]
    assert ah.run_marker(1001) in body
    assert "databricks_trigger_disabled" in body
    assert summary["escalated"][0]["issue"] == api.created[0]["number"]


def test_event_success_closes_matching_issue():
    marker = ah.run_marker(1001)
    issue = {"number": 42, "title": "old", "body": f"{marker}\nold failure"}
    api = FakeApi(runs=[_run(conclusion="success", attempt=2)], issues=[issue])
    cfg = ah.HealConfig(target_run_id=1001)
    ah.run_cycle(api, cfg, NOW)
    assert api.closed == [42]
    assert api.comments and "succeeded" in api.comments[0][1]


def test_event_success_without_issue_does_nothing():
    api = FakeApi(runs=[_run(conclusion="success")])
    ah.run_cycle(api, ah.HealConfig(target_run_id=1001), NOW)
    assert api.closed == [] and api.comments == []


def test_scan_skips_old_failures_but_reruns_recent():
    old = _run(run_id=1, created=NOW - timedelta(hours=48))
    recent = _run(run_id=2, created=NOW - timedelta(hours=3))
    api = FakeApi(runs=[old, recent])
    summary = ah.run_cycle(api, ah.HealConfig(lookback_hours=36), NOW)
    assert api.reruns == [2]
    assert summary["rerun"][0]["run_id"] == 2


def test_escalation_deduplicates_existing_issue():
    run = _run(attempt=3)
    existing = {"number": 7, "body": ah.run_marker(1001)}
    api = FakeApi(runs=[run], issues=[existing])
    ah.run_cycle(api, ah.HealConfig(target_run_id=1001), NOW)
    assert api.created == []
    assert api.reruns == []


def test_dry_run_performs_no_mutations():
    run = _run(attempt=3)
    api = FakeApi(runs=[run], jobs={1001: [_failed_job()]}, logs={9001: "boom"})
    cfg = ah.HealConfig(target_run_id=1001, dry_run=True)
    summary = ah.run_cycle(api, cfg, NOW)
    assert api.reruns == [] and api.created == []
    assert summary["escalated"][0]["dry_run"] is True


def test_stale_dead_man_opens_once():
    old_success = _run(conclusion="success", created=NOW - timedelta(hours=30))
    api = FakeApi(runs=[old_success])
    cfg = ah.HealConfig()
    summary = ah.run_cycle(api, cfg, NOW)
    assert summary["stale_issue"] is not None
    assert len(api.created) == 1
    # Second cycle sees the marker and does not duplicate.
    api.issues.extend(api.created)
    summary2 = ah.run_cycle(api, cfg, NOW)
    assert summary2["stale_issue"] is None
    assert len(api.created) == 1


def test_recent_success_no_stale_issue():
    fresh = _run(conclusion="success", created=NOW - timedelta(hours=4))
    api = FakeApi(runs=[fresh])
    summary = ah.run_cycle(api, ah.HealConfig(), NOW)
    assert summary["stale_issue"] is None and api.created == []


def test_dispatch_is_opt_in():
    runs = [_run(conclusion="success", created=NOW - timedelta(hours=30))]
    api = FakeApi(runs=runs)
    # Default: no dispatch even though no run exists "today".
    ah.run_cycle(api, ah.HealConfig(), NOW)
    assert api.dispatches == []
    # Explicit opt-in dispatches databricks mode.
    api2 = FakeApi(runs=[])
    ah.run_cycle(api2, ah.HealConfig(auto_dispatch_missing=True), NOW)
    assert len(api2.dispatches) == 1
    ref, inputs = api2.dispatches[0]
    assert ref == "main" and inputs["mode"] == "databricks"


def test_list_runs_failure_is_captured_not_raised():
    class Broken(FakeApi):
        def list_daily_runs(self):
            raise RuntimeError("network")

    summary = ah.run_cycle(Broken(), ah.HealConfig(), NOW)
    assert summary["errors"] and "list_runs" in summary["errors"][0]


# --------------------------------------------------------------------------- #
# CLI wiring
# --------------------------------------------------------------------------- #


def test_main_without_token_returns_2(monkeypatch):
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GH_TOKEN", raising=False)
    assert ah.main([]) == 2


def test_auto_heal_workflow_is_wired_with_least_privilege():
    wf = (ROOT / ".github" / "workflows" / "auto_heal.yml").read_text(
        encoding="utf-8")
    assert "name: Auto Heal Daily Sync" in wf
    assert "workflow_run:" in wf
    assert "Daily Healthcare Sync" in wf
    assert "schedule:" in wf and "17 */2 * * *" in wf
    assert "actions: write" in wf and "issues: write" in wf
    assert "contents: read" in wf
    assert "contents: write" not in wf
    assert "pull-requests: write" not in wf
    assert "python -m src.agent_ops.auto_heal" in wf
    # The daily workflow keeps the off-peak cron and hard timeout.
    daily = (ROOT / ".github" / "workflows" / "daily_sync.yml").read_text(
        encoding="utf-8")
    assert 'cron: "17 2 * * *"' in daily
    assert "timeout-minutes: 60" in daily


def test_main_event_mode_reruns(monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_TOKEN", "token")
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("TARGET_RUN_ID", "1001")
    fake = FakeApi(runs=[_run(attempt=1)])

    class _Ctx:
        def __init__(self, *a, **k):
            pass

        def __enter__(self):
            return fake

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(ah, "GitHubApi", _Ctx)
    assert ah.main([]) == 0
    assert fake.reruns == [1001]
    assert '"rerun"' in capsys.readouterr().out
