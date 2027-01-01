"""GitHub Actions auto-healer for the Daily Healthcare Sync workflow.

Runs in CI (see ``.github/workflows/auto_heal.yml``) and locally::

    $env:GITHUB_TOKEN = "<token>"
    python -m src.agent_ops.auto_heal            # scan + heal
    python -m src.agent_ops.auto_heal --dry-run  # decisions only

Responsibilities (all decisions are pure functions so they are unit tested):

* Re-run failed jobs of failed Daily Healthcare Sync runs up to a attempt cap.
* After the cap is exhausted, open a deduplicated GitHub Issue containing the
  failed-step log tail, a deterministic failure classification and optional
  Gemini remediation advice.
* Close the matching Issue once a re-run succeeds.
* Dead-man switch: open one Issue if no successful daily run exists within
  ``stale_success_hours`` (covers a schedule that never fired).
* Optional, off-by-default dispatch of a missed daily run.

Only the standard library plus ``httpx`` (already a core dependency) are used.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

WORKFLOW_NAME = "Daily Healthcare Sync"
WORKFLOW_FILE = "daily_sync.yml"
ISSUE_LABEL = "auto-heal"
DEFAULT_GEMINI_MODEL = "gemini-2.5-flash"
GEMINI_API_URL = (
    "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
)

#: Conclusions we are willing to heal. A user-cancelled run is intentional.
FAILURE_CONCLUSIONS = {"failure", "timed_out"}

#: One open issue per stale condition; the marker makes re-runs idempotent.
STALE_MARKER = "<!-- auto-heal:stale-daily -->"
RUN_MARKER_TEMPLATE = "<!-- auto-heal:run={run_id} -->"

_LOG_TAIL_CHARS = 12_000


# --------------------------------------------------------------------------- #
# Pure helpers: time, classification, decisions, rendering
# --------------------------------------------------------------------------- #


def parse_timestamp(value: str | None) -> datetime | None:
    """Parse an ISO-8601 GitHub timestamp (``...Z``) into an aware datetime."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def within_lookback(run: dict[str, Any], now: datetime, hours: int) -> bool:
    created = parse_timestamp(run.get("created_at"))
    if created is None:
        return True  # unknown age -> do not silently ignore
    return created >= now - timedelta(hours=hours)


def heal_action(run: dict[str, Any], *, max_attempts: int) -> str:
    """Return ``rerun`` | ``escalate`` | ``wait`` | ``none`` for one run."""
    if run.get("status") != "completed":
        return "wait"
    if run.get("conclusion") not in FAILURE_CONCLUSIONS:
        return "none"
    attempt = int(run.get("run_attempt") or 1)
    return "rerun" if attempt < max_attempts else "escalate"


def run_marker(run_id: int | str) -> str:
    return RUN_MARKER_TEMPLATE.format(run_id=run_id)


def find_issue_by_marker(issues: list[dict[str, Any]], marker: str) -> dict[str, Any] | None:
    for issue in issues:
        if "pull_request" in issue:
            continue
        if marker in (issue.get("body") or ""):
            return issue
    return None


def pick_failed_job(jobs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Pick the failed job from the latest attempt's job list."""
    for job in jobs:
        if job.get("conclusion") == "failure":
            return job
    return jobs[0] if jobs else None


# Bare 3-digit numbers are too noisy (timestamps like "...6544500Z" contain
# "500" and query strings contain "limit=500"). Only treat a code as an HTTP
# status when it follows an HTTP/status/code marker.
_HTTP_CODE_CTX = r"(?:HTTP(?:/[\d.]+)?[\s\"']+|status(?:_code)?[=:\s]+|code[=:\s]+)"
_HTTP_429 = rf"{_HTTP_CODE_CTX}(?<!\d)429(?!\d)"
_HTTP_5XX = rf"{_HTTP_CODE_CTX}(?<!\d)50[0234](?!\d)"
_HTTP_AUTH = rf"{_HTTP_CODE_CTX}(?<!\d)(?:401|403)(?!\d)"

_TRANSIENT_RULES: list[tuple[str, re.Pattern[str], str]] = [
    ("databricks_trigger_disabled",
     re.compile(r"triggering new runs .* disabled temporarily|currently disabled", re.I),
     "Databricks temporarily blocked new job runs for the workspace/org. This is "
     "platform-side and usually clears within hours; re-running failed jobs is the "
     "correct response."),
    ("rate_limited",
     re.compile(rf"{_HTTP_429}|too many requests|rate limit", re.I),
     "An API rate limit was hit. Wait a few minutes and re-run; the built-in "
     "exponential backoff already absorbs short bursts."),
    ("upstream_unavailable",
     re.compile(rf"{_HTTP_5XX}|service ?unavailable|bad gateway|gateway timeout|"
                r"server error|connection (?:reset|aborted)|remote end closed|"
                r"timed out|timeout", re.I),
     "A transient network/server error occurred. Re-running the failed jobs should "
     "succeed; the ingestion writes are idempotent."),
]

_CONFIG_RULES: list[tuple[str, re.Pattern[str], str]] = [
    ("missing_databricks_job",
     # Require the actual error wording; the env dump always lists the
     # DATABRICKS_JOB_ID variable name even on unrelated failures.
     re.compile(r"no databricks job named|set DATABRICKS_JOB_ID", re.I),
     "The Databricks job id/name could not be resolved. Check the "
     "DATABRICKS_JOB_ID secret and that the Asset Bundle job is deployed "
     "(databricks bundle deploy -t dev)."),
    ("databricks_auth",
     re.compile(rf"{_HTTP_AUTH}|unauthorized|forbidden|invalid token|unauthenticated", re.I),
     "Databricks/GitHub authentication failed. Rotate the DATABRICKS_TOKEN "
     "secret and confirm the service principal can run the job."),
    ("malformed_host",
     re.compile(r"InvalidSchema|No connection adapters|No scheme supplied", re.I),
     "DATABRICKS_HOST is malformed (missing https:// scheme). Fix the repo "
     "secret/variable and re-run."),
]

_QUALITY_RULES: list[tuple[str, re.Pattern[str], str]] = [
    ("data_quality_gate",
     re.compile(r"refusing to report success|failed sources|status=failed|"
                r"AssertionError|assert ", re.I),
     "The pipeline's own validation/DQ gate failed. Inspect the source that "
     "failed and the DQ report before re-running; a blind retry may reproduce it."),
    ("lint_or_tests",
     re.compile(r"ruff check|pytest|FAILED |E  [A-Z]\d+", re.I),
     "CI quality checks (ruff/pytest) failed. Fix the code on a branch; "
     "re-running will not change the result."),
]


def failure_excerpt(log_tail: str, *, before: int = 60, after: int = 4) -> str:
    """Isolate the traceback/error around the last failure marker.

    Job logs include the runner environment dump (full of timestamps and
    version numbers) and post-step artifact upload output; scanning the whole
    tail lets those produce false signature matches. The real exception sits
    immediately before the final ``##[error]Process completed`` marker.
    """
    lines = (log_tail or "").splitlines()
    if not lines:
        return ""
    markers = [
        i for i, line in enumerate(lines)
        if "##[error]" in line or "Traceback (most recent call last)" in line
    ]
    if markers:
        idx = markers[-1]
        return "\n".join(lines[max(0, idx - before): min(len(lines), idx + after)])
    return "\n".join(lines[-before:])


def _match_rules(text: str) -> dict[str, str] | None:
    for code, pattern, advice in _TRANSIENT_RULES:
        if pattern.search(text):
            return {"class": "transient", "code": code, "advice": advice}
    for code, pattern, advice in _CONFIG_RULES:
        if pattern.search(text):
            return {"class": "configuration", "code": code, "advice": advice}
    for code, pattern, advice in _QUALITY_RULES:
        if pattern.search(text):
            return {"class": "data_or_code", "code": code, "advice": advice}
    return None


def classify_failure(log_tail: str) -> dict[str, str]:
    """Classify a failed-job log tail into transient/config/quality/unknown.

    The focused failure excerpt is classified first so surrounding log noise
    cannot override the real exception; the full tail is only scanned as a
    fallback when the excerpt has no signature.
    """
    text = log_tail or ""
    excerpt = failure_excerpt(text)
    result = _match_rules(excerpt) if excerpt.strip() else None
    if result is None:
        result = _match_rules(text)
    if result is not None:
        return result
    return {
        "class": "unknown",
        "code": "unclassified",
        "advice": "No known failure signature matched. Open the failed step log "
                  "and the Databricks job run; re-run once, then escalate to a "
                  "code/data fix if it reproduces.",
    }


def issue_title(run: dict[str, Any]) -> str:
    return f"[Auto-heal] Daily Healthcare Sync failed (run {run.get('id')})"


def _safe_fence(log_tail: str) -> str:
    return (log_tail or "").replace("````", "```")


def build_issue_body(
    run: dict[str, Any],
    *,
    failed_job: dict[str, Any] | None,
    log_tail: str,
    diagnosis: dict[str, str],
    gemini_text: str | None,
    now: datetime,
) -> str:
    rid = run.get("id")
    lines = [
        run_marker(rid),
        "",
        "## Daily Healthcare Sync failed after automatic retries",
        "",
        "| Field | Value |",
        "|---|---|",
        f"| Run | [{rid}]({run.get('html_url')}) |",
        f"| Attempt | {run.get('run_attempt')} |",
        f"| Event | {run.get('event')} |",
        f"| Branch | `{run.get('head_branch')}` |",
        f"| Commit | `{str(run.get('head_sha'))[:7]}` |",
        f"| Failed job | {failed_job.get('name') if failed_job else 'daily-sync'} |",
        f"| Detected at | {now.isoformat()} |",
        "",
        f"**Classification:** `{diagnosis['class']}` / `{diagnosis['code']}`",
        "",
        f"**Recommended action:** {diagnosis['advice']}",
        "",
    ]
    if gemini_text:
        lines += ["### Gemini diagnosis", "", gemini_text.strip(), ""]
    if log_tail:
        lines += [
            "<details><summary>Failed step log tail (secrets are masked by GitHub)</summary>",
            "",
            "````text",
            _safe_fence(log_tail),
            "````",
            "",
            "</details>",
            "",
        ]
    lines += [
        "---",
        "*Opened automatically by `.github/workflows/auto_heal.yml`. "
        "Close this issue once the next run is green; the healer also closes it "
        "automatically on a successful re-run.*",
    ]
    return "\n".join(lines)


def stale_issue_body(age_hours: float, now: datetime) -> str:
    return "\n".join([
        STALE_MARKER,
        "",
        "## Daily Healthcare Sync has not succeeded recently",
        "",
        f"The latest successful run is **{age_hours:.1f} hours old** "
        f"(threshold 26h) as of {now.isoformat()}.",
        "",
        "This usually means GitHub's scheduled workflow was delayed/dropped, or "
        "every retry is failing. Check the "
        "[Actions history]"
        "(https://github.com/sathashivam5196/healthcare-lakehouse-databricks/actions) "
        "and the Databricks workspace. The auto-healer will keep retrying failed "
        "runs; use **Run workflow** (`mode=databricks`) to kick a fresh run.",
        "",
        "---",
        "*Opened automatically by the auto-heal dead-man switch.*",
    ])


def latest_success_age_hours(runs: list[dict[str, Any]], now: datetime) -> float | None:
    successes = [
        parse_timestamp(r.get("created_at"))
        for r in runs
        if r.get("conclusion") == "success"
    ]
    valid = [ts for ts in successes if ts is not None]
    if not valid:
        return None
    return (now - max(valid)).total_seconds() / 3600.0


def should_dispatch_daily(
    runs: list[dict[str, Any]], now: datetime, *, earliest_hour_utc: int = 3
) -> tuple[bool, str]:
    """Whether a fresh ``workflow_dispatch`` is needed (opt-in safety net)."""
    if now.hour < earliest_hour_utc:
        return False, f"before {earliest_hour_utc:02d}:00 UTC grace hour"
    today = now.date().isoformat()
    if any((r.get("created_at") or "").startswith(today) for r in runs):
        return False, "a run already exists for the current UTC date"
    return True, "no run created today after the grace hour"


# --------------------------------------------------------------------------- #
# Optional Gemini diagnosis (best-effort, never fatal)
# --------------------------------------------------------------------------- #


def gemini_diagnose(
    log_tail: str,
    *,
    api_key: str,
    model: str,
    post: Callable[..., Any] | None = None,
    timeout: float = 30.0,
) -> str | None:
    """Return a short Gemini remediation note, or ``None`` on any failure."""
    if not api_key or not (log_tail or "").strip():
        return None
    post = post or httpx.post
    prompt = (
        "You are an SRE diagnosing a GitHub Actions failure for a zero-PHI "
        "healthcare data pipeline (openFDA/CMS -> Databricks Unity Catalog). "
        "The log tail below has secrets masked. Reply with at most 5 short "
        "lines: 1) most likely root cause, 2) whether re-running is safe, "
        "3) exact remediation. Do not request or repeat secrets.\n\n"
        f"LOG TAIL:\n{log_tail[-8000:]}"
    )
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2, "maxOutputTokens": 400},
    }
    headers = {"x-goog-api-key": api_key, "Content-Type": "application/json"}
    try:
        response = post(
            GEMINI_API_URL.format(model=(model or DEFAULT_GEMINI_MODEL).strip()),
            headers=headers, json=payload, timeout=timeout)
        if int(getattr(response, "status_code", 200) or 200) >= 400:
            logger.warning("Gemini diagnosis returned HTTP %s", response.status_code)
            return None
        data = response.json()
        parts = data["candidates"][0]["content"]["parts"]
        text = "\n".join(
            str(part.get("text", "")) for part in parts if isinstance(part, dict))
        return text.strip() or None
    except Exception as exc:  # noqa: BLE001 - AI is advisory only
        logger.warning("Gemini diagnosis unavailable: %s", exc)
        return None


# --------------------------------------------------------------------------- #
# GitHub API client (production; tests inject a fake with the same methods)
# --------------------------------------------------------------------------- #


class GitHubApi:
    def __init__(self, token: str, repo: str, *, timeout: float = 30.0) -> None:
        self.repo = repo
        self._client = httpx.Client(
            base_url="https://api.github.com",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            },
            timeout=timeout,
            follow_redirects=True,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> GitHubApi:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _path(self, suffix: str) -> str:
        return f"/repos/{self.repo}{suffix}"

    def get_json(self, path: str) -> Any:
        response = self._client.get(path)
        response.raise_for_status()
        return response.json()

    def list_daily_runs(self) -> list[dict[str, Any]]:
        data = self.get_json(
            self._path(f"/actions/workflows/{WORKFLOW_FILE}/runs?per_page=50"))
        return list(data.get("workflow_runs", []))

    def get_run(self, run_id: int) -> dict[str, Any]:
        return self.get_json(self._path(f"/actions/runs/{run_id}"))

    def list_jobs(self, run_id: int) -> list[dict[str, Any]]:
        data = self.get_json(
            self._path(f"/actions/runs/{run_id}/jobs?filter=latest&per_page=100"))
        return list(data.get("jobs", []))

    def job_log_tail(self, job_id: int, max_chars: int = _LOG_TAIL_CHARS) -> str:
        response = self._client.get(self._path(f"/actions/jobs/{job_id}/logs"))
        if response.status_code >= 400:
            return ""
        return (response.text or "")[-max_chars:]

    def rerun_failed_jobs(self, run_id: int) -> int:
        response = self._client.post(
            self._path(f"/actions/runs/{run_id}/rerun-failed-jobs"))
        return response.status_code

    def list_open_issues(self) -> list[dict[str, Any]]:
        data = self.get_json(self._path("/issues?state=open&per_page=100"))
        return list(data)

    def ensure_label(self, name: str, color: str = "0e8a16") -> None:
        try:
            response = self._client.post(
                self._path("/labels"),
                json={"name": name, "color": color,
                      "description": "Opened by the healthcare auto-healer"})
            if response.status_code not in (200, 201, 409, 422):
                logger.info("label ensure returned %s", response.status_code)
        except Exception as exc:  # noqa: BLE001 - labels are cosmetic
            logger.info("label ensure skipped: %s", exc)

    def create_issue(self, title: str, body: str, labels: list[str]) -> dict[str, Any]:
        response = self._client.post(
            self._path("/issues"), json={"title": title, "body": body, "labels": labels})
        if response.status_code == 422 and labels:
            # A missing label must not block escalation; retry without labels.
            response = self._client.post(
                self._path("/issues"), json={"title": title, "body": body})
        response.raise_for_status()
        return response.json()

    def comment_issue(self, number: int, body: str) -> None:
        response = self._client.post(
            self._path(f"/issues/{number}/comments"), json={"body": body})
        response.raise_for_status()

    def close_issue(self, number: int) -> None:
        response = self._client.patch(
            self._path(f"/issues/{number}"), json={"state": "closed"})
        response.raise_for_status()

    def dispatch_daily(self, ref: str, inputs: dict[str, str]) -> int:
        response = self._client.post(
            self._path(f"/actions/workflows/{WORKFLOW_FILE}/dispatches"),
            json={"ref": ref, "inputs": inputs})
        return response.status_code


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class HealConfig:
    max_attempts: int = 3
    lookback_hours: int = 36
    stale_success_hours: int = 26
    dry_run: bool = False
    target_run_id: int | None = None
    auto_dispatch_missing: bool = False
    gemini_api_key: str = ""
    gemini_model: str = ""


def run_cycle(
    api: Any, cfg: HealConfig, now: datetime
) -> dict[str, Any]:
    """Execute one heal cycle. ``api`` is a GitHubApi-compatible object."""
    summary: dict[str, Any] = {
        "mode": "event" if cfg.target_run_id else "scan",
        "rerun": [],
        "escalated": [],
        "closed_issues": [],
        "created_issues": [],
        "stale_issue": None,
        "dispatch": None,
        "errors": [],
    }

    try:
        open_issues = [i for i in api.list_open_issues() if "pull_request" not in i]
    except Exception as exc:  # noqa: BLE001
        summary["errors"].append(f"list_issues: {type(exc).__name__}: {exc}")
        open_issues = []

    if cfg.target_run_id is not None:
        try:
            runs = [api.get_run(cfg.target_run_id)]
        except Exception as exc:  # noqa: BLE001
            summary["errors"].append(f"get_run {cfg.target_run_id}: {exc}")
            return summary
    else:
        try:
            runs = api.list_daily_runs()
        except Exception as exc:  # noqa: BLE001
            summary["errors"].append(f"list_runs: {type(exc).__name__}: {exc}")
            return summary

    for run in runs:
        rid = int(run["id"])
        try:
            if cfg.target_run_id is None and not within_lookback(
                    run, now, cfg.lookback_hours):
                continue

            action = heal_action(run, max_attempts=cfg.max_attempts)

            if action == "rerun":
                if cfg.dry_run:
                    summary["rerun"].append({"run_id": rid, "dry_run": True})
                else:
                    status = api.rerun_failed_jobs(rid)
                    summary["rerun"].append({"run_id": rid, "http": status})

            elif action == "escalate":
                marker = run_marker(rid)
                if find_issue_by_marker(open_issues, marker):
                    summary["escalated"].append(
                        {"run_id": rid, "dedup": "existing_issue"})
                    continue

                jobs = api.list_jobs(rid)
                failed_job = pick_failed_job(jobs)
                tail = api.job_log_tail(int(failed_job["id"])) if failed_job else ""
                diagnosis = classify_failure(tail)
                gemini_text = gemini_diagnose(
                    tail, api_key=cfg.gemini_api_key, model=cfg.gemini_model)
                title = issue_title(run)
                body = build_issue_body(
                    run, failed_job=failed_job, log_tail=tail,
                    diagnosis=diagnosis, gemini_text=gemini_text, now=now)

                if cfg.dry_run:
                    summary["escalated"].append(
                        {"run_id": rid, "dry_run": True, "title": title,
                         "classification": diagnosis["code"]})
                    continue

                api.ensure_label(ISSUE_LABEL)
                issue = api.create_issue(title, body, [ISSUE_LABEL])
                open_issues.append(issue)
                number = issue.get("number")
                summary["created_issues"].append(number)
                summary["escalated"].append({"run_id": rid, "issue": number})

            elif run.get("conclusion") == "success" and cfg.target_run_id is not None:
                marker = run_marker(rid)
                issue = find_issue_by_marker(open_issues, marker)
                if issue is None:
                    continue
                number = issue["number"]
                if cfg.dry_run:
                    summary["closed_issues"].append({"issue": number, "dry_run": True})
                    continue
                api.comment_issue(
                    number,
                    f"The re-run succeeded (attempt {run.get('run_attempt')}); "
                    "auto-closing this issue.")
                api.close_issue(number)
                summary["closed_issues"].append(number)

        except Exception as exc:  # noqa: BLE001 - one bad run must not stop the cycle
            summary["errors"].append(f"run {rid}: {type(exc).__name__}: {exc}")

    if cfg.target_run_id is None:
        _dead_man_switch(api, runs, open_issues, cfg, now, summary)
        _maybe_dispatch(api, runs, cfg, now, summary)

    return summary


def _dead_man_switch(
    api: Any,
    runs: list[dict[str, Any]],
    open_issues: list[dict[str, Any]],
    cfg: HealConfig,
    now: datetime,
    summary: dict[str, Any],
) -> None:
    age = latest_success_age_hours(runs, now)
    if age is None or age <= cfg.stale_success_hours:
        return
    if find_issue_by_marker(open_issues, STALE_MARKER):
        return
    title = "[Auto-heal] Daily Healthcare Sync has not succeeded recently"
    body = stale_issue_body(age, now)
    if cfg.dry_run:
        summary["stale_issue"] = {"dry_run": True, "age_hours": round(age, 1)}
        return
    api.ensure_label(ISSUE_LABEL)
    issue = api.create_issue(title, body, [ISSUE_LABEL, "stale"])
    open_issues.append(issue)
    summary["stale_issue"] = issue.get("number")
    summary["created_issues"].append(issue.get("number"))


def _maybe_dispatch(
    api: Any,
    runs: list[dict[str, Any]],
    cfg: HealConfig,
    now: datetime,
    summary: dict[str, Any],
) -> None:
    if not cfg.auto_dispatch_missing:
        return
    should, reason = should_dispatch_daily(runs, now)
    if not should:
        summary["dispatch"] = {"skipped": reason}
        return
    if cfg.dry_run:
        summary["dispatch"] = {"dry_run": True, "reason": reason}
        return
    status = api.dispatch_daily(
        "main", {"mode": "databricks", "limit": "500"})
    summary["dispatch"] = {"http": status, "reason": reason}


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _env_bool(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Auto-heal failed Daily Healthcare Sync runs.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Analyze only; never rerun or create issues.")
    parser.add_argument("--target-run-id", type=int, default=None,
                        help="A specific run id (event mode). Defaults to scan.")
    parser.add_argument("--max-attempts", type=int, default=None)
    parser.add_argument("--lookback-hours", type=int, default=None)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    token = (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or "").strip()
    if not token:
        logger.error("GITHUB_TOKEN (or GH_TOKEN) is required.")
        return 2
    repo = os.environ.get(
        "GITHUB_REPOSITORY",
        "sathashivam5196/healthcare-lakehouse-databricks").strip()

    cfg = HealConfig(
        max_attempts=args.max_attempts or _env_int("MAX_ATTEMPTS") or 3,
        lookback_hours=args.lookback_hours or _env_int("LOOKBACK_HOURS") or 36,
        stale_success_hours=_env_int("STALE_SUCCESS_HOURS") or 26,
        dry_run=args.dry_run or _env_bool("DRY_RUN"),
        target_run_id=args.target_run_id or _env_int("TARGET_RUN_ID"),
        auto_dispatch_missing=_env_bool("AUTO_DISPATCH_MISSING"),
        gemini_api_key=os.environ.get("GEMINI_API_KEY", "").strip(),
        gemini_model=os.environ.get("GEMINI_MODEL", "").strip(),
    )

    now = datetime.now(UTC)
    with GitHubApi(token, repo) as api:
        summary = run_cycle(api, cfg, now)
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
