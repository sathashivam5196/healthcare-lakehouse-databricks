"""JARVIS plugin: operate the healthcare-lakehouse-databricks GitHub pipeline.

Voice / panel control for the Daily Healthcare Sync workflow:

* status  - latest runs, last success age, open auto-heal issues
* failed  - list currently failed runs
* rerun   - re-run failed jobs of every failed run (capped)
* issues  - list auto-heal escalation issues
* brief   - fetch the latest daily-brief artifact Markdown
* watch_start / watch_stop - local 30-minute polling + auto-rerun loop

The cloud-side ``.github/workflows/auto_heal.yml`` is the always-on healer
(works with the PC off). This plugin is the voice/panel/notification layer and
a local mirror watcher while JARVIS is running.

Auth: reuses the GitHub credential in Windows Credential Manager via
``git credential fill`` (same login as GitHub Desktop), or GITHUB_TOKEN/GH_TOKEN.
No token is stored by this plugin.

Plugin contract (see Jarvis-Mark-LVIII/AGENTS.md): PLUGIN dict + run(); never
raise; return a short spoken string; do network work on a daemon thread and
render detail through the thread-safe player methods.
"""

from __future__ import annotations

import io
import os
import re
import subprocess
import threading
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path

try:
    import requests
except Exception:  # pragma: no cover - requests ships with Jarvis
    requests = None  # type: ignore[assignment]

PLUGIN = {
    "name": "healthcare_ops",
    "description": (
        "Monitor and operate the healthcare-lakehouse-databricks GitHub Actions "
        "pipeline (openFDA/CMS -> Databricks). Use when the user asks about "
        "healthcare or databricks daily sync status, failed healthcare/databricks "
        "jobs, rerunning or retrying healthcare pipeline jobs, the daily "
        "healthcare brief, auto-heal issues, or starting/stopping the healthcare "
        "watch. Trigger phrases: 'healthcare pipeline status', 'databricks jobs "
        "failed', 'rerun healthcare jobs', 'healthcare brief', 'healthcare watch'. "
        "Do NOT use for unrelated GitHub repositories or generic CI questions."
    ),
    "parameters": {
        "type": "OBJECT",
        "properties": {
            "action": {
                "type": "STRING",
                "enum": ["status", "failed", "rerun", "issues", "brief",
                         "watch_start", "watch_stop"],
                "description": "Operation to perform. Defaults to status.",
            },
            "repo": {
                "type": "STRING",
                "description": "Optional owner/repo override. Defaults to "
                               "sathashivam5196/healthcare-lakehouse-databricks.",
            },
        },
        "required": [],
    },
}

DEFAULT_REPO = "sathashivam5196/healthcare-lakehouse-databricks"
WORKFLOW_FILE = "daily_sync.yml"
API_BASE = "https://api.github.com"
MAX_RERUN_CAP = 15
WATCH_ATTEMPT_CAP = 3
WATCH_INTERVAL_SECONDS = 1800  # 30 minutes

_token_cache: dict[str, str | None] = {"token": None}
_watch: dict[str, object] = {
    "thread": None, "stop": None, "player": None, "repo": DEFAULT_REPO}


# --------------------------------------------------------------------------- #
# Auth + HTTP
# --------------------------------------------------------------------------- #


_REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def _repo(parameters: dict) -> str:
    candidate = (parameters.get("repo") or os.environ.get("HEALTHCARE_REPO") or "").strip()
    # Ignore hallucinated/malformed overrides (the smoke harness fills every
    # string property); only accept a well-formed owner/repo slug.
    return candidate if _REPO_RE.fullmatch(candidate) else DEFAULT_REPO


def _token() -> str | None:
    if _token_cache["token"]:
        return _token_cache["token"]
    token = (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or "").strip()
    if not token:
        try:
            proc = subprocess.run(
                ["git", "credential", "fill"],
                input="protocol=https\nhost=github.com\n\n",
                capture_output=True, text=True, timeout=15)
            for line in proc.stdout.splitlines():
                if line.startswith("password="):
                    token = line.split("=", 1)[1].strip()
                    break
        except Exception:
            token = ""
    if token:
        _token_cache["token"] = token
    return token or None


def _headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def _get(path: str, token: str, params: dict | None = None):
    response = requests.get(
        API_BASE + path, headers=_headers(token), params=params, timeout=30)
    response.raise_for_status()
    return response.json()


def _post(path: str, token: str) -> int:
    response = requests.post(API_BASE + path, headers=_headers(token), timeout=30)
    return response.status_code


def _audit(line: str) -> None:
    try:
        report_dir = Path(__file__).resolve().parent.parent / "reports"
        report_dir.mkdir(exist_ok=True)
        with (report_dir / "healthcare_ops_audit.log").open("a", encoding="utf-8") as fh:
            fh.write(f"{datetime.now().isoformat(timespec='seconds')} {line}\n")
    except Exception:
        pass


# --------------------------------------------------------------------------- #
# Data gathering
# --------------------------------------------------------------------------- #


def _recent_runs(token: str, repo: str, per_page: int = 15) -> list[dict]:
    data = _get(
        f"/repos/{repo}/actions/workflows/{WORKFLOW_FILE}/runs",
        token, params={"per_page": per_page})
    return list(data.get("workflow_runs", []))


def _failed_runs(token: str, repo: str) -> list[dict]:
    data = _get(
        f"/repos/{repo}/actions/workflows/{WORKFLOW_FILE}/runs",
        token, params={"status": "failure", "per_page": 20})
    return list(data.get("workflow_runs", []))


def _auto_heal_issues(token: str, repo: str) -> list[dict]:
    issues = _get(f"/repos/{repo}/issues", token,
                  params={"state": "open", "per_page": 50})
    return [
        i for i in issues
        if "pull_request" not in i
        and ("Auto-heal" in (i.get("title") or "")
             or "auto-heal" in (i.get("body") or ""))
    ]


def _age_hours(iso_ts: str | None) -> float | None:
    if not iso_ts:
        return None
    try:
        ts = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
        return (datetime.now(UTC) - ts).total_seconds() / 3600.0
    except ValueError:
        return None


def _status_report(token: str, repo: str) -> tuple[str, str, str]:
    runs = _recent_runs(token, repo)
    if not runs:
        return ("Healthcare Pipeline Status", "No workflow runs found.",
                "Healthcare pipeline ki koi run nahi mili.")
    latest = runs[0]
    success = next((r for r in runs if r.get("conclusion") == "success"), None)
    failed = [r for r in runs if r.get("conclusion") == "failure"]
    issues = _auto_heal_issues(token, repo)
    age = _age_hours(success.get("created_at")) if success else None

    lines = [
        "# Healthcare Lakehouse — Pipeline Status",
        "",
        f"**Latest:** {latest['name']} → {latest.get('status')}/"
        f"{latest.get('conclusion') or 'running'} (attempt {latest.get('run_attempt')})",
        f"**Started:** {latest.get('created_at')}  ",
        f"[Open run]({latest.get('html_url')})",
        "",
    ]
    if success:
        lines.append(f"**Last success:** {success.get('created_at')} "
                     f"({age:.1f} h ago)")
    else:
        lines.append("**Last success:** none in recent runs")
    lines += [
        f"**Failed runs (recent page):** {len(failed)}",
        f"**Open auto-heal issues:** {len(issues)}",
        "",
    ]
    if failed:
        lines.append("### Failed runs")
        for run in failed[:8]:
            lines.append(
                f"- [{run['id']}]({run['html_url']}) · {run['created_at'][:16]} "
                f"· attempt {run.get('run_attempt')}")
        lines.append("")
    if issues:
        lines.append("### Auto-heal issues")
        for issue in issues[:8]:
            lines.append(f"- [#{issue['number']} {issue['title']}]({issue['html_url']})")
        lines.append("")
    lines.append("_Cloud auto-healer is active after merge of "
                 "`.github/workflows/auto_heal.yml`._")

    spoken = (f"Latest healthcare sync {latest.get('conclusion') or latest.get('status')} hai. "
              f"{len(failed)} failed runs aur {len(issues)} auto-heal issues hain.")
    return "Healthcare Pipeline Status", "\n".join(lines), spoken


def _failed_report(token: str, repo: str) -> tuple[str, str, str]:
    runs = _failed_runs(token, repo)
    if not runs:
        return ("Failed Healthcare Runs", "✅ No failed runs right now.",
                "Koi failed healthcare job nahi hai, Sab green hai.")
    lines = [f"# Failed Healthcare Runs ({len(runs)})", ""]
    for run in runs:
        lines.append(
            f"- **{run['id']}** · {run['created_at'][:16]} UTC · "
            f"attempt {run.get('run_attempt')} · [open]({run['html_url']})")
    lines += ["", "Say **rerun healthcare jobs** to re-run failed jobs in all of these."]
    spoken = f"{len(runs)} failed healthcare runs mili. Rerun command de doon?"
    return "Failed Healthcare Runs", "\n".join(lines), spoken


def _rerun_report(token: str, repo: str) -> tuple[str, str, str]:
    runs = _failed_runs(token, repo)
    if not runs:
        return ("Rerun Healthcare Jobs", "No failed runs to rerun — everything is green. ✅",
                "Rerun karne ko koi failed job nahi mili.")
    targets = runs[:MAX_RERUN_CAP]
    done: list[int] = []
    problems: list[str] = []
    for run in targets:
        rid = int(run["id"])
        try:
            code = _post(
                f"/repos/{repo}/actions/runs/{rid}/rerun-failed-jobs", token)
            if code in (200, 201):
                done.append(rid)
            else:
                problems.append(f"{rid}:HTTP{code}")
        except Exception as exc:  # noqa: BLE001
            problems.append(f"{rid}:{type(exc).__name__}")
        time.sleep(1)
    _audit(f"manual rerun repo={repo} rerun={done} problems={problems}")
    lines = [f"# Rerun triggered for {len(done)} run(s)", ""]
    for rid in done:
        lines.append(f"- ✅ [{rid}](https://github.com/{repo}/actions/runs/{rid})")
    for problem in problems:
        lines.append(f"- ⚠️ {problem} (may already be rerunning)")
    spoken = f"{len(done)} failed healthcare runs ke rerun trigger kar diye, Sir."
    if problems:
        spoken += f" {len(problems)} skip hue."
    return "Healthcare Rerun", "\n".join(lines), spoken


def _issues_report(token: str, repo: str) -> tuple[str, str, str]:
    issues = _auto_heal_issues(token, repo)
    if not issues:
        return ("Healthcare Auto-heal Issues", "No open auto-heal issues. ✅",
                "Koi auto-heal issue open nahi hai.")
    lines = [f"# Auto-heal Issues ({len(issues)})", ""]
    for issue in issues:
        lines.append(f"- [#{issue['number']} {issue['title']}]({issue['html_url']})")
    spoken = f"{len(issues)} auto-heal issues open hain."
    return "Healthcare Auto-heal Issues", "\n".join(lines), spoken


def _brief_report(token: str, repo: str) -> tuple[str, str, str]:
    runs = _recent_runs(token, repo, per_page=20)
    success = next((r for r in runs if r.get("conclusion") == "success"), None)
    if success is None:
        return ("Daily Healthcare Brief", "No successful run with a brief artifact yet.",
                "Brief abhi available nahi hai.")
    artifacts = _get(
        f"/repos/{repo}/actions/runs/{success['id']}/artifacts", token)
    artifact = next(
        (a for a in artifacts.get("artifacts", [])
         if (a.get("name") or "").startswith("daily-brief")), None)
    if artifact is None:
        return ("Daily Healthcare Brief",
                f"Latest success {success['id']} has no brief artifact.",
                "Brief artifact nahi mila.")
    response = requests.get(
        API_BASE + f"/repos/{repo}/actions/artifacts/{artifact['id']}/zip",
        headers=_headers(token), timeout=60)
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
        name = next((n for n in zf.namelist() if n.endswith("daily_brief.md")), None)
        if name is None:
            name = next((n for n in zf.namelist() if n.endswith(".md")), None)
        text = zf.read(name).decode("utf-8", "replace") if name else ""
    body = text[:4000] or "Brief artifact was empty."
    return ("Daily Healthcare Brief", body,
            "Daily healthcare brief panel me dikha raha hoon, Sir.")


# --------------------------------------------------------------------------- #
# Local watcher (mirror of the cloud healer while Jarvis is running)
# --------------------------------------------------------------------------- #


def _watch_cycle(token: str, repo: str) -> str:
    runs = _failed_runs(token, repo)
    rerun: list[int] = []
    for run in runs[:5]:
        age = _age_hours(run.get("created_at"))
        attempt = int(run.get("run_attempt") or 1)
        if age is not None and age > 36:
            continue  # leave ancient history (e.g. superseded Dec-11 runs) alone
        if attempt >= WATCH_ATTEMPT_CAP:
            continue  # cloud healer opens an issue at the cap
        try:
            code = _post(
                f"/repos/{repo}/actions/runs/{run['id']}/rerun-failed-jobs", token)
            if code in (200, 201):
                rerun.append(int(run["id"]))
        except Exception:
            pass
        time.sleep(1)
    _audit(f"watch cycle rerun={rerun}")
    age_note = ""
    success = next((r for r in _recent_runs(token, repo)
                    if r.get("conclusion") == "success"), None)
    if success:
        age = _age_hours(success.get("created_at"))
        if age and age > 26:
            age_note = f"\n⚠️ No successful run for {age:.0f}h — check the schedule."
    if rerun:
        return f"Auto-reran {len(rerun)} failed run(s): {rerun}.{age_note}"
    return f"No fresh failures to rerun.{age_note}"


def _watch_loop() -> None:
    stop: threading.Event = _watch["stop"]  # type: ignore[assignment]
    while not stop.is_set():
        try:
            token = _token()
            repo = str(_watch.get("repo") or DEFAULT_REPO)
            if token:
                report = _watch_cycle(token, repo)
                player = _watch.get("player")
                if player is not None and report:
                    try:
                        player.show_content("Healthcare Watch", report)
                        player.write_log("JARVIS: healthcare watch cycle complete")
                    except Exception:
                        pass
        except Exception:
            pass
        stop.wait(WATCH_INTERVAL_SECONDS)


def _start_watch(player, repo: str) -> str:
    existing = _watch.get("thread")
    if existing is not None and getattr(existing, "is_alive", lambda: False)():
        return "Healthcare watch pehle se chal raha hai, Sir."
    _watch["repo"] = repo
    _watch["player"] = player
    stop = threading.Event()
    _watch["stop"] = stop
    thread = threading.Thread(target=_watch_loop, name="healthcare-watch", daemon=True)
    _watch["thread"] = thread
    thread.start()
    _audit("watch started")
    return ("Healthcare watch shuru — har 30 minute failed jobs check karke "
            "auto-rerun karunga aur panel me report dunga.")


def _stop_watch() -> str:
    stop = _watch.get("stop")
    if isinstance(stop, threading.Event):
        stop.set()
    _audit("watch stopped")
    return "Healthcare watch band kar diya, Sir."


# --------------------------------------------------------------------------- #
# Plugin entry point
# --------------------------------------------------------------------------- #


def _build_report(action: str, parameters: dict) -> tuple[str, str, str]:
    repo = _repo(parameters)
    token = _token()
    if requests is None:
        return ("Healthcare Ops", "requests library unavailable.",
                "Sir, healthcare plugin ko requests library chahiye.")
    if not token:
        return ("Healthcare Ops", "No GitHub credential found.",
                "Sir, GitHub token nahi mila — GitHub Desktop login check karo "
                "ya GITHUB_TOKEN set karo.")
    if action == "failed":
        return _failed_report(token, repo)
    if action == "rerun":
        return _rerun_report(token, repo)
    if action == "issues":
        return _issues_report(token, repo)
    if action == "brief":
        return _brief_report(token, repo)
    return _status_report(token, repo)


def _run_sync(action: str, parameters: dict, player) -> str:
    title, body, spoken = _build_report(action, parameters)
    if player is not None:
        try:
            player.show_content(title, body)
            player.write_log(f"JARVIS: {spoken}")
        except Exception:
            pass
        return spoken
    return body[:1800]


def _background(action: str, parameters: dict, player) -> None:
    try:
        _run_sync(action, parameters, player)
    except Exception as exc:  # pragma: no cover - never let the thread die loudly
        try:
            if player is not None:
                player.write_log(f"JARVIS: healthcare_ops error: {exc}")
        except Exception:
            pass


def run(parameters: dict, player=None, session_memory=None) -> str:
    parameters = parameters or {}
    action = (parameters.get("action") or "status").strip().lower()
    if action not in {"status", "failed", "rerun", "issues", "brief",
                      "watch_start", "watch_stop"}:
        action = "status"

    try:
        if action == "watch_start":
            return _start_watch(player, _repo(parameters))
        if action == "watch_stop":
            return _stop_watch()

        if player is not None:
            # Network work off the voice/UI thread; detail renders via player.
            threading.Thread(
                target=_background, args=(action, parameters, player),
                daemon=True, name=f"healthcare-{action}").start()
            acks = {
                "status": "Healthcare pipeline status check kar raha hoon, Sir.",
                "failed": "Failed healthcare runs dekh raha hoon, Sir.",
                "rerun": "Failed healthcare jobs rerun kar raha hoon, Sir.",
                "issues": "Auto-heal issues la raha hoon, Sir.",
                "brief": "Aaj ka healthcare brief nikal raha hoon, Sir.",
            }
            return acks.get(action, "Healthcare pipeline check kar raha hoon.")

        # Headless / tests / phone dashboard: do the work and return text.
        return _run_sync(action, parameters, None)
    except Exception as exc:  # noqa: BLE001 - plugin must never raise
        return f"Sir, healthcare_ops me error aaya: {type(exc).__name__}: {exc}"
