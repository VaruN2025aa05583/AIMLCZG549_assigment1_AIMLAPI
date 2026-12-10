"""Retrieve and display application details through the Prefect Cloud REST API.

    python api/api_client.py

Credentials come from PREFECT_API_URL / PREFECT_API_KEY (env vars) or, if those
are not set, from the profile created by `prefect cloud login`.

Every raw response is saved to api/api_responses/*.json for the report.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import requests

FLOW_NAME = "telco-churn-data-pipeline"
DEPLOYMENT_NAME = "churn-pipeline-every-2-min"
OUT_DIR = Path(__file__).resolve().parent / "api_responses"


def get_credentials() -> tuple[str, str]:
    url, key = os.getenv("PREFECT_API_URL"), os.getenv("PREFECT_API_KEY")
    if not (url and key):
        try:
            from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL

            url = url or PREFECT_API_URL.value()
            key = key or PREFECT_API_KEY.value()
        except Exception:  # noqa: BLE001
            pass
    if not url or not key:
        sys.exit("Set PREFECT_API_URL and PREFECT_API_KEY, or run `prefect cloud login` first.")
    return url.rstrip("/"), key


BASE_URL, API_KEY = get_credentials()
HEADERS = {"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"}


def call(name: str, method: str, path: str, body: dict | None = None) -> requests.Response:
    """Send a request, print status + latency and save the response to disk."""
    start = time.perf_counter()
    resp = requests.request(method, f"{BASE_URL}{path}", headers=HEADERS, json=body, timeout=30)
    ms = (time.perf_counter() - start) * 1000
    print(f"\n{method} {path}\n  -> HTTP {resp.status_code} {resp.reason} ({ms:.0f} ms)")

    OUT_DIR.mkdir(exist_ok=True)
    try:
        payload = resp.json()
    except ValueError:
        payload = resp.text
    (OUT_DIR / f"{name}.json").write_text(
        json.dumps(
            {"request": {"method": method, "path": path, "body": body},
             "status_code": resp.status_code, "response": payload},
            indent=2, default=str,
        )
    )
    resp.raise_for_status()
    return resp


def header(title: str) -> None:
    print("\n" + "=" * 70 + f"\n{title}\n" + "=" * 70)


def main() -> None:
    # ---- 1. Flow details -------------------------------------------------
    header("1. FLOW DETAILS")
    flows = call("01_flow", "POST", "/flows/filter",
                 {"flows": {"name": {"any_": [FLOW_NAME]}}}).json()
    if not flows:
        sys.exit(f"Flow '{FLOW_NAME}' not found. Run the pipeline first (python -m src.flows).")
    flow = flows[0]
    print(f"  Flow name   : {flow['name']}")
    print(f"  Flow ID     : {flow['id']}")
    print(f"  Created     : {flow.get('created')}")
    print(f"  Tags        : {flow.get('tags')}")

    # ---- 2. Deployment details -------------------------------------------
    header("2. DEPLOYMENT DETAILS")
    dep = call("02_deployment", "GET", f"/deployments/name/{FLOW_NAME}/{DEPLOYMENT_NAME}").json()
    schedules = dep.get("schedules") or []
    print(f"  Deployment  : {dep['name']}")
    print(f"  Deployment ID: {dep['id']}")
    print(f"  Status      : {dep.get('status')}  | paused: {dep.get('paused')}")
    for s in schedules:
        sched = s.get("schedule", {})
        print(f"  Schedule    : every {sched.get('interval')} seconds | active: {s.get('active')}")
    print(f"  Tags        : {dep.get('tags')}")
    print(f"  Description : {dep.get('description')}")
    dep_id = dep["id"]

    # ---- 3. Flow-run history ---------------------------------------------
    header("3. RECENT FLOW RUNS")
    completed = {"state": {"type": {"any_": ["COMPLETED"]}}}
    runs = call("03_flow_runs", "POST", "/flow_runs/filter", {
        "flow_runs": {"deployment_id": {"any_": [dep_id]}, **completed},
        "sort": "START_TIME_DESC", "limit": 5,
    }).json()
    print(f"  {'Run name':<26}{'State':<12}{'Start time (UTC)':<30}{'Run time (s)':>12}")
    for r in runs:
        print(f"  {r['name']:<26}{(r.get('state_name') or '-'):<12}"
              f"{str(r.get('start_time')):<30}{(r.get('total_run_time') or 0):>12.1f}")

    count = call("04_flow_run_count", "POST", "/flow_runs/count",
                 {"flow_runs": {"deployment_id": {"any_": [dep_id]}, **completed}}).json()
    print(f"\n  Total completed runs of this deployment so far: {count}")

    # ---- 4. Logs of the latest run ---------------------------------------
    header("4. LOGS OF THE LATEST RUN")
    if runs:
        logs = call("05_logs", "POST", "/logs/filter", {
            "logs": {"flow_run_id": {"any_": [runs[0]["id"]]}},
            "sort": "TIMESTAMP_ASC", "limit": 8,
        }).json()
        for entry in logs:
            first_line = entry["message"].splitlines()[0][:90]
            print(f"  [{entry['timestamp'][:19]}] L{entry['level']:<3} {first_line}")

    # ---- 5. Artifacts ----------------------------------------------------
    header("5. PUBLISHED ARTIFACTS")
    arts = call("06_artifacts", "POST", "/artifacts/filter",
                {"sort": "CREATED_DESC", "limit": 6}).json()
    for a in arts:
        print(f"  {str(a.get('key')):<26} type={str(a.get('type')):<9} created={str(a.get('created'))[:19]}")

    # ---- 6. Latest flow run detail ---------------------------------------
    header("6. LATEST FLOW RUN DETAIL")
    if runs:
        run = call("07_flow_run_detail", "GET", f"/flow_runs/{runs[0]['id']}").json()
        print(f"  Run name   : {run['name']}")
        print(f"  Run ID     : {run['id']}")
        print(f"  State      : {run.get('state_type')} ({run.get('state_name')})")
        print(f"  Start time : {run.get('start_time')}")
        print(f"  Run time   : {run.get('total_run_time')} s")
        print(f"  Tags       : {run.get('tags')}")

    print(f"\nDone. Raw responses saved in {OUT_DIR}")


if __name__ == "__main__":
    main()