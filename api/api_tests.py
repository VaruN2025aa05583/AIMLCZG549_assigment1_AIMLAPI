"""Automated API tests: positive cases, error cases and HTTP status codes.

    python api/api_tests.py

Prints a PASS/FAIL table and writes api/api_responses/test_report.md, which can
be pasted/screenshotted into the report.
"""
from __future__ import annotations

import sys
import uuid
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from api_client import API_KEY, BASE_URL, DEPLOYMENT_NAME, FLOW_NAME, HEADERS, OUT_DIR  # noqa: E402

BAD_HEADERS = {"Authorization": "Bearer invalid-key-123", "Content-Type": "application/json"}

# (test name, method, path, body, headers, accepted status codes, why)
TESTS = [
    ("T1 Get deployment by name", "GET",
     f"/deployments/name/{FLOW_NAME}/{DEPLOYMENT_NAME}", None, HEADERS, {200},
     "Existing resource -> 200 OK"),
    ("T2 Filter flows", "POST", "/flows/filter",
     {"flows": {"name": {"any_": [FLOW_NAME]}}}, HEADERS, {200},
     "Valid query -> 200 OK"),
    ("T3 Filter flow runs", "POST", "/flow_runs/filter",
     {"sort": "START_TIME_DESC", "limit": 5}, HEADERS, {200},
     "Valid query -> 200 OK"),
    ("T4 Filter logs", "POST", "/logs/filter",
     {"sort": "TIMESTAMP_ASC", "limit": 5}, HEADERS, {200},
     "Valid query -> 200 OK"),
    ("T5 Filter artifacts", "POST", "/artifacts/filter",
     {"sort": "CREATED_DESC", "limit": 5}, HEADERS, {200},
     "Valid query -> 200 OK"),
    ("T6 Invalid API key", "GET",
     f"/deployments/name/{FLOW_NAME}/{DEPLOYMENT_NAME}", None, BAD_HEADERS, {401, 403},
     "Bad credentials -> 401 Unauthorized (403 also acceptable)"),
    ("T7 Unknown deployment ID", "GET", f"/deployments/{uuid.uuid4()}", None, HEADERS, {404},
     "Missing resource -> 404 Not Found"),
    ("T8 Malformed request body", "POST", "/flows/filter",
     {"limit": "not-a-number"}, HEADERS, {422},
     "Invalid payload -> 422 Unprocessable Entity"),
]


def main() -> int:
    rows, failures = [], 0
    for name, method, path, body, headers, expected, why in TESTS:
        try:
            resp = requests.request(method, f"{BASE_URL}{path}", headers=headers, json=body, timeout=30)
            status, ms = resp.status_code, resp.elapsed.total_seconds() * 1000
        except requests.RequestException as exc:
            status, ms = 0, 0.0
            print(f"{name}: request error {exc}")
        ok = status in expected
        failures += not ok
        rows.append((name, method, path.split("?")[0], "/".join(map(str, sorted(expected))),
                     status, f"{ms:.0f}", "PASS" if ok else "FAIL", why))

    lines = [
        "| Test | Method | Endpoint | Expected | Actual | ms | Result |",
        "|---|---|---|---|---|---|---|",
    ]
    for n, m, p, e, a, ms, r, _ in rows:
        short = p if len(p) < 55 else p[:52] + "..."
        lines.append(f"| {n} | {m} | `{short}` | {e} | {a} | {ms} | {r} |")
    report = "\n".join(lines)
    print("\n" + report)
    print(f"\n{len(rows) - failures}/{len(rows)} tests passed")

    OUT_DIR.mkdir(exist_ok=True)
    (OUT_DIR / "test_report.md").write_text(report + "\n")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
