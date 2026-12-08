| Test | Method | Endpoint | Expected | Actual | ms | Result |
|---|---|---|---|---|---|---|
| T1 Get deployment by name | GET | `/deployments/name/telco-churn-data-pipeline/churn-pi...` | 200 | 200 | 954 | PASS |
| T2 Filter flows | POST | `/flows/filter` | 200 | 200 | 1181 | PASS |
| T3 Filter flow runs | POST | `/flow_runs/filter` | 200 | 200 | 1824 | PASS |
| T4 Filter logs | POST | `/logs/filter` | 200 | 200 | 772 | PASS |
| T5 Filter artifacts | POST | `/artifacts/filter` | 200 | 200 | 810 | PASS |
| T6 Invalid API key | GET | `/deployments/name/telco-churn-data-pipeline/churn-pi...` | 401/403 | 401 | 751 | PASS |
| T7 Unknown deployment ID | GET | `/deployments/c3b3d087-bc61-4ddd-9b38-b21834d0bdd8` | 404 | 404 | 849 | PASS |
| T8 Malformed request body | POST | `/flows/filter` | 422 | 422 | 767 | PASS |
