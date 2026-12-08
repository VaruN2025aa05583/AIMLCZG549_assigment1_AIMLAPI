# AIMLCZG549 - Assignment I: Cloud Data Pipeline for Telco Customer Churn

A DataOps pipeline orchestrated by **Prefect Cloud**. It ingests the Kaggle *Telco Customer
Churn* dataset, pre-processes it, runs EDA and publishes results to a cloud dashboard every
**2 minutes**. Application details are then retrieved and tested through the Prefect Cloud REST API.

```
Kaggle dataset -> ingest -> preprocess -> EDA -> monitoring/artifacts
                      (Prefect tasks in one flow, scheduled every 120 s)
                                   |
                  Prefect Cloud dashboard  <-- REST API <-- api_client.py / Postman
```

## Folder layout
```
src/config.py      constants (paths, dataset, flow + deployment names)
src/tasks.py       ingest_data, preprocess_data, run_eda  (steps 1.2 - 1.4)
src/flows.py       the flow + run-history monitoring       (step 1.5)
src/deploy.py      deployment, interval = 120 s            (step 1.5)
api/api_client.py  retrieves + displays 6 application details (3.1, 3.2)
api/api_tests.py   8 automated tests with HTTP status codes   (3.3)
api/postman_collection.json, api/curl_examples.md   manual API testing (3.3)
```

## Setup (about 10 minutes)
```bash
python -m venv .venv
source .venv/bin/activate           
pip install -r requirements.txt
```
 # Windows: .venv\Scripts\activate
1. Create a free account at https://app.prefect.cloud and make a workspace.
2. In the UI: profile -> **API Keys** -> create a key.
3. Log in from the terminal:
   ```bash
   prefect cloud login -k <YOUR_API_KEY>
   ```
   (or run `prefect cloud login` and pick "browser").

## Run
**Step 1 - smoke test (one run):**
```bash
python -m src.flows
```
Downloads the dataset the first time (Kaggle, with a public mirror as fallback) and caches it in `data/raw/`.

**Step 2 - start the 2-minute schedule (keep this terminal open):**
```bash
python -m src.deploy
```
Leave it running for at least 10 minutes so the dashboard shows 5+ scheduled runs.

**Step 3 - API access (open a second terminal, same venv):**
```bash
python api/api_client.py      # displays flow, deployment, runs, logs, artifacts, version
python api/api_tests.py       # PASS/FAIL table with status codes
```
For Postman: import `api/postman_collection.json`, set the `base_url` and `api_key`
collection variables. `base_url` is your `PREFECT_API_URL` (run `prefect config view` to see it).

## Where things show up
| What | Where |
|---|---|
| Scheduled runs every 2 min | Cloud UI -> **Runs** and **Deployments** -> churn-pipeline-every-2-min |
| Logging of all activity | Cloud UI -> Runs -> click a run -> **Logs** tab |
| Summary stats, missing values, feature importance | Cloud UI -> **Artifacts** |
| Charts (PNG) | `outputs/figures/` |
| Cleaned / encoded data | `data/processed/` |
| Per-run monitoring history | `outputs/run_history.csv` |

## Screenshot checklist for the Word report
1. Cloud dashboard home with several completed runs
2. Deployment page showing the 2-minute interval schedule
3. A run's Logs tab: ingestion, preprocessing, EDA log lines
4. Artifacts page (summary-statistics, missing-values-report, feature-importance, pipeline-run-summary)
5. 3-4 charts from `outputs/figures/`
6. Terminal output of `api_client.py`
7. Terminal output / table of `api_tests.py`
8. Postman: 2 successful requests (200) and the 404 + 422 error cases

## Troubleshooting
- `Flow not found` in api_client: run `python -m src.flows` once first.
- Kaggle download fails: harmless, the pipeline falls back to the public mirror automatically.
- Port/permission issues on Windows: run the terminal as a normal user inside the venv.
- Schedule not firing: the `python -m src.deploy` terminal must stay open.
