# Demo video script (target 8-10 minutes)

Upload to Google Drive and share the link with "Anyone with the link can view".

| Time | Who | What to show / say |
|---|---|---|
| 0:00 | Member 1 | Introduce group (Group 32 / names), problem statement: predicting customer churn, dataset and why it is suitable (7,000+ records) |
| 1:00 | Member 2 | Walk through the folder structure and `src/tasks.py` (ingest, preprocess, EDA) |
| 2:30 | Member 3 | Show `src/flows.py` and `src/deploy.py` (interval = 120 s). Run `python -m src.deploy` live |
| 3:30 | Member 3 | Prefect Cloud dashboard: new runs appearing every 2 minutes, open one run, show Logs tab and Artifacts |
| 5:30 | Member 2 | Show charts in `outputs/figures/` and explain 2-3 insights (contract type, tenure, feature importance) |
| 6:30 | Member 4 | Run `api_client.py`: point out the 6 details retrieved. Run `api_tests.py`: show PASS table and status codes |
| 8:00 | Member 4 | Postman: one 200 request, one 404 and one 422 request |
| 9:00 | Member 1 | Summary and each member's contribution |

Tips: record the screen at 1080p, keep the terminal font large, and start recording only after
the deployment has already completed a couple of runs so the dashboard is not empty.
