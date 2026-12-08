"""Create the Prefect Cloud deployment and run it every 2 minutes.

    python -m src.deploy

Keep this terminal open: it hosts the runner that executes each scheduled run.
Prefect Cloud stores the schedule, run history, logs and artifacts, which you
see in the dashboard (Runs / Deployments / Artifacts).
"""
from src import config
from src.flows import churn_data_pipeline

if __name__ == "__main__":
    churn_data_pipeline.serve(
        name=config.DEPLOYMENT_NAME,
        interval=config.SCHEDULE_SECONDS,  # every 2 minutes
        tags=["assignment-1", "churn", "dataops"],
        description="Ingest -> pre-process -> EDA for Telco churn data, every 2 minutes.",
        limit=1,  # never overlap two runs
    )
