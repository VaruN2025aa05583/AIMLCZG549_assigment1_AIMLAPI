"""Main Prefect flow: ingest -> pre-process -> EDA -> monitor.

Run once for a smoke test:   python -m src.flows
"""
from __future__ import annotations

import time
from datetime import datetime, timezone

import pandas as pd
from prefect import flow, get_run_logger
from prefect.artifacts import create_markdown_artifact

from src import config
from src.tasks import ingest_data, preprocess_data, run_eda


@flow(name=config.FLOW_NAME, log_prints=True)
def churn_data_pipeline() -> dict:
    logger = get_run_logger()
    started = time.perf_counter()
    logger.info("=== Churn data pipeline started ===")

    raw = ingest_data()
    clean, qa = preprocess_data(raw)
    eda = run_eda(clean)

    # ---- monitoring: one history row per scheduled run -------------------
    duration = round(time.perf_counter() - started, 2)
    record = {
        "run_time_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "duration_sec": duration,
        **qa,
        **{k: (",".join(v) if isinstance(v, list) else v) for k, v in eda.items()},
    }
    config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([record]).to_csv(
        config.HISTORY_PATH, mode="a", index=False, header=not config.HISTORY_PATH.exists()
    )

    create_markdown_artifact(
        key="pipeline-run-summary",
        description="Headline numbers of the latest pipeline run",
        markdown=(
            "## Pipeline run summary\n\n"
            "| Metric | Value |\n|---|---|\n"
            f"| Rows processed | {qa['rows']} |\n"
            f"| Columns (after normalisation) | {qa['columns']} |\n"
            f"| Missing values before imputation | {qa['missing_before']} |\n"
            f"| Missing numeric values after imputation | {qa['missing_after']} |\n"
            f"| Churn rate | {eda['churn_rate']:.1%} |\n"
            f"| Encoded model features | {eda['n_features_encoded']} |\n"
            f"| Most important feature | {eda['top_feature']} |\n"
            f"| Total duration (s) | {duration} |\n"
        ),
    )
    logger.info("=== Pipeline finished in %.2fs ===", duration)
    return record


if __name__ == "__main__":
    churn_data_pipeline()
