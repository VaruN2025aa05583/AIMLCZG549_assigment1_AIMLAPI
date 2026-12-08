"""Central configuration for the Telco Customer Churn data pipeline."""
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

# ---- folders -------------------------------------------------------------
DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
OUTPUT_DIR = BASE_DIR / "outputs"
FIG_DIR = OUTPUT_DIR / "figures"

RAW_PATH = RAW_DIR / "telco_churn.csv"
CLEAN_PATH = PROCESSED_DIR / "telco_churn_clean.csv"
ENCODED_PATH = PROCESSED_DIR / "telco_churn_encoded.csv"
HISTORY_PATH = OUTPUT_DIR / "run_history.csv"

# ---- dataset (Kaggle: blastchar/telco-customer-churn) --------------------
KAGGLE_HANDLE = "blastchar/telco-customer-churn"
KAGGLE_FILE = "WA_Fn-UseC_-Telco-Customer-Churn.csv"
# Public copy of the same dataset, used only if the Kaggle download fails
MIRROR_URL = (
    "https://raw.githubusercontent.com/IBM/telco-customer-churn-on-icp4d/"
    "master/data/Telco-Customer-Churn.csv"
)
MIN_RECORDS = 1000

# ---- schema --------------------------------------------------------------
TARGET = "Churn"
ID_COL = "customerID"
NUMERIC_COLS = ["tenure", "MonthlyCharges", "TotalCharges"]

# ---- Prefect -------------------------------------------------------------
FLOW_NAME = "telco-churn-data-pipeline"
DEPLOYMENT_NAME = "churn-pipeline-every-2-min"
SCHEDULE_SECONDS = 120
