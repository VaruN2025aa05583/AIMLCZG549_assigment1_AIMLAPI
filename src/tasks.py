"""Prefect tasks for the churn pipeline: ingestion, pre-processing and EDA.

Every task logs through the Prefect run logger, so all activity appears in the
Prefect Cloud dashboard (Runs -> <run> -> Logs). Tables are also published as
Prefect artifacts (Runs -> <run> -> Artifacts).
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # headless backend: no display needed
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
import seaborn as sns  # noqa: E402
from prefect import get_run_logger, task  # noqa: E402
from prefect.artifacts import create_table_artifact  # noqa: E402
from scipy.stats import chi2_contingency  # noqa: E402
from sklearn.ensemble import RandomForestClassifier  # noqa: E402
from sklearn.preprocessing import MinMaxScaler  # noqa: E402

from src import config  # noqa: E402

sns.set_theme(style="whitegrid")


def _records(df: pd.DataFrame) -> list[dict]:
    """DataFrame -> JSON-safe list of dicts (needed for table artifacts)."""
    return json.loads(df.to_json(orient="records"))


# ===========================================================================
# 1.2  DATA INGESTION
# ===========================================================================
def _download_from_kaggle() -> pd.DataFrame:
    import kagglehub

    folder = kagglehub.dataset_download(config.KAGGLE_HANDLE)
    return pd.read_csv(Path(folder) / config.KAGGLE_FILE)


@task(name="ingest-data", retries=2, retry_delay_seconds=5)
def ingest_data() -> pd.DataFrame:
    """Load the Telco churn dataset (Kaggle) and validate it."""
    logger = get_run_logger()
    config.RAW_DIR.mkdir(parents=True, exist_ok=True)

    if config.RAW_PATH.exists():
        source = f"local cache {config.RAW_PATH.name}"
        df = pd.read_csv(config.RAW_PATH)
    else:
        try:
            logger.info("Downloading dataset from Kaggle: %s", config.KAGGLE_HANDLE)
            df = _download_from_kaggle()
            source = "Kaggle (kagglehub)"
        except Exception as exc:  # noqa: BLE001
            logger.warning("Kaggle download failed (%s); using public mirror", exc)
            resp = requests.get(config.MIRROR_URL, timeout=60)
            resp.raise_for_status()
            config.RAW_PATH.write_bytes(resp.content)
            df = pd.read_csv(config.RAW_PATH)
            source = "public mirror of the Kaggle dataset"
        df.to_csv(config.RAW_PATH, index=False)

    # ---- validation ------------------------------------------------------
    if len(df) < config.MIN_RECORDS:
        raise ValueError(f"Only {len(df)} records; need >= {config.MIN_RECORDS}")
    missing_cols = {config.TARGET, config.ID_COL, *config.NUMERIC_COLS} - set(df.columns)
    if missing_cols:
        raise ValueError(f"Dataset is missing expected columns: {missing_cols}")

    logger.info("Ingested %d rows x %d columns from %s", len(df), df.shape[1], source)
    return df


# ===========================================================================
# 1.3  DATA PRE-PROCESSING
# ===========================================================================
@task(name="preprocess-data")
def preprocess_data(df_raw: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Summary stats, dtypes, missing values, imputation and normalisation."""
    logger = get_run_logger()
    df = df_raw.copy()
    df.columns = df.columns.str.strip()

    # Blank strings (e.g. TotalCharges = " ") are really missing values
    df = df.replace(r"^\s*$", np.nan, regex=True)
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce")

    # ---- data types ------------------------------------------------------
    logger.info("Data types:\n%s", df.dtypes.astype(str).to_string())

    # ---- summary statistics ----------------------------------------------
    num_summary = df[config.NUMERIC_COLS + ["SeniorCitizen"]].describe().T.round(3)
    logger.info("Summary statistics (numeric):\n%s", num_summary.to_string())

    # ---- missing values (before) -----------------------------------------
    missing_before = df.isna().sum()
    missing_report = (
        missing_before[missing_before > 0].rename("missing_count").reset_index()
        .rename(columns={"index": "column"})
    )
    logger.info(
        "Missing values before imputation: %s",
        missing_before[missing_before > 0].to_dict() or "none",
    )

    # ---- impute numeric columns (median) ---------------------------------
    for col in config.NUMERIC_COLS:
        n_missing = int(df[col].isna().sum())
        if n_missing:
            median = float(df[col].median())
            df[col] = df[col].fillna(median)
            logger.info("Imputed %d missing values in %s with median=%.2f", n_missing, col, median)
    missing_after = int(df[config.NUMERIC_COLS].isna().sum().sum())
    logger.info("Missing numeric values after imputation: %d", missing_after)

    # ---- normalisation (Min-Max) -----------------------------------------
    scaled = MinMaxScaler().fit_transform(df[config.NUMERIC_COLS])
    for i, col in enumerate(config.NUMERIC_COLS):
        df[f"{col}_norm"] = scaled[:, i]
    logger.info(
        "Normalised %s with Min-Max scaling -> range [%.1f, %.1f]",
        config.NUMERIC_COLS, scaled.min(), scaled.max(),
    )

    config.PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    df.to_csv(config.CLEAN_PATH, index=False)

    # ---- publish artifacts to the Cloud dashboard ------------------------
    create_table_artifact(
        key="summary-statistics",
        table=_records(num_summary.reset_index().rename(columns={"index": "feature"})),
        description="Summary statistics of numeric features",
    )
    create_table_artifact(
        key="missing-values-report",
        table=_records(missing_report) or [{"column": "none", "missing_count": 0}],
        description="Missing values found before imputation",
    )

    qa = {
        "rows": int(len(df)),
        "columns": int(df.shape[1]),
        "missing_before": int(missing_before.sum()),
        "missing_after": missing_after,
    }
    logger.info("Pre-processing finished: %s", qa)
    return df, qa


# ===========================================================================
# 1.4  EXPLORATORY DATA ANALYSIS
# ===========================================================================
def cramers_v(x: pd.Series, y: pd.Series) -> float:
    """Association between two categorical variables (0..1)."""
    table = pd.crosstab(x, y)
    chi2 = chi2_contingency(table, correction=False)[0]
    n = table.values.sum()
    r, k = table.shape
    return float(np.sqrt((chi2 / n) / max(1, min(r - 1, k - 1))))


def correlation_ratio(categories: pd.Series, values: pd.Series) -> float:
    """Association between a categorical and a numeric variable (eta, 0..1)."""
    cats = categories.astype(str).to_numpy()
    vals = values.to_numpy(dtype=float)
    ss_total = ((vals - vals.mean()) ** 2).sum()
    if ss_total == 0:
        return 0.0
    ss_between = sum(
        (cats == c).sum() * (vals[cats == c].mean() - vals.mean()) ** 2 for c in np.unique(cats)
    )
    return float(np.sqrt(ss_between / ss_total))


def _save(fig: plt.Figure, name: str) -> None:
    config.FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(config.FIG_DIR / name, dpi=110)
    plt.close(fig)


@task(name="exploratory-data-analysis")
def run_eda(df_clean: pd.DataFrame) -> dict:
    """Correlations, binning, encoding, feature importance and charts."""
    logger = get_run_logger()
    df = df_clean.copy()

    # categorical columns are identified BEFORE derived columns are added
    cat_cols = [
        c for c in df.select_dtypes(exclude="number").columns
        if c not in (config.ID_COL, config.TARGET)
    ]
    df["ChurnFlag"] = (df[config.TARGET] == "Yes").astype(int)
    churn_rate = float(df["ChurnFlag"].mean())
    logger.info("Overall churn rate: %.1f%%", churn_rate * 100)

    # ---- binning ---------------------------------------------------------
    df["tenure_group"] = pd.cut(
        df["tenure"], bins=[-1, 12, 24, 48, 60, 72],
        labels=["0-12m", "13-24m", "25-48m", "49-60m", "61-72m"],
    )
    df["charge_band"] = pd.qcut(
        df["MonthlyCharges"], q=4, labels=["Low", "Medium", "High", "Very High"]
    )
    by_tenure = df.groupby("tenure_group", observed=True)["ChurnFlag"].mean().round(3)
    by_band = df.groupby("charge_band", observed=True)["ChurnFlag"].mean().round(3)
    logger.info("Binning: churn rate by tenure group:\n%s", by_tenure.to_string())
    logger.info("Binning: churn rate by monthly-charge quartile:\n%s", by_band.to_string())

    # ---- correlations: numeric <-> numeric -------------------------------
    num_cols = config.NUMERIC_COLS + ["SeniorCitizen", "ChurnFlag"]
    corr = df[num_cols].corr().round(3)
    logger.info("Pearson correlation matrix (numeric):\n%s", corr.to_string())

    # ---- correlations: categorical <-> target / numeric ------------------
    cramers = pd.Series({c: cramers_v(df[c], df[config.TARGET]) for c in cat_cols})
    cramers = cramers.sort_values(ascending=False).round(3)
    eta = pd.Series({c: correlation_ratio(df[c], df["MonthlyCharges"]) for c in cat_cols})
    eta = eta.sort_values(ascending=False).round(3)
    logger.info("Cramer's V (categorical vs Churn), top 8:\n%s", cramers.head(8).to_string())
    logger.info("Correlation ratio (categorical vs MonthlyCharges), top 8:\n%s", eta.head(8).to_string())

    # ---- encoding --------------------------------------------------------
    model_df = df[cat_cols + config.NUMERIC_COLS + ["SeniorCitizen"]].copy()
    binary_cols = [c for c in cat_cols if model_df[c].nunique() == 2]
    for c in binary_cols:  # label-encode two-level columns
        levels = sorted(model_df[c].unique())
        model_df[c] = model_df[c].map({levels[0]: 0, levels[1]: 1})
    multi_cols = [c for c in cat_cols if c not in binary_cols]
    X = pd.get_dummies(model_df, columns=multi_cols, drop_first=True, dtype=int)
    y = df["ChurnFlag"]
    logger.info(
        "Encoding: %d binary columns label-encoded, %d multi-level columns one-hot encoded "
        "-> %d model features", len(binary_cols), len(multi_cols), X.shape[1],
    )
    X.assign(Churn=y).to_csv(config.ENCODED_PATH, index=False)

    # ---- feature importance (random forest) ------------------------------
    rf = RandomForestClassifier(
        n_estimators=100, max_depth=8, random_state=42, n_jobs=-1, class_weight="balanced"
    )
    rf.fit(X, y)
    importance = pd.Series(rf.feature_importances_, index=X.columns).sort_values(ascending=False)
    logger.info("Top 10 features by Random Forest importance:\n%s", importance.head(10).round(4).to_string())

    # ======================= VISUALISATIONS ===============================
    # Univariate: numeric distributions
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, config.NUMERIC_COLS):
        sns.histplot(df[col], kde=True, ax=ax)
        ax.set_title(f"Distribution of {col}")
    _save(fig, "01_univariate_numeric.png")

    # Univariate: categorical counts
    fig, axes = plt.subplots(2, 2, figsize=(13, 8))
    for ax, col in zip(axes.ravel(), ["Churn", "Contract", "InternetService", "PaymentMethod"]):
        sns.countplot(data=df, x=col, ax=ax)
        ax.set_title(f"Count of {col}")
        ax.tick_params(axis="x", rotation=15)
    _save(fig, "02_univariate_categorical.png")

    # Bivariate: numeric vs churn
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, config.NUMERIC_COLS):
        sns.boxplot(data=df, x=config.TARGET, y=col, ax=ax)
        ax.set_title(f"{col} by Churn")
    _save(fig, "03_bivariate_numeric_vs_churn.png")

    # Bivariate: churn rate by category / bin
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, ["Contract", "InternetService", "tenure_group"]):
        rate = df.groupby(col, observed=True)["ChurnFlag"].mean()
        rate.plot.bar(ax=ax, color="steelblue")
        ax.set_title(f"Churn rate by {col}")
        ax.set_ylabel("Churn rate")
        ax.tick_params(axis="x", rotation=15)
    _save(fig, "04_bivariate_churn_rate.png")

    # Correlation heatmap
    fig, ax = plt.subplots(figsize=(6.5, 5))
    sns.heatmap(corr, annot=True, cmap="coolwarm", vmin=-1, vmax=1, ax=ax)
    ax.set_title("Correlation heatmap (numeric features)")
    _save(fig, "05_correlation_heatmap.png")

    # Cramer's V
    fig, ax = plt.subplots(figsize=(7, 5))
    cramers.head(10).sort_values().plot.barh(ax=ax, color="darkorange")
    ax.set_title("Association with Churn (Cramer's V)")
    _save(fig, "06_cramers_v.png")

    # Feature importance
    fig, ax = plt.subplots(figsize=(8, 6))
    importance.head(15).sort_values().plot.barh(ax=ax, color="seagreen")
    ax.set_title("Top 15 features - Random Forest importance")
    _save(fig, "07_feature_importance.png")

    # Bivariate scatter
    fig, ax = plt.subplots(figsize=(7, 5))
    sample = df.sample(n=min(1500, len(df)), random_state=42)
    sns.scatterplot(data=sample, x="tenure", y="MonthlyCharges", hue=config.TARGET, alpha=0.6, ax=ax)
    ax.set_title("Tenure vs MonthlyCharges (coloured by Churn)")
    _save(fig, "08_scatter_tenure_charges.png")
    logger.info("Saved 8 charts to %s", config.FIG_DIR)

    # ---- publish artifacts ----------------------------------------------
    create_table_artifact(
        key="feature-importance",
        table=_records(importance.head(15).round(4).rename("importance").reset_index()
                       .rename(columns={"index": "feature"})),
        description="Top 15 features by Random Forest importance",
    )
    create_table_artifact(
        key="cramers-v-vs-churn",
        table=_records(cramers.head(10).rename("cramers_v").reset_index()
                       .rename(columns={"index": "feature"})),
        description="Association of categorical features with Churn",
    )

    return {
        "churn_rate": round(churn_rate, 4),
        "n_features_encoded": int(X.shape[1]),
        "top_feature": str(importance.index[0]),
        "top_3_features": list(importance.index[:3]),
        "top_cramers_feature": str(cramers.index[0]),
    }
