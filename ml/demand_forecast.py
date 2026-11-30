"""Optional ML experiment for the review-count interest proxy.

The source API has no historical sales series. Model metrics from this dataset
must not be described as future-sales forecasting performance.
"""
import logging
import os
from datetime import datetime

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor, RandomForestRegressor
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import cross_val_score, train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from ml.feature_engineering import get_feature_columns, get_target_column

logger = logging.getLogger(__name__)
EXPERIMENT_NAME = "ecommerce-review-interest-proxy"
MODEL_NAME = "EcommerceReviewInterestModel"
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")


def load_features(feature_path: str = "data/features/demand_features.csv") -> pd.DataFrame:
    """Load an existing feature file; never silently invent training data."""
    if not os.path.isfile(feature_path):
        raise FileNotFoundError(
            f"{feature_path} not found. Run ingestion and feature engineering first."
        )
    return pd.read_csv(feature_path)


def prepare_training_data(features_df: pd.DataFrame):
    """Validate feature columns and return numeric X/y data."""
    required = get_feature_columns() + [get_target_column()]
    missing = [column for column in required if column not in features_df.columns]
    if missing:
        raise ValueError(f"Feature dataset is missing columns: {missing}")
    data = features_df[required].apply(pd.to_numeric, errors="coerce").dropna()
    if len(data) < 10:
        raise ValueError(
            "At least 10 complete rows are required for a basic train/test split. "
            "The current FakeStore catalogue is usually too small for meaningful model evaluation."
        )
    X = data[get_feature_columns()]
    y = data[get_target_column()]
    if y.nunique() < 2:
        raise ValueError("Target has fewer than two distinct values; model training is not meaningful.")
    return X, y


def evaluate_model(model, X_test: pd.DataFrame, y_test: pd.Series) -> dict:
    """Return standard regression metrics."""
    predictions = model.predict(X_test)
    return {
        "rmse": round(float(np.sqrt(mean_squared_error(y_test, predictions))), 4),
        "mae": round(float(mean_absolute_error(y_test, predictions)), 4),
        "r2": round(float(r2_score(y_test, predictions)), 4) if len(y_test) > 1 else 0.0,
    }


def train_and_log(
    features_df: pd.DataFrame,
    model_type: str = "random_forest",
    run_name: str = None,
    register_model: bool = False,
) -> str:
    """Train one candidate model and log it to MLflow.

    Registry publishing is opt-in because local MLflow installations may not
    have a model registry backend configured.
    """
    models = {
        "random_forest": RandomForestRegressor(n_estimators=100, max_depth=4, random_state=42),
        "gradient_boosting": GradientBoostingRegressor(n_estimators=50, learning_rate=0.05, random_state=42),
        "ridge": Pipeline([("scaler", StandardScaler()), ("model", Ridge(alpha=1.0))]),
    }
    if model_type not in models:
        raise ValueError(f"Unsupported model_type {model_type!r}; choose one of {sorted(models)}")

    X, y = prepare_training_data(features_df)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )
    model = models[model_type]
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)
    name = run_name or f"{model_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    with mlflow.start_run(run_name=name) as run:
        mlflow.log_params({
            "model_type": model_type,
            "train_size": len(X_train),
            "test_size": len(X_test),
            "target": get_target_column(),
            "target_interpretation": "normalized_review_count_proxy",
        })
        model.fit(X_train, y_train)
        metrics = evaluate_model(model, X_test, y_test)
        mlflow.log_metrics(metrics)

        folds = min(5, len(X))
        if folds >= 2:
            scores = cross_val_score(model, X, y, cv=folds, scoring="r2")
            mlflow.log_metric("cv_r2_mean", float(scores.mean()))
            mlflow.log_metric("cv_r2_std", float(scores.std()))

        log_kwargs = {"sk_model": model, "artifact_path": "review_interest_model",
                      "input_example": X_test.head(min(5, len(X_test)))}
        if register_model:
            log_kwargs["registered_model_name"] = MODEL_NAME
        mlflow.sklearn.log_model(**log_kwargs)
        logger.info("Logged %s with metrics %s", model_type, metrics)
        return run.info.run_id


def run_all_experiments(features_df: pd.DataFrame, register_model: bool = False) -> dict:
    """Compare candidate regressors; registry publication remains opt-in."""
    return {
        model_type: train_and_log(
            features_df, model_type=model_type, register_model=register_model
        )
        for model_type in ("random_forest", "gradient_boosting", "ridge")
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    feature_data = load_features()
    runs = run_all_experiments(feature_data)
    print("MLflow runs (review-interest proxy; not future-sales forecasting):")
    for model_name, run_id in runs.items():
        print(f"{model_name}: {run_id}")
    print("View results with: mlflow ui")
