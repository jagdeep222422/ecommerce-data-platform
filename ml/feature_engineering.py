"""Build a product-level demand-interest feature dataset.

FakeStore provides a product catalogue and review counts, not a time series of
sales. The target in this demo is therefore a normalized review-count proxy,
not a measured future-sales forecast.
"""
import logging
import os
from datetime import datetime
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


def build_features_pandas(
    products_df: pd.DataFrame, weather_df: pd.DataFrame = None
) -> pd.DataFrame:
    """Create one feature row per product, enriched with category statistics."""
    required = {"product_id", "price", "category", "rating", "review_count"}
    missing = required.difference(products_df.columns)
    if missing:
        raise ValueError(f"Products data is missing required columns: {sorted(missing)}")
    if products_df.empty:
        raise ValueError("Cannot build features from an empty products DataFrame.")

    products = products_df.copy()
    for column in ("price", "rating", "review_count"):
        products[column] = pd.to_numeric(products[column], errors="coerce")
    products = products.dropna(subset=["product_id", "price", "category", "review_count"])
    products = products.loc[(products["price"] > 0) & (products["review_count"] >= 0)]
    if products.empty:
        raise ValueError("No valid product rows remain after basic filtering.")

    category_stats = products.groupby("category").agg(
        product_count=("product_id", "count"),
        avg_price=("price", "mean"),
        max_price=("price", "max"),
        min_price=("price", "min"),
        avg_rating=("rating", "mean"),
    )
    features = products.merge(category_stats, left_on="category", right_index=True, how="left")

    month = datetime.now().month
    season_map = {
        12: (0, "Winter"), 1: (0, "Winter"), 2: (0, "Winter"),
        3: (1, "Spring"), 4: (1, "Spring"), 5: (1, "Spring"),
        6: (2, "Summer"), 7: (2, "Summer"), 8: (2, "Summer"),
        9: (3, "Autumn"), 10: (3, "Autumn"), 11: (3, "Autumn"),
    }
    season_code, season_name = season_map[month]
    features["season_encoded"] = season_code
    features["season_name"] = season_name
    features["price_bucket"] = pd.cut(
        features["price"],
        bins=[0, 20, 50, 100, 500, float("inf")],
        labels=[0, 1, 2, 3, 4],
        include_lowest=True,
    ).astype(int)

    max_reviews = float(features["review_count"].max())
    features["demand_score_normalized"] = (
        features["review_count"] / max_reviews if max_reviews > 0 else 0.0
    )

    if weather_df is not None and not weather_df.empty:
        for column in ("temperature_c", "humidity_pct"):
            if column not in weather_df.columns:
                raise ValueError(f"Weather data is missing required column: {column}")
        features["avg_temperature_c"] = pd.to_numeric(
            weather_df["temperature_c"], errors="coerce"
        ).mean()
        features["avg_humidity_pct"] = pd.to_numeric(
            weather_df["humidity_pct"], errors="coerce"
        ).mean()
        features["weather_data_available"] = True
    else:
        features["avg_temperature_c"] = 0.0
        features["avg_humidity_pct"] = 0.0
        features["weather_data_available"] = False

    features["feature_created_at"] = datetime.now().astimezone().isoformat()
    features["feature_version"] = "v1.1"
    numeric_columns = [
        "avg_price", "max_price", "min_price", "avg_rating",
        "price", "demand_score_normalized",
    ]
    features[numeric_columns] = features[numeric_columns].fillna(0).round(3)
    return features


def get_feature_columns() -> list:
    """Numeric columns used by the optional ML experiment."""
    return [
        "product_count", "avg_price", "max_price", "min_price",
        "avg_rating", "price_bucket", "season_encoded",
        "avg_temperature_c", "avg_humidity_pct",
    ]


def get_target_column() -> str:
    """Return the review-count proxy target; this is not future sales."""
    return "demand_score_normalized"


def save_features(
    features_df: pd.DataFrame,
    output_path: str = "data/features/demand_features.csv",
) -> str:
    """Write the feature dataset to CSV for local development."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    features_df.to_csv(path, index=False)
    logger.info("Saved %s feature rows to %s", len(features_df), path)
    return str(path)


def load_products(path: str = None) -> pd.DataFrame:
    """Load the latest ingested product file and normalize its nested rating."""
    path = path or os.getenv("BRONZE_PRODUCTS_PATH", "data/bronze/products")
    files = sorted(Path(path).glob("*/*.json"), key=lambda item: item.stat().st_mtime)
    if not files:
        raise FileNotFoundError(f"No product JSON files found under {path}. Run ingestion first.")
    import json
    raw = json.loads(files[-1].read_text(encoding="utf-8"))
    products = pd.DataFrame(raw)
    if "rating" in products.columns:
        rating = products["rating"].apply(lambda value: value if isinstance(value, dict) else {})
        products["rating"] = rating.apply(lambda value: value.get("rate"))
        products["review_count"] = rating.apply(lambda value: value.get("count"))
    return products.rename(columns={"id": "product_id"})


def load_weather(path: str = None) -> pd.DataFrame:
    """Load the latest weather file if one exists; weather remains optional."""
    path = path or os.getenv("WEATHER_OUTPUT_DIR", "data/bronze/weather")
    files = sorted(Path(path).glob("*/*.json"), key=lambda item: item.stat().st_mtime)
    if not files:
        return pd.DataFrame()
    import json
    return pd.DataFrame(json.loads(files[-1].read_text(encoding="utf-8")))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    products = load_products()
    weather = load_weather()
    feature_df = build_features_pandas(products, weather)
    print(feature_df.head().to_string(index=False))
    print(f"\nFeature rows: {len(feature_df)}")
    print(f"Target: {get_target_column()} (review-count proxy, not sales forecast)")
    print(f"Features: {get_feature_columns()}")
    print(f"Saved: {save_features(feature_df)}")
