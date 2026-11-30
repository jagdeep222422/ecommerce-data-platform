"""Pandas-based batch checks for the local Silver products dataset.

The checks are deliberately dependency-light so they can run locally and in CI.
On Databricks, pass a pandas DataFrame created from the Silver Delta table.
"""
import json
import logging
import os
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict

import pandas as pd

logger = logging.getLogger(__name__)
REQUIRED_COLUMNS = ("product_id", "title", "price", "category")


def run_basic_checks(df: pd.DataFrame, table_name: str = "silver_products") -> Dict[str, Any]:
    """Validate required fields, uniqueness and basic product value ranges."""
    checks = []
    for column in REQUIRED_COLUMNS:
        exists = column in df.columns
        checks.append({
            "check": f"column_exists_{column}",
            "passed": bool(exists),
            "detail": "column present" if exists else "required column is missing",
        })
        if exists:
            null_count = int(df[column].isna().sum())
            checks.append({
                "check": f"no_nulls_{column}",
                "passed": null_count == 0,
                "detail": f"{null_count} null values",
            })

    if "product_id" in df.columns:
        duplicate_count = int(df["product_id"].duplicated().sum())
        checks.append({
            "check": "unique_product_id",
            "passed": duplicate_count == 0,
            "detail": f"{duplicate_count} duplicate product IDs",
        })

    if "price" in df.columns:
        prices = pd.to_numeric(df["price"], errors="coerce")
        invalid_count = int((prices.isna() | (prices <= 0)).sum())
        checks.append({
            "check": "positive_numeric_price",
            "passed": invalid_count == 0,
            "detail": f"{invalid_count} missing, non-numeric or non-positive prices",
        })

    if "title" in df.columns:
        empty_count = int(df["title"].astype("string").str.strip().eq("").fillna(False).sum())
        checks.append({
            "check": "non_empty_title",
            "passed": empty_count == 0,
            "detail": f"{empty_count} empty titles",
        })

    if "rating" in df.columns:
        ratings = pd.to_numeric(df["rating"], errors="coerce")
        invalid_count = int((df["rating"].notna() & ratings.isna()).sum() + (ratings.notna() & ~ratings.between(0, 5)).sum())
        checks.append({
            "check": "rating_between_0_and_5",
            "passed": invalid_count == 0,
            "detail": f"{invalid_count} ratings outside the 0-5 range",
        })

    if "review_count" in df.columns:
        reviews = pd.to_numeric(df["review_count"], errors="coerce")
        invalid_count = int((df["review_count"].notna() & reviews.isna()).sum() + (reviews.notna() & (reviews < 0)).sum())
        checks.append({
            "check": "non_negative_review_count",
            "passed": invalid_count == 0,
            "detail": f"{invalid_count} negative review counts",
        })

    passed = sum(check["passed"] for check in checks)
    total = len(checks)
    score = round((passed / total) * 100, 2) if total else 0.0
    status = "PASS" if total and passed == total else "WARN" if score >= 80 else "FAIL"
    result = {
        "table": table_name,
        "run_date": str(date.today()),
        "run_timestamp": datetime.now().astimezone().isoformat(),
        "total_checks": total,
        "passed_checks": passed,
        "failed_checks": total - passed,
        "success_percent": score,
        "status": status,
        "check_details": checks,
    }
    for check in checks:
        logger.info("%s %s: %s", "PASS" if check["passed"] else "FAIL",
                    check["check"], check["detail"])
    return result


def run_product_quality_checks(df: pd.DataFrame) -> Dict[str, Any]:
    """Public entry point retained for callers using the former function name."""
    return run_basic_checks(df, "silver_products")


def save_dq_results(results: Dict[str, Any], output_path: str = "data/dq_log.json") -> str:
    """Append one quality result to a local JSON history file."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        history = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(history, list):
            history = []
    except (FileNotFoundError, json.JSONDecodeError):
        history = []
    history.append(results)
    path.write_text(json.dumps(history, indent=2), encoding="utf-8")
    return str(path)


def load_latest_products(path: str = None) -> pd.DataFrame:
    """Load the newest product JSON file and flatten FakeStore's nested rating."""
    path = path or os.getenv("BRONZE_PRODUCTS_PATH", "data/bronze/products")
    files = sorted(Path(path).glob("*/*.json"), key=lambda item: item.stat().st_mtime)
    if not files:
        raise FileNotFoundError(f"No product JSON files found under {path}. Run ingestion first.")
    raw = json.loads(files[-1].read_text(encoding="utf-8"))
    df = pd.DataFrame(raw)
    if "rating" in df.columns:
        rating = df["rating"].apply(lambda value: value if isinstance(value, dict) else {})
        df["rating"] = rating.apply(lambda value: value.get("rate"))
        df["review_count"] = rating.apply(lambda value: value.get("count"))
    return df.rename(columns={"id": "product_id"})


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    products = load_latest_products()
    result = run_product_quality_checks(products)
    save_dq_results(result)
    print(json.dumps(result, indent=2))
    if result["status"] != "PASS":
        raise SystemExit("Product data quality checks did not all pass.")
