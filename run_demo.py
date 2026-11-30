"""Run the local e-commerce data pipeline demo.

This runner stops on the first failed stage and reports only work that completed.
It uses live FakeStore product/cart endpoints; weather is optional.
"""
import subprocess
import sys


def run_step(title, command):
    print(f"\n== {title} ==", flush=True)
    subprocess.run([sys.executable, *command], check=True)


def main():
    run_step("Ingest products", ["ingestion/fetch_products.py"])
    run_step("Ingest carts and users", ["ingestion/fetch_orders.py"])
    run_step("Optional weather ingestion", ["ingestion/fetch_weather.py"])
    run_step("Product data quality", ["quality/dq_checks.py"])
    run_step("Build product features", ["ml/feature_engineering.py"])
    print(
        "\nLocal pipeline stages completed. ML model training is intentionally separate: "
        "the public sample catalogue is too small for a meaningful forecast evaluation."
    )


if __name__ == "__main__":
    main()
