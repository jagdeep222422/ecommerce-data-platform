# E-Commerce Data Pipeline

A learning and portfolio project that ingests public sample e-commerce data, stores raw JSON locally, applies product data checks, and builds a small feature dataset with Python and pandas. The repository also contains Databricks/PySpark pipeline examples and SQL queries for further development.

## Current scope

The local pipeline is the runnable path:

1. Fetch product catalogue data from FakeStore API.
2. Fetch carts and users from FakeStore API and flatten cart items.
3. Optionally fetch live weather data when `OPENWEATHER_API_KEY` is configured.
4. Validate the latest product file and save a JSON quality report.
5. Build product-level features and save them to CSV.

The local run does **not** execute a Databricks DLT pipeline, deploy cloud resources, create a production dashboard, or run a scheduled production workflow.

## Technology

- Python 3.10+
- REST APIs and `requests`
- pandas
- pytest
- scikit-learn and MLflow for optional experiments
- Databricks, PySpark, Delta Lake and SQL examples are included separately

## Project layout

```text
ingestion/       API ingestion scripts
quality/         Local product data quality checks
ml/              Feature engineering and optional MLflow experiments
dlt/             Databricks Delta Live Tables example
notebooks/       Databricks notebook examples
sql/             Example analytics queries for Databricks tables
tests/           Unit tests
run_demo.py      Local pipeline runner
requirements.txt Python dependencies
```

## Run locally

Use Python 3.10 or later.

```bash
git clone https://github.com/jagdeep222422/ecommerce-data-platform.git
cd ecommerce-data-platform
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
python run_demo.py
```

The demo requires internet access for FakeStore API. Weather is optional. Without an API key, the weather stage reports that it was skipped; it does not generate fake weather records.

Run tests:

```bash
pytest -q
```

## Data quality

The local quality module checks required columns, null values, unique product IDs, positive numeric prices, rating bounds and non-negative review counts when those fields are present. Missing required columns are reported as failures. A non-passing result makes the command exit unsuccessfully.

Reports are appended to `data/dq_log.json`.

## Feature dataset and model limitations

The source catalogue provides product prices, ratings and review counts. It does not provide historical sales or demand observations. Therefore, `demand_score_normalized` is a normalized review-count interest proxy. It is **not** actual sales, units sold, or a future-demand label.

Feature engineering produces one row per product and adds category-level statistics. Weather columns are optional enrichment; if no weather file exists, neutral placeholder values are used and should not be interpreted as observed weather.

The optional MLflow experiment refuses to generate synthetic training rows when a feature file is missing. It also checks that enough usable records and target variation exist before training. The sample API catalogue is generally too small to support meaningful model evaluation. Use a real historical transaction dataset with time-based train/test splits before describing this as demand forecasting.

To run the optional experiment after feature generation:

```bash
python ml/demand_forecast.py
mlflow ui
```

## Databricks examples

`dlt/pipeline.py`, `notebooks/`, `databricks.yml` and `sql/dashboards.sql` are examples for a Databricks environment. They require workspace-specific storage paths, pipeline resources, catalog/schema setup and runtime compatibility checks. They are not automatically deployed by the local runner or GitHub Actions workflow.

The CI workflow currently runs Python compilation, formatting/import checks and unit tests. It does not claim to deploy to Databricks.

## Configuration

Copy `.env.example` to `.env` only if you are using a local environment loader, or export variables in your shell. Never commit real credentials.

Optional weather key:

```bash
export OPENWEATHER_API_KEY="your_api_key"
```

## License

MIT. See [LICENSE](LICENSE).
