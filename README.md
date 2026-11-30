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

The demo requires internet access for FakeStore API. Weather is optional. Without an API key, the weather stage reports that it was skipped; it does not generate fake weather records. The scripts accept `BRONZE_PRODUCTS_PATH`, `BRONZE_ORDERS_PATH`, and `BRONZE_USERS_PATH` so you can direct their output to a mounted storage location when one is available.

Run tests:

```bash
pytest -q
```

## Data quality

The local quality module checks required columns, null values, unique product IDs, positive numeric prices, rating bounds and non-negative review counts when those fields are present. Missing required columns are reported as failures. A non-passing result makes the command exit unsuccessfully.

Reports are appended to `data/dq_log.json`.

## Feature dataset and model limitations

The source catalogue provides product prices, ratings and review counts. It does not provide historical sales or demand observations. Therefore, `demand_score_normalized` is a normalized review-count interest proxy. It is **not** actual sales, units sold, or a future-demand label.

Feature engineering produces one row per product and adds category-level statistics. Weather columns are optional enrichment; when no weather file exists, the numeric weather features are set to zero and `weather_data_available` is set to `false` so they are not mistaken for observed conditions.

The optional MLflow experiment refuses to generate synthetic training rows when a feature file is missing. It also checks that enough usable records and target variation exist before training. The sample API catalogue is generally too small to support meaningful model evaluation. Use a real historical transaction dataset with time-based train/test splits before describing this as demand forecasting.

To run the optional experiment after feature generation:

```bash
python ml/demand_forecast.py
mlflow ui
```

## Databricks Community Edition notebook

Open `notebooks/community_edition_pipeline.py` as a Databricks notebook and run all cells. It fetches sample products, carts and users, creates Silver Delta tables, and builds category and cart-line Gold tables. It uses DBFS paths and public sample data; workspace policies may restrict DBFS access. The cart line values are illustrative sample values, not verified sales.

## Databricks DLT bundle

`dlt/pipeline.py`, `notebooks/`, `databricks.yml` and `sql/dashboards.sql` are Databricks examples. The bundle defines a Unity Catalog DLT pipeline using serverless compute. Serverless pipelines require Unity Catalog, the Advanced pipeline edition and a serverless-enabled workspace/region. If your workspace does not meet those requirements, change the pipeline compute settings and configure a supported classic cluster before deployment. The bundle does not create an ADLS mount or upload local data. Configure the three Bronze paths in `databricks.yml` to point to folders accessible to your workspace, and make sure those folders contain the product, order-line and user JSON files before starting the pipeline. The Community Edition notebook is a separate, self-contained sample workflow.

The CI workflow currently runs Python compilation, Databricks bundle YAML parsing and unit tests. It does not deploy to Databricks.

## Databricks deployment

Install the Databricks CLI and authenticate to your own workspace first. Then update the Bronze path variables in `databricks.yml` to paths that already exist and are readable by the pipeline.

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

After deployment, open the Databricks Workflows / Delta Live Tables page and start the `E-Commerce Medallion Pipeline`. This repository does not provision Azure storage, create mounts, or configure cloud credentials. The DLT pipeline has not been run against a live workspace as part of this code change.

## Configuration

Export variables in your shell for local runs. Never commit real credentials.

Optional weather key:

```bash
export OPENWEATHER_API_KEY="your_api_key"
```

## License

MIT. See [LICENSE](LICENSE).
