# Databricks notebook source
# MAGIC %md
# MAGIC # E-Commerce Data Pipeline — Databricks notebook
# MAGIC
# MAGIC This notebook demonstrates a small Bronze → Silver → Gold workflow using
# MAGIC public FakeStore sample products and carts. Cart values are sample data,
# MAGIC not verified business sales. It does not require Azure credentials.
# MAGIC
# MAGIC The notebook writes Delta tables to DBFS and registers them in the current
# MAGIC workspace catalog/schema. DBFS availability depends on workspace policy.
# COMMAND ----------
import json
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window

BASE_PATH = "dbfs:/FileStore/ecommerce_platform"
BRONZE_PRODUCTS = f"{BASE_PATH}/bronze/products"
BRONZE_ORDERS = f"{BASE_PATH}/bronze/orders"
BRONZE_USERS = f"{BASE_PATH}/bronze/users"
SILVER_PRODUCTS = f"{BASE_PATH}/silver/products"
SILVER_ORDERS = f"{BASE_PATH}/silver/orders"
SILVER_USERS = f"{BASE_PATH}/silver/users"
GOLD_CATEGORY = f"{BASE_PATH}/gold/category_summary"
GOLD_ORDER_LINES = f"{BASE_PATH}/gold/order_product_enriched"
GOLD_DEMAND_FEATURES = f"{BASE_PATH}/gold/demand_features"

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Ingest public sample data
# COMMAND ----------
def get_json(url):
    response = requests.get(url, timeout=20)
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        raise ValueError(f"Expected a JSON list from {url}")
    return data

run_timestamp = datetime.now(timezone.utc).isoformat()
products = get_json("https://fakestoreapi.com/products")
carts = get_json("https://fakestoreapi.com/carts")
users_raw = get_json("https://fakestoreapi.com/users")
users = [{
    "user_id": user.get("id"),
    "username": user.get("username"),
    "city": user.get("address", {}).get("city"),
    "state": user.get("address", {}).get("state"),
    "zipcode": user.get("address", {}).get("zipcode"),
} for user in users_raw]

for product in products:
    product["_ingestion_timestamp"] = run_timestamp
    product["_source"] = "fakestoreapi.com/products"

order_lines = []
for cart in carts:
    for item in cart.get("products", []):
        order_lines.append({
            "cart_id": cart.get("id"),
            "user_id": cart.get("userId"),
            "order_date": cart.get("date"),
            "product_id": item.get("productId"),
            "quantity": item.get("quantity"),
            "_ingestion_timestamp": run_timestamp,
            "_source": "fakestoreapi.com/carts",
        })

dbutils.fs.mkdirs(BRONZE_PRODUCTS)
dbutils.fs.mkdirs(BRONZE_ORDERS)
dbutils.fs.mkdirs(BRONZE_USERS)
stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
products_file = f"{BRONZE_PRODUCTS}/products_{stamp}.json"
orders_file = f"{BRONZE_ORDERS}/orders_{stamp}.json"
users_file = f"{BRONZE_USERS}/users_{stamp}.json"
dbutils.fs.put(products_file, json.dumps(products), overwrite=False)
dbutils.fs.put(orders_file, json.dumps(order_lines), overwrite=False)
dbutils.fs.put(users_file, json.dumps(users), overwrite=False)

print(f"Fetched {len(products)} sample products and {len(carts)} sample carts.")
print(f"Flattened cart line items: {len(order_lines)}")
print(f"Fetched {len(users)} sample user dimension records.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Bronze → Silver: validate and normalize
# COMMAND ----------
raw_products = spark.read.option("multiLine", "true").json(products_file)
silver_products = (
    raw_products
    .select(
        F.col("id").cast(IntegerType()).alias("product_id"),
        F.trim(F.col("title")).alias("title"),
        F.col("price").cast(DoubleType()).alias("price"),
        F.col("category"),
        F.col("description"),
        F.col("rating.rate").cast(DoubleType()).alias("rating"),
        F.col("rating.count").cast(IntegerType()).alias("review_count"),
        F.col("_ingestion_timestamp"),
        F.col("_source"),
    )
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("title").isNotNull() & (F.length("title") > 0))
    .filter(F.col("price").isNotNull() & (F.col("price") > 0))
    .dropDuplicates(["product_id"])
)

raw_orders = spark.read.option("multiLine", "true").json(orders_file)
raw_users = spark.read.option("multiLine", "true").json(users_file)
silver_users = (
    raw_users
    .select(
        F.col("user_id").cast(IntegerType()),
        F.col("username"),
        F.col("city"),
        F.col("state"),
        F.col("zipcode"),
    )
    .filter(F.col("user_id").isNotNull())
    .dropDuplicates(["user_id"])
)

silver_orders = (
    raw_orders
    .select(
        F.col("cart_id").cast(IntegerType()),
        F.col("user_id").cast(IntegerType()),
        F.to_timestamp("order_date").alias("order_date"),
        F.col("product_id").cast(IntegerType()),
        F.col("quantity").cast(IntegerType()),
        F.col("_ingestion_timestamp"),
    )
    .filter(F.col("cart_id").isNotNull())
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
)

if silver_products.limit(1).count() == 0:
    raise ValueError("No valid product rows remain after Silver validation.")

silver_products.write.format("delta").mode("overwrite").save(SILVER_PRODUCTS)
silver_orders.write.format("delta").mode("overwrite").save(SILVER_ORDERS)
silver_users.write.format("delta").mode("overwrite").save(SILVER_USERS)

spark.sql(f"CREATE TABLE IF NOT EXISTS silver_products USING DELTA LOCATION '{SILVER_PRODUCTS}'")
spark.sql(f"CREATE TABLE IF NOT EXISTS silver_orders USING DELTA LOCATION '{SILVER_ORDERS}'")
spark.sql(f"CREATE TABLE IF NOT EXISTS silver_users USING DELTA LOCATION '{SILVER_USERS}'")

display(silver_products.limit(10))
display(silver_orders.limit(10))
display(silver_users.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Silver → Gold: category catalogue summary
# COMMAND ----------
window_all = Window.partitionBy()

gold_category = (
    silver_products
    .groupBy("category")
    .agg(
        F.count("product_id").alias("total_products"),
        F.round(F.avg("price"), 2).alias("avg_price_usd"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
        F.sum("review_count").alias("total_reviews"),
        F.round(F.sum("price"), 2).alias("total_listed_price"),
    )
    .withColumn(
        "review_interest_score",
        F.when(F.sum("total_reviews").over(window_all) > 0,
        F.round(
            F.col("total_reviews") / F.sum("total_reviews").over(window_all), 4
        )).otherwise(F.lit(0.0))
    )
    .withColumn("updated_at", F.current_timestamp())
    .withColumn(
        "price_segment",
        F.when(F.col("avg_price_usd") > 200, "Premium")
        .when(F.col("avg_price_usd") > 50, "Mid-Range")
        .otherwise("Budget"),
    )
)

gold_category.write.format("delta").mode("overwrite").save(GOLD_CATEGORY)
spark.sql(f"CREATE TABLE IF NOT EXISTS gold_category_summary USING DELTA LOCATION '{GOLD_CATEGORY}'")
display(gold_category.orderBy(F.desc("total_listed_price")))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Gold: sample cart line items enriched with product details
# COMMAND ----------
gold_order_lines = (
    silver_orders.alias("o")
    .join(silver_products.alias("p"), on="product_id", how="left")
    .join(silver_users.alias("u"), F.col("o.user_id") == F.col("u.user_id"), "left")
    .select(
        F.col("o.cart_id"), F.col("o.user_id"),
        F.col("u.city").alias("customer_city"),
        F.col("o.order_date"), F.col("o.product_id"),
        F.col("p.title").alias("product_name"),
        F.col("p.category"),
        F.col("p.price").alias("unit_price"),
        F.col("o.quantity"),
        F.round(F.col("p.price") * F.col("o.quantity"), 2).alias("sample_cart_line_value"),
        F.current_timestamp().alias("updated_at"),
    )
)

gold_order_lines.write.format("delta").mode("overwrite").save(GOLD_ORDER_LINES)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Gold: category-level review-interest features
# COMMAND ----------
gold_demand_features = (
    silver_products
    .groupBy("category")
    .agg(
        F.count("product_id").alias("product_count"),
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
        F.sum("review_count").alias("review_count_proxy"),
    )
)
gold_demand_features = (
    gold_demand_features
    .withColumn(
        "review_interest_score",
        F.when(
            F.sum("review_count_proxy").over(window_all) > 0,
            F.round(
                F.col("review_count_proxy")
                / F.sum("review_count_proxy").over(window_all),
                4,
            ),
        ).otherwise(F.lit(0.0)),
    )
    .withColumn("season_month", F.month(F.current_timestamp()))
    .withColumn(
        "season_encoded",
        F.when(F.col("season_month").isin(12, 1, 2), 0)
        .when(F.col("season_month").isin(3, 4, 5), 1)
        .when(F.col("season_month").isin(6, 7, 8), 2)
        .otherwise(3),
    )
    .withColumn("updated_at", F.current_timestamp())
)
gold_demand_features.write.format("delta").mode("overwrite").save(GOLD_DEMAND_FEATURES)
spark.sql(
    f"CREATE TABLE IF NOT EXISTS gold_demand_features USING DELTA LOCATION '{GOLD_DEMAND_FEATURES}'"
)
display(gold_demand_features.orderBy(F.desc("review_interest_score")))


spark.sql(f"CREATE TABLE IF NOT EXISTS gold_order_product_enriched USING DELTA LOCATION '{GOLD_ORDER_LINES}'")
display(gold_order_lines.limit(20))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Basic validation and SQL
# COMMAND ----------
product_count = silver_products.count()
duplicate_count = (
    silver_products.groupBy("product_id").count()
    .filter(F.col("count") > 1).count()
)
invalid_price_count = silver_products.filter(
    F.col("price").isNull() | (F.col("price") <= 0)
).count()

quality_summary = {
    "product_rows": product_count,
    "duplicate_product_ids": duplicate_count,
    "invalid_prices": invalid_price_count,
    "status": "PASS" if product_count > 0 and duplicate_count == 0 and invalid_price_count == 0 else "FAIL",
}
print(json.dumps(quality_summary, indent=2))
if quality_summary["status"] != "PASS":
    raise ValueError("Silver product validation failed.")

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT category, total_products, avg_price_usd, avg_rating,
# MAGIC        total_reviews, total_listed_price, price_segment
# MAGIC FROM gold_category_summary
# MAGIC ORDER BY total_listed_price DESC
