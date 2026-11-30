"""Databricks Delta Live Tables pipeline for FakeStore sample data.

Ingestion scripts land JSON arrays in the configured Bronze paths. This pipeline
cleans the product, cart-line and user datasets, then creates catalogue and
sample-cart analytics. Cart values are not verified business sales.
"""
import dlt
from pyspark.sql.functions import (
    avg, col, count, current_timestamp, lit, month, round as spark_round,
    sum as spark_sum, to_timestamp, when,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType

INPUT_PATH_PRODUCTS = spark.conf.get(
    "ecommerce.bronze.products", "/mnt/datalake/bronze/products/"
)
INPUT_PATH_ORDERS = spark.conf.get(
    "ecommerce.bronze.orders", "/mnt/datalake/bronze/orders/"
)
INPUT_PATH_USERS = spark.conf.get(
    "ecommerce.bronze.users", "/mnt/datalake/bronze/users/"
)


def _read_bronze(path):
    """Read multiline JSON array files incrementally with Auto Loader."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(path)
        .withColumn("_load_timestamp", current_timestamp())
    )


@dlt.table(name="bronze_products", comment="Raw FakeStore product catalogue records")
def bronze_products():
    return _read_bronze(INPUT_PATH_PRODUCTS)


@dlt.table(name="bronze_orders", comment="Raw flattened FakeStore cart line items")
def bronze_orders():
    return _read_bronze(INPUT_PATH_ORDERS)


@dlt.table(name="bronze_users", comment="Raw FakeStore sample customer dimension records")
def bronze_users():
    return _read_bronze(INPUT_PATH_USERS)


@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL AND product_id > 0")
@dlt.expect_or_drop("valid_price", "price IS NOT NULL AND price > 0")
@dlt.expect_or_drop("title_not_empty", "title IS NOT NULL AND LENGTH(title) > 0")
@dlt.expect("valid_rating", "rating IS NULL OR rating BETWEEN 0 AND 5")
@dlt.table(name="silver_products", comment="Validated and deduplicated product catalogue")
def silver_products():
    return (
        dlt.read_stream("bronze_products")
        .select(
            col("id").cast(IntegerType()).alias("product_id"),
            col("title").cast(StringType()),
            col("price").cast(DoubleType()),
            col("category").cast(StringType()),
            col("description").cast(StringType()),
            col("rating.rate").cast(DoubleType()).alias("rating"),
            col("rating.count").cast(IntegerType()).alias("review_count"),
            col("_ingestion_timestamp").cast("timestamp").alias("ingested_at"),
            col("_source").alias("source_system"),
            current_timestamp().alias("processed_at"),
        )
        .dropDuplicates(["product_id"])
    )


@dlt.expect_or_drop("valid_cart_id", "cart_id IS NOT NULL")
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL AND user_id > 0")
@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL AND product_id > 0")
@dlt.expect_or_drop("positive_quantity", "quantity IS NOT NULL AND quantity > 0")
@dlt.table(name="silver_orders", comment="Validated FakeStore cart line items")
def silver_orders():
    return (
        dlt.read_stream("bronze_orders")
        .select(
            col("cart_id").cast(IntegerType()),
            col("user_id").cast(IntegerType()),
            to_timestamp(col("order_date")).alias("order_date"),
            col("product_id").cast(IntegerType()),
            col("quantity").cast(IntegerType()),
            current_timestamp().alias("processed_at"),
        )
    )


@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL AND user_id > 0")
@dlt.table(name="silver_users", comment="Sample user dimension with contact details omitted")
def silver_users():
    return (
        dlt.read_stream("bronze_users")
        .select(
            col("user_id").cast(IntegerType()),
            col("username").cast(StringType()),
            col("city").cast(StringType()),
            col("state").cast(StringType()),
            col("zipcode").cast(StringType()),
            current_timestamp().alias("processed_at"),
        )
        .dropDuplicates(["user_id"])
    )


@dlt.table(
    name="gold_category_summary",
    comment="Product catalogue metrics; listed-price sum is not revenue or inventory valuation",
)
def gold_category_summary():
    return (
        dlt.read("silver_products")
        .groupBy("category")
        .agg(
            count("product_id").alias("total_products"),
            spark_round(avg("price"), 2).alias("avg_price_usd"),
            spark_round(avg("rating"), 2).alias("avg_rating"),
            spark_sum("review_count").alias("total_reviews"),
            spark_round(spark_sum("price"), 2).alias("total_listed_price"),
        )
        .withColumn(
            "price_segment",
            when(col("avg_price_usd") > 200, "Premium")
            .when(col("avg_price_usd") > 50, "Mid-Range")
            .otherwise("Budget"),
        )
        .withColumn("updated_at", current_timestamp())
    )


@dlt.table(
    name="gold_order_product_enriched",
    comment="Sample cart line items joined to catalogue details; not audited sales",
)
def gold_order_product_enriched():
    orders = dlt.read("silver_orders").alias("o")
    products = dlt.read("silver_products").alias("p")
    users = dlt.read("silver_users").alias("u")
    return (
        orders.join(products, col("o.product_id") == col("p.product_id"), "left")
        .join(users, col("o.user_id") == col("u.user_id"), "left")
        .select(
            col("o.cart_id"),
            col("o.user_id"),
            col("u.city").alias("customer_city"),
            col("o.order_date"),
            col("o.product_id"),
            col("p.title").alias("product_name"),
            col("p.category"),
            col("p.price").alias("unit_price"),
            col("o.quantity"),
            spark_round(col("p.price") * col("o.quantity"), 2).alias("sample_cart_line_value"),
            current_timestamp().alias("updated_at"),
        )
    )


@dlt.table(
    name="gold_demand_features",
    comment="Category-level review-interest proxy features, not measured sales demand",
)
def gold_demand_features():
    features = (
        dlt.read("silver_products")
        .groupBy("category")
        .agg(
            count("product_id").alias("product_count"),
            spark_round(avg("price"), 2).alias("avg_price"),
            spark_round(avg("rating"), 2).alias("avg_rating"),
            spark_sum("review_count").alias("review_count_proxy"),
        )
        .withColumn("season_month", month(current_timestamp()))
        .withColumn(
            "season_encoded",
            when(col("season_month").isin(12, 1, 2), lit(0))
            .when(col("season_month").isin(3, 4, 5), lit(1))
            .when(col("season_month").isin(6, 7, 8), lit(2))
            .otherwise(lit(3)),
        )
    )
    max_reviews = features.select(spark_sum(lit(0)).alias("unused")).first()
    # Normalize review counts within the resulting category table.
    from pyspark.sql.window import Window
    window = Window.partitionBy()
    return (
        features
        .withColumn(
            "review_interest_score",
            when(
                spark_sum(col("review_count_proxy")).over(window) > 0,
                spark_round(
                    col("review_count_proxy")
                    / spark_sum(col("review_count_proxy")).over(window),
                    4,
                ),
            ).otherwise(lit(0.0)),
        )
        .withColumn("updated_at", current_timestamp())
    )
