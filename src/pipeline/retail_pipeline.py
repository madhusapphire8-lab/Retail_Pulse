from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "retail_pulse"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing/orders"


# ============================== BRONZE ==============================
# Raw events, exactly as they arrive. Auto Loader remembers which files it has read.
@dp.table(
    name="bronze_orders",
    comment="Raw order events as they arrive, loaded incrementally with Auto Loader.",
)
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(LANDING)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ============================== SILVER ==============================
# The quality rules. Every rule is a name and a SQL condition.
RULES = {
    "order_id_present":  "order_id IS NOT NULL",
    "customer_present":  "customer_id IS NOT NULL",
    "quantity_positive": "quantity > 0",
    "price_positive":    "unit_price > 0",
    "time_valid":        "order_ts IS NOT NULL",
}
ALL_RULES = " AND ".join(f"({rule})" for rule in RULES.values())

# Step 1 of Silver: give columns proper types and remove duplicate events.
# try_cast and try_to_timestamp return NULL for bad values instead of failing the pipeline.
@dp.temporary_view(name="orders_prepared")
def orders_prepared():
    return (
        spark.readStream.table("bronze_orders")
        .select(
            "order_id",
            "customer_id",
            "product_id",
            F.expr("try_cast(quantity AS INT)").alias("quantity"),
            F.expr("try_cast(unit_price AS DOUBLE)").alias("unit_price"),
            "payment_method",
            "city",
            "order_status",
            F.expr("try_to_timestamp(event_time)").alias("order_ts"),
            "_ingested_at",
        )
        .withWatermark("order_ts", "1 hour")
        .dropDuplicatesWithinWatermark(["order_id"])
    )

# Step 2 of Silver: keep only rows that pass every rule. Failed rows are dropped here
# and the counts show up in the pipeline's data quality tab.
@dp.table(
    name="silver_orders",
    comment="Clean, typed and de-duplicated orders that passed every quality rule.",
)
@dp.expect_all_or_drop(RULES)
def silver_orders():
    return (
        spark.readStream.table("orders_prepared")
        .withColumn("order_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("order_date", F.to_date("order_ts"))
    )

# Step 3 of Silver: keep the failed rows too, so nothing disappears silently.
@dp.table(
    name="silver_orders_quarantine",
    comment="Orders that failed at least one quality rule, kept for investigation.",
)
def silver_orders_quarantine():
    return (
        spark.readStream.table("orders_prepared")
        .where(F.expr(f"NOT coalesce({ALL_RULES}, false)"))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

# ============================== GOLD ==============================
# Small, business-ready tables. The dashboard reads only these.
@dp.materialized_view(name="gold_sales_per_minute", comment="Orders and revenue for every minute.")
def gold_sales_per_minute():
    return (
        spark.read.table("silver_orders")
        .groupBy(F.window("order_ts", "1 minute").alias("w"))
        .agg(F.count("*").alias("orders"), F.round(F.sum("order_amount"), 2).alias("revenue"))
        .select(
            F.from_utc_timestamp(F.col("w.start"), "Asia/Kolkata").alias("minute_ist"),
            "orders",
            "revenue",
        )
    )

@dp.materialized_view(name="gold_sales_by_category", comment="Revenue and units by product category.")
def gold_sales_by_category():
    products = spark.read.table(f"{CATALOG}.{SCHEMA}.dim_products")
    return (
        spark.read.table("silver_orders")
        .join(products, "product_id")
        .groupBy("category")
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").alias("units"),
            F.round(F.sum("order_amount"), 2).alias("revenue"),
        )
    )


@dp.materialized_view(name="gold_top_products", comment="Revenue and units for every product.")
def gold_top_products():
    products = spark.read.table(f"{CATALOG}.{SCHEMA}.dim_products")
    return (
        spark.read.table("silver_orders")
        .join(products, "product_id")
        .groupBy("product_name", "category")
        .agg(F.sum("quantity").alias("units"), F.round(F.sum("order_amount"), 2).alias("revenue"))
    )


@dp.materialized_view(name="gold_sales_by_city", comment="Orders, revenue and average order value by city.")
def gold_sales_by_city():
    return (
        spark.read.table("silver_orders")
        .groupBy("city")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.sum("order_amount"), 2).alias("revenue"),
            F.round(F.avg("order_amount"), 2).alias("avg_order_value"),
        )
    )


@dp.materialized_view(name="gold_sales_by_segment", comment="Revenue by customer segment.")
def gold_sales_by_segment():
    customers = spark.read.table(f"{CATALOG}.{SCHEMA}.dim_customers")
    return (
        spark.read.table("silver_orders")
        .join(customers, "customer_id")
        .groupBy("segment")
        .agg(F.count("*").alias("orders"), F.round(F.sum("order_amount"), 2).alias("revenue"))
    )


@dp.materialized_view(name="gold_data_quality", comment="How many orders passed and failed validation.")
def gold_data_quality():
    good = spark.read.table("silver_orders").agg(F.count("*").alias("valid_orders"))
    bad = spark.read.table("silver_orders_quarantine").agg(F.count("*").alias("rejected_orders"))
    return good.crossJoin(bad).withColumn(
        "rejection_rate_pct",
        F.expr("round(try_divide(rejected_orders * 100.0, valid_orders + rejected_orders), 2)"),
    )
