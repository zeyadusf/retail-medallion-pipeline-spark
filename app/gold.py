import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ------------------------------------
# Paths & Config
# ------------------------------------
BASE_DIR = Path(__file__).resolve().parent.parent

SILVER_PATH = BASE_DIR / "data" / "silver" / "retail_sales_clean.parquet"
GOLD_DIR = BASE_DIR / "data" / "gold"

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
PARTITIONS = int(os.getenv("SHUFFLE_PARTITIONS", "8"))

if not SILVER_PATH.exists():
    raise FileNotFoundError(f"Silver data not found: {SILVER_PATH}. شغّل sliver.py الأول")

# ------------------------------------
# Create Spark Session (Connection)
# ------------------------------------
spark = (
    SparkSession.builder
    .appName("RetailSales_Silver_to_Gold")
    .master(SPARK_MASTER)
    .config("spark.sql.shuffle.partitions", str(PARTITIONS))
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    # ------------------------------------
    # Read Silver Layer
    # ------------------------------------
    silver_df = spark.read.parquet(str(SILVER_PATH))

    # ------------------------------------
    # Derived Column: total_amount
    # ------------------------------------
    silver_df = silver_df.withColumn(
        "total_amount",
        F.round(
            F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100),
            2,
        ),
    )

    # ------------------------------------
    # 1️⃣ Daily Sales Metrics
    # ------------------------------------
    daily_sales_df = (
        silver_df
        .groupBy("order_date")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.count("transaction_id").alias("total_orders"),
            F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
        )
    )

    daily_sales_df.repartition(PARTITIONS).write.mode("overwrite").parquet(
        str(GOLD_DIR / "daily_sales_metrics.parquet")
    )
    print("1. Daily sales metrics written")

    # ------------------------------------
    # 2️⃣ Product Category Performance
    # ------------------------------------
    product_perf_df = (
        silver_df
        .groupBy("product_category")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("category_revenue"),
            F.sum("quantity").alias("total_units_sold"),
            F.count("transaction_id").alias("order_count"),
        )
    )

    product_perf_df.write.mode("overwrite").parquet(
        str(GOLD_DIR / "product_category_performance.parquet")
    )
    print("2. Product category performance written")

    # ------------------------------------
    # 3️⃣ City-Level Revenue Metrics
    # ------------------------------------
    city_revenue_df = (
        silver_df
        .groupBy("city", "state")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("city_revenue"),
            F.count("transaction_id").alias("order_count"),
            F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
        )
    )

    city_revenue_df.write.mode("overwrite").parquet(
        str(GOLD_DIR / "city_revenue_metrics.parquet")
    )
    print("3. City revenue metrics written")

    print("✅ Gold layer created successfully")

finally:
    spark.stop()