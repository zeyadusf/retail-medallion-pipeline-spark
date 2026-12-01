import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ------------------------------------
# Paths & Config
# ------------------------------------
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))

SILVER_PATH = DATA_DIR / "silver" / "retail_sales_clean.parquet"
GOLD_DIR = DATA_DIR / "gold"

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
PARTITIONS = int(os.getenv("SHUFFLE_PARTITIONS", "8"))

# Revenue policy (decided with the project owner):
#   - Only Delivered orders count as revenue.
#   - Cancelled and Returned orders are excluded.
#   - Rows with a money-blocking data issue are excluded (is_valid_for_revenue).
REVENUE_STATUS = "Delivered"

if not SILVER_PATH.exists():
    raise FileNotFoundError(f"Silver data not found: {SILVER_PATH}. Run silver.py first.")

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
    # Read Silver Layer and keep only rows allowed for revenue
    # ------------------------------------
    silver_df = spark.read.parquet(str(SILVER_PATH))

    revenue_df = silver_df.filter(
        (F.col("is_valid_for_revenue")) & (F.col("order_status") == REVENUE_STATUS)
    )

    # ------------------------------------
    # Derived Column: total_amount
    # ------------------------------------
    revenue_df = revenue_df.withColumn(
        "total_amount",
        F.round(
            F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100),
            2,
        ),
    )

    # ------------------------------------
    # 1. Daily Sales Metrics
    # ------------------------------------
    daily_sales_df = (
        revenue_df
        .groupBy("order_date")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.countDistinct("transaction_id").alias("total_orders"),
            F.round(F.sum("total_amount") / F.countDistinct("transaction_id"), 2)
             .alias("avg_order_value"),
        )
    )

    daily_sales_df.repartition(PARTITIONS).write.mode("overwrite").parquet(
        str(GOLD_DIR / "daily_sales_metrics.parquet")
    )
    print("1. Daily sales metrics written")

    # ------------------------------------
    # 2. Product Category Performance
    # ------------------------------------
    product_perf_df = (
        revenue_df
        .groupBy("product_category")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("category_revenue"),
            F.sum("quantity").alias("total_units_sold"),
            F.countDistinct("transaction_id").alias("order_count"),
        )
    )

    product_perf_df.write.mode("overwrite").parquet(
        str(GOLD_DIR / "product_category_performance.parquet")
    )
    print("2. Product category performance written")

    # ------------------------------------
    # 3. City-Level Revenue Metrics
    # ------------------------------------
    city_revenue_df = (
        revenue_df
        .groupBy("city", "state")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("city_revenue"),
            F.countDistinct("transaction_id").alias("order_count"),
            F.round(F.sum("total_amount") / F.countDistinct("transaction_id"), 2)
             .alias("avg_order_value"),
        )
    )

    city_revenue_df.write.mode("overwrite").parquet(
        str(GOLD_DIR / "city_revenue_metrics.parquet")
    )
    print("3. City revenue metrics written")

    print("✅ Gold layer created successfully")

finally:
    spark.stop()
