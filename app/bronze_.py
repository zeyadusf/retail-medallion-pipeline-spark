import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType,
    DoubleType, DateType
)

# ------------------------------------
# Paths (relative to project root)
# ------------------------------------
# الملف في app/bronze_.py، فالـ root هو الفولدر اللي فوقه
BASE_DIR = Path(__file__).resolve().parent.parent

RAW_PATH = BASE_DIR / "data" / "raw" / "retail_sales_raw.csv"
BRONZE_PATH = BASE_DIR / "data" / "bronze" / "retail_sales_bronze.parquet"

# نتأكد إن الملف موجود قبل ما Spark يبدأ
if not RAW_PATH.exists():
    raise FileNotFoundError(f"Raw file not found: {RAW_PATH}")

# ------------------------------------
# Create Spark Session (Connection)
# ------------------------------------
spark = (
    SparkSession.builder
    .appName("RetailSales_Raw_to_Bronze")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark version:", spark.version)

# ------------------------------------
# Define Explicit Schema
# ------------------------------------
bronze_schema = StructType([
    StructField("transaction_id", IntegerType(), True),
    StructField("order_date", DateType(), True),
    StructField("ship_date", DateType(), True),
    StructField("customer_id", StringType(), True),
    StructField("customer_age", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount_pct", DoubleType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("payment_type", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("ingestion_date", DateType(), True)
])

# ------------------------------------
# Read Raw CSV (NO CLEANING)
# ------------------------------------
bronze_df = (
    spark.read
    .option("header", "true")
    .schema(bronze_schema)
    .csv(str(RAW_PATH))
)

# ------------------------------------
# Basic Validation
# ------------------------------------
print("Record count:", bronze_df.count())
bronze_df.printSchema()

# ------------------------------------
# Write to Bronze Layer as Parquet
# ------------------------------------
BRONZE_PATH.parent.mkdir(parents=True, exist_ok=True)

(
    bronze_df
    .write
    .mode("overwrite")
    .parquet(str(BRONZE_PATH))
)

print("✅ Bronze layer created successfully")

# ------------------------------------
# Stop Session (Close Connection)
# ------------------------------------
spark.stop()