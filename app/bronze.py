import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ------------------------------------
# Paths & Config
# ------------------------------------
# Inside Docker the app lives in /opt/spark-app, so "../data" would point to /opt/data.
# DATA_DIR overrides the default and is required in Docker (set to /opt/spark-data).
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))

RAW_PATH = DATA_DIR / "raw" / "retail_sales_raw.csv"
BRONZE_PATH = DATA_DIR / "bronze" / "retail_sales_bronze.parquet"

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
PARTITIONS = int(os.getenv("SHUFFLE_PARTITIONS", "8"))

if not RAW_PATH.exists():
    raise FileNotFoundError(f"Raw file not found: {RAW_PATH}")

# ------------------------------------
# Create Spark Session (Connection)
# ------------------------------------
spark = (
    SparkSession.builder
    .appName("RetailSales_Raw_to_Bronze")
    .master(SPARK_MASTER)
    .config("spark.sql.shuffle.partitions", str(PARTITIONS))
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    print("Spark version:", spark.version, "| master:", SPARK_MASTER)

    # ------------------------------------
    # Read Raw CSV as strings (NO type casting, NO cleaning)
    # Bronze keeps values exactly as they arrived. Typing happens in Silver,
    # so a bad value is never silently turned into null here.
    # ------------------------------------
    raw_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(str(RAW_PATH))
    )

    # ------------------------------------
    # Ingestion metadata
    # ------------------------------------
    bronze_df = (
        raw_df
        .withColumn("source_file", F.input_file_name())
        .withColumn("ingested_at", F.current_timestamp())
    )

    # ------------------------------------
    # Write to Bronze Layer as Parquet
    # ------------------------------------
    BRONZE_PATH.parent.mkdir(parents=True, exist_ok=True)

    (
        bronze_df
        .repartition(PARTITIONS)
        .write
        .mode("overwrite")
        .parquet(str(BRONZE_PATH))
    )

    print("Record count:", spark.read.parquet(str(BRONZE_PATH)).count())
    print("✅ Bronze layer created successfully:", BRONZE_PATH)

finally:
    spark.stop()
