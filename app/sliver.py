import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ------------------------------------
# Paths & Config
# ------------------------------------
BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_PATH = BASE_DIR / "data" / "bronze" / "retail_sales_bronze.parquet"
SILVER_PATH = BASE_DIR / "data" / "silver" / "retail_sales_clean.parquet"
QUARANTINE_PATH = BASE_DIR / "data" / "quarantine" / "retail_sales_unusable.parquet"

EXPECTED_ROWS = 1_000_000

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
PARTITIONS = int(os.getenv("SHUFFLE_PARTITIONS", "8"))

if not BRONZE_PATH.exists():
    raise FileNotFoundError(f"Bronze data not found: {BRONZE_PATH}. ")

# Counts from the EDA notebook, used to verify this pipeline
# EDA_COUNTS = {
#     "flag_quantity_invalid": 666915,
#     "flag_age_invalid": 498802,
#     "flag_price_invalid": 333912,
#     "flag_discount_invalid": 184259,
#     "flag_ship_before_order": 214823,
#     "flag_price_missing": 332776,
#     "flag_discount_missing": 333937,
# }

# ------------------------------------
# Create Spark Session (Connection)
# ------------------------------------
spark = (
    SparkSession.builder
    .appName("RetailSales_Bronze_to_Silver")
    .master(SPARK_MASTER)
    .config("spark.sql.shuffle.partitions", str(PARTITIONS))
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    # ---------------------------------------------------------------
    # Rules:
    #   - Bronze is never modified.
    #   - Every issue gets a flag column first, before any value changes.
    #   - Every changed column keeps its original value in a *_raw column.
    #   - Rows missing a key column go to quarantine. Nothing else is deleted.
    # ---------------------------------------------------------------

    # 1. Read bronze (no changes)
    bronze = spark.read.parquet(str(BRONZE_PATH))
    bronze_count = bronze.count()
    print("1. Bronze rows:", f"{bronze_count:,}", "| expected:", f"{EXPECTED_ROWS:,}")

    # 2. Convert date strings to real dates
    df = (
        bronze
        .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
        .withColumn("ship_date", F.to_date("ship_date", "yyyy-MM-dd"))
    )

    # 3. Add row_id (hash of all columns) and count exact duplicates.
    #    Nothing is removed here.
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in df.columns]
    df = df.withColumn("row_id", F.sha2(F.concat_ws("||", *parts), 256))

    unique_ids = df.select("row_id").distinct().count()
    print("3. Exact duplicate rows:", f"{bronze_count - unique_ids:,}")

    # 4. Flags: mark every issue on the raw values. No values changed yet.
    df = (
        df
        .withColumn("flag_ship_before_order",
            F.coalesce(F.col("ship_date") < F.col("order_date"), F.lit(False)))
        .withColumn("flag_age_invalid",
            F.coalesce(~F.col("customer_age").between(18, 100), F.lit(False)))
        .withColumn("flag_price_invalid",
            F.coalesce(F.col("unit_price") <= 0, F.lit(False)))
        .withColumn("flag_discount_invalid",
            F.coalesce((F.col("discount_pct") < 0) | (F.col("discount_pct") > 100), F.lit(False)))
        .withColumn("flag_quantity_invalid",
            F.coalesce(F.col("quantity") <= 0, F.lit(False)))
        .withColumn("flag_price_missing", F.col("unit_price").isNull())
        .withColumn("flag_discount_missing", F.col("discount_pct").isNull())
        .withColumn("flag_unusable",
            F.col("transaction_id").isNull() | F.col("order_date").isNull()
            | F.col("customer_id").isNull() | F.col("product_id").isNull())
    )

    # Flags are reused below, so keep them in memory
    df = df.cache()

    # 5. Fixes. Original values are copied to *_raw first.
    for c in ["customer_age", "unit_price", "discount_pct", "gender", "payment_type"]:
        df = df.withColumn(f"{c}_raw", F.col(c))

    gender_clean = F.upper(F.trim(F.col("gender_raw")))

    df = (
        df
        .withColumn("customer_age",
            F.when(F.col("flag_age_invalid"), F.lit(None)).otherwise(F.col("customer_age")))
        .withColumn("unit_price",
            F.when(F.col("flag_price_invalid"), F.lit(None)).otherwise(F.col("unit_price")))
        .withColumn("discount_pct",
            F.when(F.col("flag_discount_invalid"), F.lit(None)).otherwise(F.col("discount_pct")))
        .withColumn("gender",
            F.when(gender_clean.isin("M", "MALE"), F.lit("Male"))
             .when(gender_clean.isin("F", "FEMALE"), F.lit("Female"))
             .otherwise(F.lit("Unknown")))
        .withColumn("payment_type",
            F.when(F.col("payment_type_raw").isin("Card", "UPI", "COD", "Crypto"),
                   F.col("payment_type_raw"))
             .otherwise(F.lit("Unknown")))
    )

    # 6. Split: unusable rows go to quarantine, the rest go to silver
    quarantine = df.filter(F.col("flag_unusable"))
    silver = df.filter(~F.col("flag_unusable"))

    # 7. Checks: no rows lost
    silver_count = silver.count()
    quarantine_count = quarantine.count()
    print("7. Silver rows:    ", f"{silver_count:,}")
    print("   Quarantine rows:", f"{quarantine_count:,}")
    assert silver_count + quarantine_count == bronze_count, "Rows lost during processing"

    # print("   Flag counts vs EDA:")
    # for name, expected in EDA_COUNTS.items():
    #     got = df.filter(F.col(name)).count()
    #     status = "OK" if got == expected else "MISMATCH"
    #     print(f"   {name:24s} EDA={expected:>9,}  pipeline={got:>9,}  {status}")

    # 8. Write outputs
    SILVER_PATH.parent.mkdir(parents=True, exist_ok=True)
    silver.repartition(PARTITIONS).write.mode("overwrite").parquet(str(SILVER_PATH))
    print("8. Silver written to", SILVER_PATH)

    if quarantine_count > 0:
        QUARANTINE_PATH.parent.mkdir(parents=True, exist_ok=True)
        quarantine.write.mode("overwrite").parquet(str(QUARANTINE_PATH))
        print("   Quarantine written to", QUARANTINE_PATH)
    else:
        print("   No unusable rows, quarantine not written.")

    df.unpersist()

finally:
    spark.stop()