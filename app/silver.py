import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ------------------------------------
# Paths & Config
# ------------------------------------
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))

BRONZE_PATH = DATA_DIR / "bronze" / "retail_sales_bronze.parquet"
SILVER_PATH = DATA_DIR / "silver" / "retail_sales_clean.parquet"
QUARANTINE_PATH = DATA_DIR / "quarantine" / "retail_sales_unusable.parquet"

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
PARTITIONS = int(os.getenv("SHUFFLE_PARTITIONS", "8"))

# Metadata added by Bronze. Not part of the business content, so it is
# excluded when looking for duplicates (two loads of the same row are duplicates).
METADATA_COLS = {"source_file", "ingested_at"}

# Columns that decide whether a row can be used in money calculations.
# Age and shipping problems do not change revenue, so they are not in this list.
REVENUE_BLOCKING_FLAGS = [
    "flag_quantity_invalid",
    "flag_price_invalid",
    "flag_price_missing",
    "flag_discount_invalid",
    "flag_discount_missing",
    "flag_unusable",
]

if not BRONZE_PATH.exists():
    raise FileNotFoundError(f"Bronze data not found: {BRONZE_PATH}")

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
    #   - Exact duplicates are removed (one copy is kept), and counted.
    #   - Every issue gets a flag column first, before any value changes.
    #   - Every changed column keeps its original value in a *_raw column.
    #   - Rows missing a key column go to quarantine.
    #   - is_valid_for_revenue marks the rows Gold may use for money.
    #   - Checks: silver + quarantine + duplicates == bronze.
    # ---------------------------------------------------------------

    # 1. Read bronze (no changes)
    bronze = spark.read.parquet(str(BRONZE_PATH))
    bronze_count = bronze.count()
    print("1. Bronze rows:", f"{bronze_count:,}")

    # 2. Row id = hash of the business content (metadata excluded).
    #    Computed on the raw strings, so it is stable across runs.
    content_cols = [c for c in bronze.columns if c not in METADATA_COLS]
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in content_cols]
    df = bronze.withColumn("row_id", F.sha2(F.concat_ws("||", *parts), 256))

    # 3. Remove exact duplicates, keep one copy of each row
    deduped = df.dropDuplicates(["row_id"])
    deduped_count = deduped.count()
    duplicates_removed = bronze_count - deduped_count
    print("2. Exact duplicates removed:", f"{duplicates_removed:,}")

    # 4. Typing. Every typed column keeps its original string in *_raw.
    #    TARGET_TYPES is the single place where Silver types are defined.
    TARGET_TYPES = {
        "transaction_id": "int",
        "order_date": "date",
        "ship_date": "date",
        "customer_age": "int",
        "quantity": "int",
        "unit_price": "double",
        "discount_pct": "double",
    }
    df = deduped
    for col, dtype in TARGET_TYPES.items():
        df = df.withColumn(f"{col}_raw", F.col(col))
        df = df.withColumn(col, F.col(f"{col}_raw").cast(dtype))

    # Text columns that are normalized (not cast) keep their original value too.
    df = (
        df
        .withColumn("gender_raw", F.col("gender"))
        .withColumn("payment_type_raw", F.col("payment_type"))
    )

    # 5. Flags: mark every issue on the typed values. No values changed yet.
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

    # 6. Fixes. Invalid values become null (originals are in *_raw).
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

    # 7. Revenue eligibility: no money-blocking flag is set
    df = df.withColumn(
        "is_valid_for_revenue",
        ~F.greatest(*[F.col(f).cast("int") for f in REVENUE_BLOCKING_FLAGS]).cast("boolean"),
    )

    # 8. Split: unusable rows go to quarantine, the rest go to silver
    quarantine = df.filter(F.col("flag_unusable"))
    silver = df.filter(~F.col("flag_unusable"))

    # 9. Checks: no rows lost
    silver_count = silver.count()
    quarantine_count = quarantine.count()
    print("3. Silver rows:    ", f"{silver_count:,}")
    print("   Quarantine rows:", f"{quarantine_count:,}")
    assert silver_count + quarantine_count + duplicates_removed == bronze_count, \
        "Rows lost during processing"

    # 10. Write outputs
    SILVER_PATH.parent.mkdir(parents=True, exist_ok=True)
    silver.repartition(PARTITIONS).write.mode("overwrite").parquet(str(SILVER_PATH))
    print("4. Silver written to", SILVER_PATH)

    if quarantine_count > 0:
        QUARANTINE_PATH.parent.mkdir(parents=True, exist_ok=True)
        quarantine.write.mode("overwrite").parquet(str(QUARANTINE_PATH))
        print("   Quarantine written to", QUARANTINE_PATH)
    else:
        print("   No unusable rows, quarantine not written.")

finally:
    spark.stop()
