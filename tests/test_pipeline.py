"""
End-to-end test of the Bronze -> Silver -> Gold pipeline on a small, hand-made dataset.
Every row below has a known expected outcome, so the test checks the business rules,
not just that the scripts run.
"""
import os
import subprocess
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
APP_DIR = PROJECT_ROOT / "app"

HEADER = (
    "transaction_id,order_date,ship_date,customer_id,customer_age,gender,"
    "product_id,product_category,quantity,unit_price,discount_pct,city,state,"
    "payment_type,order_status,ingestion_date"
)

ROWS = [
    # 1. valid, Delivered -> revenue 2 * 100 = 200
    "1,2024-01-10,2024-01-12,CUST1,30,M,PROD1,Electronics,2,100.0,0,New York,NY,Card,Delivered,2024-06-01",
    # 2. valid, Cancelled -> excluded from revenue
    "2,2024-01-11,2024-01-13,CUST2,40,F,PROD2,Fashion,1,50.0,0,Chicago,IL,UPI,Cancelled,2024-06-01",
    # 3. valid, Returned -> excluded from revenue
    "3,2024-01-12,2024-01-14,CUST3,25,Male,PROD3,Sports,1,80.0,0,Dallas,TX,COD,Returned,2024-06-01",
    # 4. quantity 0 -> flagged, not valid for revenue
    "4,2024-01-13,2024-01-15,CUST4,35,M,PROD4,Grocery,0,20.0,0,Houston,TX,Card,Delivered,2024-06-01",
    # 5. unit_price missing -> flagged, not valid for revenue
    "5,2024-01-14,2024-01-16,CUST5,28,F,PROD5,Furniture,1,,0,Phoenix,AZ,UPI,Delivered,2024-06-01",
    # 6. age 150 -> age nulled, still valid for revenue -> revenue 1 * 50 = 50
    "6,2024-01-15,2024-01-17,CUST6,150,M,PROD6,Fashion,1,50.0,0,San Jose,CA,Card,Delivered,2024-06-01",
    # 7. exact duplicate of row 1 -> removed
    "1,2024-01-10,2024-01-12,CUST1,30,M,PROD1,Electronics,2,100.0,0,New York,NY,Card,Delivered,2024-06-01",
    # 8. customer_id missing -> quarantine
    "8,2024-01-16,2024-01-18,,22,F,PROD8,Sports,1,30.0,0,Dallas,TX,Card,Delivered,2024-06-01",
    # 9. ship before order -> flagged only, still valid for revenue -> revenue 1 * 10 = 10
    "9,2024-01-17,2024-01-10,CUST9,45,female,PROD9,Grocery,1,10.0,0,San Diego,CA,COD,Delivered,2024-06-01",
    # 10. valid Delivered, gender "F" -> revenue 1 * 60 = 60
    "10,2024-01-18,2024-01-19,CUST10,33,F,PROD10,Sports,1,60.0,0,Chicago,IL,Card,Delivered,2024-06-01",
]

# Expected results, worked out by hand from the rows above
EXPECTED_REVENUE = 200.0 + 50.0 + 10.0 + 60.0   # rows 1, 6, 9, 10
EXPECTED_ORDERS = 4                             # distinct transaction_ids in revenue set


def _run(script: str, data_dir: Path) -> None:
    env = {
        **os.environ,
        "DATA_DIR": str(data_dir),
        "SPARK_MASTER": "local[1]",
        "SHUFFLE_PARTITIONS": "2",
    }
    result = subprocess.run(
        [sys.executable, str(APP_DIR / script)],
        env=env, capture_output=True, text=True, timeout=600,
    )
    assert result.returncode == 0, f"{script} failed:\n{result.stdout}\n{result.stderr}"


@pytest.fixture(scope="module")
def pipeline_output(tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("data")
    raw_dir = data_dir / "raw"
    raw_dir.mkdir()
    (raw_dir / "retail_sales_raw.csv").write_text(HEADER + "\n" + "\n".join(ROWS) + "\n")

    _run("bronze.py", data_dir)
    _run("silver.py", data_dir)
    _run("gold.py", data_dir)
    return data_dir


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_bronze_keeps_everything_as_strings(pipeline_output, spark):
    bronze = spark.read.parquet(str(pipeline_output / "bronze" / "retail_sales_bronze.parquet"))
    assert bronze.count() == 10  # nothing removed in bronze
    assert all(dtype == "string" for name, dtype in bronze.dtypes
               if name not in ("ingested_at",))
    assert "source_file" in bronze.columns and "ingested_at" in bronze.columns


def test_silver_removes_duplicate_and_quarantines_unusable(pipeline_output, spark):
    silver = spark.read.parquet(str(pipeline_output / "silver" / "retail_sales_clean.parquet"))
    quarantine = spark.read.parquet(
        str(pipeline_output / "quarantine" / "retail_sales_unusable.parquet"))

    assert quarantine.count() == 1
    assert quarantine.first()["transaction_id"] == 8
    assert silver.count() == 8  # 10 bronze - 1 duplicate - 1 quarantine
    assert silver.filter(F.col("transaction_id") == 1).count() == 1


def test_silver_flags_and_revenue_eligibility(pipeline_output, spark):
    silver = spark.read.parquet(str(pipeline_output / "silver" / "retail_sales_clean.parquet"))
    rows = {r["transaction_id"]: r for r in silver.collect()}

    assert rows[4]["is_valid_for_revenue"] is False      # quantity 0
    assert rows[5]["is_valid_for_revenue"] is False      # price missing
    assert rows[6]["is_valid_for_revenue"] is True       # age issue does not block revenue
    assert rows[6]["customer_age"] is None               # invalid age nulled
    assert rows[6]["customer_age_raw"] == "150"          # original kept
    assert rows[9]["flag_ship_before_order"] is True
    assert rows[9]["is_valid_for_revenue"] is True
    assert rows[9]["gender"] == "Female"                 # "female" normalized
    assert rows[3]["gender"] == "Male"


def test_gold_revenue_only_delivered_and_valid(pipeline_output, spark):
    daily = spark.read.parquet(str(pipeline_output / "gold" / "daily_sales_metrics.parquet"))
    totals = daily.agg(
        F.sum("total_revenue").alias("rev"),
        F.sum("total_orders").alias("orders"),
    ).first()

    assert totals["rev"] == pytest.approx(EXPECTED_REVENUE)
    assert totals["orders"] == EXPECTED_ORDERS


def test_gold_city_and_category_agree_with_daily(pipeline_output, spark):
    city = spark.read.parquet(str(pipeline_output / "gold" / "city_revenue_metrics.parquet"))
    category = spark.read.parquet(
        str(pipeline_output / "gold" / "product_category_performance.parquet"))

    city_total = city.agg(F.sum("city_revenue")).first()[0]
    category_total = category.agg(F.sum("category_revenue")).first()[0]
    assert city_total == pytest.approx(EXPECTED_REVENUE)
    assert category_total == pytest.approx(EXPECTED_REVENUE)
