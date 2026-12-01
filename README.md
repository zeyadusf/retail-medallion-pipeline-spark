# Retail Medallion Pipeline (Spark)

A data engineering project that simulates retail sales data and processes it with the **Medallion Architecture** (Bronze → Silver → Gold) using **PySpark 3.5.1**.

Each layer has one clear job. **Bronze** stores the data exactly as it arrived. **Silver** removes duplicates, types the columns, flags every data issue, and quarantines unusable rows. **Gold** computes business metrics, using only rows that are allowed to count as revenue.

---

## Architecture

```
generate_raw_data.py
        │
        ▼
data/raw/retail_sales_raw.csv              (raw CSV with intentional data issues)
        │   app/bronze.py
        ▼
data/bronze/retail_sales_bronze.parquet    (all columns as strings + source_file, ingested_at)
        │   app/silver.py
        ▼
data/silver/retail_sales_clean.parquet     (deduplicated, typed, flagged, *_raw columns,
                                            is_valid_for_revenue)
data/quarantine/retail_sales_unusable.parquet   (rows missing a key column, if any)
        │   app/gold.py
        ▼
data/gold/daily_sales_metrics.parquet
data/gold/product_category_performance.parquet
data/gold/city_revenue_metrics.parquet
```

---

## Project Structure

```
retail-medallion-pipeline-spark/
├── app/
│   ├── bronze.py               # Raw CSV → Bronze parquet
│   ├── silver.py               # Bronze → Silver (dedup, typing, flags, quarantine)
│   └── gold.py                 # Silver → Gold (revenue metrics)
├── tests/
│   └── test_pipeline.py        # end-to-end tests on a hand-checked dataset
├── data/                       # generated at runtime, not committed
├── generate_raw_data.py        # generates 1,000,000 CSV rows (seeded, unique transaction_id)
├── retail_sales_raw_eda.ipynb  # EDA on the raw data
├── docker-compose.yaml         # Spark master + 2 workers
├── pyproject.toml              # dependencies (managed by uv)
├── uv.lock
└── .python-version             # Python 3.11
```

---

## Requirements

| Tool | Version | Notes |
|---|---|---|
| Python | 3.11 | set in `.python-version` |
| uv | recent | manages the virtual environment and dependencies |
| Java | 17 (or 11) | required by Spark |
| Docker + Docker Compose | optional | to run the Spark cluster |

On Windows, run the project inside **WSL2 (Ubuntu)**. Spark writes files to disk, and native Windows needs `winutils`, which causes problems.

---

## Setup (Local)

```bash
git clone <repo-url>
cd retail-medallion-pipeline-spark

# install dependencies and create .venv
uv sync
```

Check Java:

```bash
java -version    # must be 11 or 17
```

---

## Running the Pipeline (Local)

Run the steps in order. Each step depends on the output of the previous one.

### 1. Generate the raw data

```bash
uv run python generate_raw_data.py
```

Writes `data/raw/retail_sales_raw.csv`. The generator uses a fixed seed (`42`), so the same run always produces the same file. Each row has a unique `transaction_id`. The file intentionally contains issues such as negative or zero quantities, unrealistic ages, negative prices, discounts above 100, shipping dates before order dates, and null values.

### 2. Bronze

```bash
uv run python app/bronze.py
```

- Reads the CSV with **every column as a string**. Nothing is cast or cleaned here, so no bad value is turned into null silently.
- Adds two metadata columns: `source_file` and `ingested_at`.
- Writes Parquet.

### 3. Silver

```bash
uv run python app/silver.py
```

The Silver layer follows these rules:

1. **Bronze is never modified.**
2. **Exact duplicates are removed.** Two rows are duplicates when all business columns are equal (metadata is ignored). One copy is kept and the count is reported.
3. **Every issue is flagged first**, before any value changes.
4. **Every changed or typed column keeps its original value** in a `<column>_raw` column.
5. **Rows missing a key column** (`transaction_id`, `order_date`, `customer_id`, `product_id`) go to quarantine. No other rows are deleted.
6. **`is_valid_for_revenue`** is `true` only when no money-blocking flag is set (see below).

| Flag | Condition | Blocks revenue? |
|---|---|---|
| `flag_ship_before_order` | `ship_date < order_date` | no |
| `flag_age_invalid` | age outside `18..100` | no |
| `flag_price_invalid` | `unit_price <= 0` | yes |
| `flag_price_missing` | `unit_price` is null | yes |
| `flag_discount_invalid` | discount outside `0..100` | yes |
| `flag_discount_missing` | `discount_pct` is null | yes |
| `flag_quantity_invalid` | `quantity <= 0` | yes |
| `flag_unusable` | a key column is null (row goes to quarantine) | yes |

**Cleaning rules:**

| Column | Rule |
|---|---|
| `order_date`, `ship_date`, `transaction_id`, `quantity`, `customer_age`, `unit_price`, `discount_pct` | cast to their real types (originals kept in `*_raw`) |
| `customer_age`, `unit_price`, `discount_pct` | flagged values are set to null |
| `quantity` | rows with `<= 0` are flagged but not nulled |
| `gender` | `M` / `MALE` → `Male`, `F` / `FEMALE` → `Female`, anything else → `Unknown` |
| `payment_type` | allowed values `Card`, `UPI`, `COD`, `Crypto`; anything else → `Unknown` |

**Checks:** the script verifies `silver_count + quarantine_count + duplicates_removed == bronze_count` and raises an `AssertionError` if they do not match.

### 4. Gold

```bash
uv run python app/gold.py
```

**Revenue policy:**

- Only rows with `order_status = 'Delivered'` count as revenue.
- `Cancelled` and `Returned` orders are excluded.
- Rows with `is_valid_for_revenue = false` are excluded.

Rows with an invalid age or a shipping-date problem still count, because they do not change the money.

**Formulas:**

- `total_amount = quantity × unit_price × (1 − discount_pct / 100)`, rounded to 2 decimals.
- `total_orders` and `order_count` use **distinct** `transaction_id`, not row count.
- `avg_order_value = total revenue / distinct orders`.

**Outputs:**

- **daily_sales_metrics**: revenue, distinct orders, and average order value per day.
- **product_category_performance**: revenue, units sold, and distinct orders per category.
- **city_revenue_metrics**: the same metrics per city and state.

---

## Tests

```bash
uv run pytest tests -q
```

`tests/test_pipeline.py` runs the three layers on a 10-row dataset. Each row has an expected result that was worked out by hand: duplicates removed, quarantine, flags, gender normalization, revenue eligibility, and the Gold totals. The test takes about one minute because it starts Spark.

---

## Running with Docker Compose (Spark Cluster)

`docker-compose.yaml` starts:

| Service | Host port | Role |
|---|---|---|
| `spark-master` | 7077 (RPC), 8080 (UI), 4040 (job UI) | cluster master |
| `spark-worker-1` | 8081 (UI) | worker, 1 core, 1g memory |
| `spark-worker-2` | 8090 (UI) | worker, 1 core, 1g memory |

`app/` and `data/` are mounted into the containers at `/opt/spark-app` and `/opt/spark-data`.

### 1. Start the cluster

```bash
docker compose up -d
```

Open `http://localhost:8080` and confirm both workers are registered.

### 2. Generate the raw data on the host (once)

```bash
uv run python generate_raw_data.py
```

### 3. Run the pipeline on the cluster

The scripts read the master URL from `SPARK_MASTER` and the data location from `DATA_DIR`. Inside the container, the data lives at `/opt/spark-data`.

```bash
docker exec -e SPARK_MASTER=spark://spark-master:7077 \
            -e DATA_DIR=/opt/spark-data \
            spark-master /opt/spark/bin/spark-submit /opt/spark-app/bronze.py

docker exec -e SPARK_MASTER=spark://spark-master:7077 \
            -e DATA_DIR=/opt/spark-data \
            spark-master /opt/spark/bin/spark-submit /opt/spark-app/silver.py

docker exec -e SPARK_MASTER=spark://spark-master:7077 \
            -e DATA_DIR=/opt/spark-data \
            spark-master /opt/spark/bin/spark-submit /opt/spark-app/gold.py
```

While a job runs, open `http://localhost:4040` for stages and tasks, and `http://localhost:8080` for applications.

### 4. Stop the cluster

```bash
docker compose down
```

---

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `SPARK_MASTER` | `local[*]` | set to `spark://spark-master:7077` for the cluster |
| `SHUFFLE_PARTITIONS` | `8` | number of partitions for shuffles and writes |
| `DATA_DIR` | `<project>/data` | data location; set to `/opt/spark-data` inside Docker |

---

## Tips

- **Partitions:** a rough rule is 2 to 3 partitions per core. The actual parallelism is limited by the cores available.
- **`repartition(N)`** performs a full shuffle. **`coalesce(N)`** reduces the number of files without a shuffle and is faster, but partitions may be unbalanced.
- **Java** must be 11 or 17. Java 21 can cause problems with Spark 3.5.1.
- **Warnings** such as `hostname resolves to a loopback address` and `Unable to load native-hadoop library` are normal and can be ignored.

---

## Troubleshooting

| Problem | Likely cause | Fix |
|---|---|---|
| `Raw file not found` / `Bronze data not found` | the step before has not run, or `DATA_DIR` is wrong | run the steps in order, and check `DATA_DIR` |
| `Did not find winutils.exe` on Windows | Spark writes files on native Windows | run the project inside WSL2 |
| Terminal hangs after an error with a `ShutdownHookManager` trace | the Spark session was not stopped | all scripts use `try/finally` with `spark.stop()` |
| `uv: command not found` | uv not installed, or `.venv` copied from Windows | install uv, delete `.venv`, and recreate it |

---

## Tech Stack

- **Python 3.11** and **uv** (package management)
- **PySpark 3.5.1**
- **Parquet** (Snappy compression) for all layers
- **pytest** for end-to-end tests
- **Docker Compose** for a Spark standalone cluster (1 master, 2 workers)
