# Big Data Engineering — Final Project, Part I
## Batch Processing Pipeline with Apache Spark on AWS EMR

**ITESO — Procesamiento de Datos Masivos**

| Team member | Student ID |
|---|---|
| Ximena Gonzales Guerra | 746199 |
| Renata Caballero Velazquez | 741036 |

Repository: `https://github.com/Xixigv/ProyectoDM`

---

## 1. Dataset

### 1.1 Source and Generation

To meet the **30 GB minimum** requirement while designing a schema that directly supports Part II's Kafka streaming pipeline, we implemented a synthetic data generator using Python and `Faker` (`es_MX` locale):

- **Generator script:** [`generate_dataset.py`](https://github.com/Xixigv/ProyectoDM/blob/main/generate_dataset.py)
- **Design for Part II reuse:** Each record is serialized as a self-contained JSON object (JSON Lines format, `.jsonl`), allowing Part II's Kafka producer to emit the exact same event shape one message at a time.
- **Intentional data-quality anomalies:** The generator injects ~0.5% duplicate `order_id`s, ~0.5% negative `unit_price` values, ~2% null `city` values, ~5% untrimmed whitespace in `city`, ~3% null `customer_age`, and ~4% null `customer_rating` to validate the Spark cleaning stage.

### 1.2 Data Model Type and Justification

The dataset follows a **hybrid semi-structured event + relational dimension model**:

1. **Orders Event Fact Dataset (`orders_part_*.jsonl`):** Semi-structured JSON Lines records representing quick-commerce order events. JSONL is natively splittable across Spark executors, self-describing, and maps 1:1 to JSON payloads in Kafka (Part II).
2. **Stores Dimension Table (`stores_catalog.csv`):** Structured relational catalog of 1,000 stores (`STR-0001` through `STR-1000`) linked via `store_id` to enable a distributed join in Spark.

### 1.3 Complete Data Schema

#### Fact Dataset — `orders` (JSON Lines)

| Field | Spark DataType | Description |
|---|---|---|
| `order_id` | `StringType` | Unique UUID v4 order identifier (~0.5% intentional duplicates) |
| `event_timestamp` | `StringType` | ISO-8601 UTC event timestamp |
| `customer_id` | `StringType` | Customer identifier (`CUST-000001`…`CUST-020000`) |
| `customer_name` | `StringType` | Synthetic customer full name (Faker) |
| `customer_email` | `StringType` | Synthetic customer email (Faker) |
| `customer_age` | `IntegerType` | Customer age between 18 and 75 (~3% nulls) |
| `store_id` | `StringType` | Foreign key to `stores_catalog.csv` (`STR-0001`…`STR-1000`) |
| `city` | `StringType` | Delivery city (~2% nulls, ~5% extra whitespace) |
| `country_region` | `StringType` | Macro-region: `North`, `South`, `Center`, `West`, `East` |
| `product_category` | `StringType` | `Electronics`, `Groceries`, `Pharmacy`, `Fashion`, `Home`, `Beauty` |
| `payment_method` | `StringType` | `Credit Card`, `Debit Card`, `Cash`, `Digital Wallet` |
| `items_count` | `IntegerType` | Number of items in the order (1–12) |
| `unit_price` | `DoubleType` | Unit price in MXN (5.0–850.0; ~0.5% negative for cleaning) |
| `discount_pct` | `DoubleType` | Applied discount percentage (`0.0`, `5.0`, `10.0`, `15.0`, `20.0`) |
| `delivery_time_min` | `DoubleType` | Delivery duration in minutes (8.0–75.0) |
| `distance_km` | `DoubleType` | Delivery distance in kilometers (0.5–25.0) |
| `customer_rating` | `DoubleType` | Customer satisfaction rating from 1.0 to 5.0 (~4% nulls) |
| `order_status` | `StringType` | `DELIVERED`, `RETURNED`, or `CANCELLED` |
| `notes` | `StringType` | Synthetic order delivery notes (Faker) |

#### Dimension Dataset — `stores_catalog.csv`

| Field | Spark DataType | Description |
|---|---|---|
| `store_id` | `StringType` | Primary key (`STR-0001`…`STR-1000`) |
| `store_name` | `StringType` | Synthetic merchant name (Faker) |
| `store_tier` | `StringType` | Merchant tier: `Premium`, `Standard`, or `Express` |
| `commission_rate` | `DoubleType` | Platform commission rate (`0.06`–`0.18`) |
| `manager_name` | `StringType` | Store manager name (Faker) |
| `opened_year` | `IntegerType` | Store opening year (2015–2025) |

### 1.4 Dataset Size, Record Count, and S3 Storage

- **Total raw size:** **31.00 GB** (exceeds the 30 GB minimum), split across **62 JSONL part files** (`orders_part_0000.jsonl` to `orders_part_0061.jsonl`, ~512 MB each) plus `stores_catalog.csv`.
- **Estimated record count:** **~53.5 million order records** (~862,500 records per 0.50 GB file) and **1,000 store records**.
- **Pre-ingestion S3 paths:**
  - Orders: `s3://pdm-proyecto-ximena-2026/raw/orders/`
  - Stores catalog: `s3://pdm-proyecto-ximena-2026/raw/stores_catalog.csv`

---

## 2. Transformations & Actions

### 2.1 Pipeline Processing Logic

The processing pipeline is implemented in `etl_orders_emr.py` using `SparkUtils.generate_schema` from `spark_utils_emr.py` for explicit schema enforcement (avoiding an expensive schema-inference pass over 31 GB). All transformations in this stage remain **lazy**—no write or persistence actions are triggered until Section 3:

1. **Data cleaning:** Deduplicates orders by `order_id` (`dropDuplicates`), trims whitespace on `city`, imputes missing values (`city = "Unknown"`, `customer_rating = 3.0`, `customer_age = 30`), and filters out invalid records with `unit_price <= 0` or `items_count <= 0`.
2. **Column derivation:** Parses `event_timestamp` into `event_ts`, `order_date`, and `order_month`; computes `gross_amount` (`items_count * unit_price`) and `net_amount` (after `discount_pct`); and categorizes `delivery_sla` (`FAST` < 20 min, `ON_TIME` ≤ 40 min, `LATE` > 40 min) and `age_group` (`YOUNG`, `ADULT`, `SENIOR`).
3. **Joins:** Performs a `broadcast()` left join with `stores_catalog.csv` on `store_id` to enrich every order with `store_name`, `store_tier`, and `commission_rate`, and derives `platform_fee`.
4. **Filtering and sorting:** Excludes `CANCELLED` orders and sorts records within each partition (`sortWithinPartitions`) by `order_date` and `net_amount` descending.
5. **Aggregations:** Computes window aggregations (`region_cat_avg_ticket`, `region_cat_order_count` partitioned by `country_region` and `product_category`) as well as a `groupBy` summary DataFrame (`summary_df`) with `total_orders`, `total_revenue`, `total_platform_fees`, `avg_delivery_min`, and `avg_rating`.

### 2.2 EMR Step Configuration and `spark-submit` Command

The job was submitted to an **AWS EMR** cluster (1 Primary + 1 Core `m5.xlarge` node) as a **Spark application** Step:

- **Deploy mode:** `Cluster`
- **Application location:** `s3://pdm-proyecto-ximena-2026/src/etl_orders_emr.py`
- **Spark-submit options:** `--py-files s3://pdm-proyecto-ximena-2026/src/spark_utils_emr.py`
- **Arguments:**
  ```text
  s3://pdm-proyecto-ximena-2026/raw/orders/ s3://pdm-proyecto-ximena-2026/raw/stores_catalog.csv s3://pdm-proyecto-ximena-2026/output/orders_parquet/
  ```

Equivalent CLI command:

```bash
spark-submit \
  --deploy-mode cluster \
  --py-files s3://pdm-proyecto-ximena-2026/src/spark_utils_emr.py \
  s3://pdm-proyecto-ximena-2026/src/etl_orders_emr.py \
  s3://pdm-proyecto-ximena-2026/raw/orders/ \
  s3://pdm-proyecto-ximena-2026/raw/stores_catalog.csv \
  s3://pdm-proyecto-ximena-2026/output/orders_parquet/
```

### 2.3 Source Code

#### `spark_utils_emr.py`

```python
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


class SparkUtils:
    types_dict = {
        "StringType": StringType(),
        "IntegerType": IntegerType(),
        "LongType": LongType(),
        "DoubleType": DoubleType(),
        "FloatType": FloatType(),
        "BooleanType": BooleanType(),
        "DateType": DateType(),
        "TimestampType": TimestampType(),
    }

    @staticmethod
    def generate_schema(columns_info) -> StructType:
        return StructType([
            StructField(name, SparkUtils.types_dict[type_str], True)
            for name, type_str in columns_info
        ])
```

#### `etl_orders_emr.py`

```python
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    avg,
    broadcast,
    col,
    count,
    date_format,
    round as sround,
    sum as ssum,
    to_date,
    to_timestamp,
    trim,
    when,
)

from spark_utils_emr import SparkUtils

DEFAULT_ORDERS_PATH = "s3://<tu-bucket>/raw/orders/"
DEFAULT_STORES_PATH = "s3://<tu-bucket>/raw/stores_catalog.csv"
DEFAULT_OUTPUT_PATH = "s3://<tu-bucket>/output/orders_parquet/"


def build_spark_session(app_name: str = "final-project-part1-batch-etl") -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    orders_path = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_ORDERS_PATH
    stores_path = sys.argv[2] if len(sys.argv) > 2 else DEFAULT_STORES_PATH
    output_path = sys.argv[3] if len(sys.argv) > 3 else DEFAULT_OUTPUT_PATH
    if not output_path.endswith("/"):
        output_path += "/"

    spark = build_spark_session()

    orders_schema = SparkUtils.generate_schema([
        ("order_id", "StringType"),
        ("event_timestamp", "StringType"),
        ("customer_id", "StringType"),
        ("customer_name", "StringType"),
        ("customer_email", "StringType"),
        ("customer_age", "IntegerType"),
        ("store_id", "StringType"),
        ("city", "StringType"),
        ("country_region", "StringType"),
        ("product_category", "StringType"),
        ("payment_method", "StringType"),
        ("items_count", "IntegerType"),
        ("unit_price", "DoubleType"),
        ("discount_pct", "DoubleType"),
        ("delivery_time_min", "DoubleType"),
        ("distance_km", "DoubleType"),
        ("customer_rating", "DoubleType"),
        ("order_status", "StringType"),
        ("notes", "StringType"),
    ])

    stores_schema = SparkUtils.generate_schema([
        ("store_id", "StringType"),
        ("store_name", "StringType"),
        ("store_tier", "StringType"),
        ("commission_rate", "DoubleType"),
        ("manager_name", "StringType"),
        ("opened_year", "IntegerType"),
    ])

    raw_orders_df = (
        spark.read
        .schema(orders_schema)
        .option("mode", "PERMISSIVE")
        .json(orders_path)
    )

    stores_df = (
        spark.read
        .schema(stores_schema)
        .option("header", "true")
        .csv(stores_path)
    )

    # Lazy Transformations (no write actions here)
    clean_orders_df = (
        raw_orders_df
        .dropDuplicates(["order_id"])
        .withColumn("city", trim(col("city")))
        .fillna({
            "city": "Unknown",
            "customer_rating": 3.0,
            "customer_age": 30,
        })
        .filter((col("unit_price") > 0) & (col("items_count") > 0))
    )

    derived_df = (
        clean_orders_df
        .withColumn("event_ts", to_timestamp(col("event_timestamp")))
        .withColumn("order_date", to_date(col("event_ts")))
        .withColumn("order_month", date_format(col("event_ts"), "yyyy-MM"))
        .withColumn("gross_amount", sround(col("items_count") * col("unit_price"), 2))
        .withColumn(
            "net_amount",
            sround(col("gross_amount") * (1.0 - col("discount_pct") / 100.0), 2),
        )
        .withColumn(
            "delivery_sla",
            when(col("delivery_time_min") < 20.0, "FAST")
            .when(col("delivery_time_min") <= 40.0, "ON_TIME")
            .otherwise("LATE"),
        )
        .withColumn(
            "age_group",
            when(col("customer_age") < 25, "YOUNG")
            .when(col("customer_age") <= 50, "ADULT")
            .otherwise("SENIOR"),
        )
    )

    joined_df = (
        derived_df
        .join(broadcast(stores_df), on="store_id", how="left")
        .withColumn(
            "platform_fee",
            sround(col("net_amount") * col("commission_rate"), 2),
        )
    )

    filtered_df = (
        joined_df
        .filter(col("order_status") != "CANCELLED")
        .sortWithinPartitions(col("order_date").desc(), col("net_amount").desc())
    )

    region_cat_window = Window.partitionBy("country_region", "product_category")
    final_enriched_df = (
        filtered_df
        .withColumn(
            "region_cat_avg_ticket",
            sround(avg("net_amount").over(region_cat_window), 2),
        )
        .withColumn(
            "region_cat_order_count",
            count("order_id").over(region_cat_window),
        )
    )

    summary_df = (
        filtered_df
        .groupBy("country_region", "product_category", "store_tier", "order_month")
        .agg(
            count("order_id").alias("total_orders"),
            sround(ssum("net_amount"), 2).alias("total_revenue"),
            sround(ssum("platform_fee"), 2).alias("total_platform_fees"),
            sround(avg("delivery_time_min"), 2).alias("avg_delivery_min"),
            sround(avg("customer_rating"), 2).alias("avg_rating"),
        )
        .orderBy(col("country_region"), col("total_revenue").desc())
    )

    # Section 3: Data Persistence
    (
        final_enriched_df
        .write
        .mode("overwrite")
        .partitionBy("country_region")
        .parquet(f"{output_path}orders_enriched/")
    )

    (
        summary_df
        .write
        .mode("overwrite")
        .partitionBy("country_region")
        .parquet(f"{output_path}summary_by_region/")
    )

    spark.stop()


if __name__ == "__main__":
    main()
```

### 2.4 EMR Step and Spark UI Evidence

*Figure 2.1 — AWS EMR Step `etl-orders-part1` (`s-10185982ZGSSZE8TPAHN`) in `Completed` status.*

![EMR Step Completed](img/emr_step.png)

*Figure 2.2 — Spark UI showing application uptime (19 min) and 10 completed jobs.*

![Spark UI Completed Jobs](img/spark_ui_jobs.jpg)

*Figure 2.3 — Spark UI completed jobs (0–9) with stage and task metrics (e.g., 250/250 and 500/500 succeeded tasks).*

![Spark UI Task Metrics](img/spark_ui_tasks.jpg)

*Figure 2.4 — Spark UI Event Timeline showing executors and completed jobs.*

![Spark UI Event Timeline](img/spark_ui_timeline.png)

---

## 3. Data Persistence

The transformed DataFrames are persisted to Amazon S3 in **Apache Parquet** format, partitioned by `country_region`:

```python
final_enriched_df.write.mode("overwrite").partitionBy("country_region").parquet(
    "s3://pdm-proyecto-ximena-2026/output/orders_parquet/orders_enriched/"
)

summary_df.write.mode("overwrite").partitionBy("country_region").parquet(
    "s3://pdm-proyecto-ximena-2026/output/orders_parquet/summary_by_region/"
)
```

### Justification of Storage Format and Partitioning Strategy

- **Why Parquet:** Parquet is a columnar binary storage format that provides high compression ratios (Snappy by default in Spark), preserves the explicit schema metadata, and enables **column pruning** and **predicate pushdown**. Analytical queries that read only a subset of columns (such as `net_amount` and `product_category`) skip reading the remaining columns from S3, significantly reducing I/O and cost.
- **Why partition by `country_region`:** `country_region` has low, balanced cardinality (5 values: `North`, `South`, `Center`, `West`, `East`). Partitioning by this column avoids the small-files problem that high-cardinality keys (like `order_id` or `order_date`) would cause, while enabling **partition pruning** whenever downstream analytics filter by region.
- **S3 Output Paths & Permissions:**
  - Enriched orders: `s3://pdm-proyecto-ximena-2026/output/orders_parquet/orders_enriched/`
  - Regional summary: `s3://pdm-proyecto-ximena-2026/output/orders_parquet/summary_by_region/`
  - The EMR cluster's EC2 instance profile (`EMR_EC2_DefaultRole` / `LabInstanceProfile`) has S3 read/write permissions (`s3:GetObject`, `s3:PutObject`, `s3:ListBucket`), allowing Spark executors to write Parquet part files directly to S3.

---

## 4. Results

*Figure 4.1 — Amazon S3 Console showing the output prefix with `country_region=.../` partition directories.*

![S3 Partition Folders](img/s3_partitions.png)

*Figure 4.2 — Amazon S3 Console inside a partition folder showing the generated `.parquet` part files.*

![S3 Parquet Files](img/s3_parquet_files.png)
