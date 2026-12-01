# Big Data Engineering — Final Project

**ITESO — Procesamiento de Datos Masivos**

| Team member | Student ID |
|---|---|
| Ximena Gonzales Guerra | 746199 |
| Renata Caballero Velazquez | 741036 |

Repository: https://github.com/Xixigv/ProyectoDM · Part II code: [Pull Request #1](https://github.com/Xixigv/ProyectoDM/pull/1)

## Contents

- [Part I — Batch Processing Pipeline with Apache Spark on AWS EMR](#part-i--batch-processing-pipeline-with-apache-spark-on-aws-emr)
  - [I.1. Dataset](#i1-dataset)
  - [I.2. Transformations & Actions](#i2-transformations--actions)
  - [I.3. Data Persistence](#i3-data-persistence)
  - [I.4. Results](#i4-results)
- [Part II — Structured Streaming with PySpark, Kafka and MongoDB](#part-ii--structured-streaming-with-pyspark-kafka-and-mongodb)
  - [II.1. Introduction](#ii1-introduction)
  - [II.2. Producer Application](#ii2-producer-application)
  - [II.3. Consumer Application](#ii3-consumer-application)
  - [II.4. Data Persistence (MongoDB)](#ii4-data-persistence-mongodb)
  - [II.5. Presentation (live demo agenda)](#ii5-presentation-live-demo-agenda)

---

## Part I — Batch Processing Pipeline with Apache Spark on AWS EMR

### I.1. Dataset

#### I.1.1 Source and Generation

To meet the **30 GB minimum** requirement while designing a schema that directly supports Part II's Kafka streaming pipeline, we implemented a synthetic data generator using Python and `Faker` (`es_MX` locale):

- **Generator script:** [`generate_dataset.py`](https://github.com/Xixigv/ProyectoDM/blob/main/generate_dataset.py)
- **Design for Part II reuse:** Each record is serialized as a self-contained JSON object (JSON Lines format, `.jsonl`), allowing Part II's Kafka producer to emit the exact same event shape one message at a time.
- **Intentional data-quality anomalies:** The generator injects ~0.5% duplicate `order_id`s, ~0.5% negative `unit_price` values, ~2% null `city` values, ~5% untrimmed whitespace in `city`, ~3% null `customer_age`, and ~4% null `customer_rating` to validate the Spark cleaning stage.

#### I.1.2 Data Model Type and Justification

The dataset follows a **hybrid semi-structured event + relational dimension model**:

1. **Orders Event Fact Dataset (`orders_part_*.jsonl`):** Semi-structured JSON Lines records representing quick-commerce order events. JSONL is natively splittable across Spark executors, self-describing, and maps 1:1 to JSON payloads in Kafka (Part II).
2. **Stores Dimension Table (`stores_catalog.csv`):** Structured relational catalog of 1,000 stores (`STR-0001` through `STR-1000`) linked via `store_id` to enable a distributed join in Spark.

#### I.1.3 Complete Data Schema

##### Fact Dataset — `orders` (JSON Lines)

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

##### Dimension Dataset — `stores_catalog.csv`

| Field | Spark DataType | Description |
|---|---|---|
| `store_id` | `StringType` | Primary key (`STR-0001`…`STR-1000`) |
| `store_name` | `StringType` | Synthetic merchant name (Faker) |
| `store_tier` | `StringType` | Merchant tier: `Premium`, `Standard`, or `Express` |
| `commission_rate` | `DoubleType` | Platform commission rate (`0.06`–`0.18`) |
| `manager_name` | `StringType` | Store manager name (Faker) |
| `opened_year` | `IntegerType` | Store opening year (2015–2025) |

#### I.1.4 Dataset Size, Record Count, and S3 Storage

- **Total raw size:** **31.00 GB** (exceeds the 30 GB minimum), split across **62 JSONL part files** (`orders_part_0000.jsonl` to `orders_part_0061.jsonl`, ~512 MB each) plus `stores_catalog.csv`.
- **Estimated record count:** **~53.5 million order records** (~862,500 records per 0.50 GB file) and **1,000 store records**.
- **Pre-ingestion S3 paths:**
  - Orders: `s3://pdm-proyecto-ximena-2026/raw/orders/`
  - Stores catalog: `s3://pdm-proyecto-ximena-2026/raw/stores_catalog.csv`

---

### I.2. Transformations & Actions

#### I.2.1 Pipeline Processing Logic

The processing pipeline is implemented in `etl_orders_emr.py` using `SparkUtils.generate_schema` from `spark_utils_emr.py` for explicit schema enforcement (avoiding an expensive schema-inference pass over 31 GB). All transformations in this stage remain **lazy**—no write or persistence actions are triggered until Section I.3:

1. **Data cleaning:** Deduplicates orders by `order_id` (`dropDuplicates`), trims whitespace on `city`, imputes missing values (`city = "Unknown"`, `customer_rating = 3.0`, `customer_age = 30`), and filters out invalid records with `unit_price <= 0` or `items_count <= 0`.
2. **Column derivation:** Parses `event_timestamp` into `event_ts`, `order_date`, and `order_month`; computes `gross_amount` (`items_count * unit_price`) and `net_amount` (after `discount_pct`); and categorizes `delivery_sla` (`FAST` < 20 min, `ON_TIME` ≤ 40 min, `LATE` > 40 min) and `age_group` (`YOUNG`, `ADULT`, `SENIOR`).
3. **Joins:** Performs a `broadcast()` left join with `stores_catalog.csv` on `store_id` to enrich every order with `store_name`, `store_tier`, and `commission_rate`, and derives `platform_fee`.
4. **Filtering and sorting:** Excludes `CANCELLED` orders and sorts records within each partition (`sortWithinPartitions`) by `order_date` and `net_amount` descending.
5. **Aggregations:** Computes window aggregations (`region_cat_avg_ticket`, `region_cat_order_count` partitioned by `country_region` and `product_category`) as well as a `groupBy` summary DataFrame (`summary_df`) with `total_orders`, `total_revenue`, `total_platform_fees`, `avg_delivery_min`, and `avg_rating`.

#### I.2.2 EMR Step Configuration and `spark-submit` Command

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

#### I.2.3 Source Code

##### `spark_utils_emr.py`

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

##### `etl_orders_emr.py`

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

#### I.2.4 EMR Step and Spark UI Evidence

*Figure I-2.1 — AWS EMR Step `etl-orders-part1` (`s-10185982ZGSSZE8TPAHN`) in `Completed` status.*

![EMR Step Completed](img/emr_step.png)

*Figure I-2.2 — Spark UI showing application uptime (19 min) and 10 completed jobs.*

![Spark UI Completed Jobs](img/spark_ui_jobs.jpg)

*Figure I-2.3 — Spark UI completed jobs (0–9) with stage and task metrics (e.g., 250/250 and 500/500 succeeded tasks).*

![Spark UI Task Metrics](img/spark_ui_tasks.jpg)

*Figure I-2.4 — Spark UI Event Timeline showing executors and completed jobs.*

![Spark UI Event Timeline](img/spark_ui_timeline.png)

---

### I.3. Data Persistence

The transformed DataFrames are persisted to Amazon S3 in **Apache Parquet** format, partitioned by `country_region`:

```python
final_enriched_df.write.mode("overwrite").partitionBy("country_region").parquet(
    "s3://pdm-proyecto-ximena-2026/output/orders_parquet/orders_enriched/"
)

summary_df.write.mode("overwrite").partitionBy("country_region").parquet(
    "s3://pdm-proyecto-ximena-2026/output/orders_parquet/summary_by_region/"
)
```

#### Justification of Storage Format and Partitioning Strategy

- **Why Parquet:** Parquet is a columnar binary storage format that provides high compression ratios (Snappy by default in Spark), preserves the explicit schema metadata, and enables **column pruning** and **predicate pushdown**. Analytical queries that read only a subset of columns (such as `net_amount` and `product_category`) skip reading the remaining columns from S3, significantly reducing I/O and cost.
- **Why partition by `country_region`:** `country_region` has low, balanced cardinality (5 values: `North`, `South`, `Center`, `West`, `East`). Partitioning by this column avoids the small-files problem that high-cardinality keys (like `order_id` or `order_date`) would cause, while enabling **partition pruning** whenever downstream analytics filter by region.
- **S3 Output Paths & Permissions:**
  - Enriched orders: `s3://pdm-proyecto-ximena-2026/output/orders_parquet/orders_enriched/`
  - Regional summary: `s3://pdm-proyecto-ximena-2026/output/orders_parquet/summary_by_region/`
  - The EMR cluster's EC2 instance profile (`EMR_EC2_DefaultRole` / `LabInstanceProfile`) has S3 read/write permissions (`s3:GetObject`, `s3:PutObject`, `s3:ListBucket`), allowing Spark executors to write Parquet part files directly to S3.

---

### I.4. Results

*Figure I-4.1 — Amazon S3 Console showing the output prefix with `country_region=.../` partition directories.*

![S3 Partition Folders](img/s3_partitions.png)

*Figure I-4.2 — Amazon S3 Console inside a partition folder showing the generated `.parquet` part files.*

![S3 Parquet Files](img/s3_parquet_files.png)

---

## Part II — Structured Streaming with PySpark, Kafka and MongoDB

### II.1. Introduction

#### II.1.1 Problem statement and data

Part I built a batch pipeline over a ≥30 GB synthetic dataset of **quick-commerce orders**
(Faker generator → S3 → Spark on EMR → partitioned Parquet). In Part II the same business
events arrive **continuously**: every time a customer places an order, an event is published to
Kafka, and a Spark Structured Streaming application cleans, enriches and aggregates it in near
real time, persisting the results in MongoDB so operations dashboards can query them while the
stream is running.

Each event has exactly the schema used in Part I (one JSON object per order):

| Field | Type | Description |
|---|---|---|
| `order_id` | string (UUID) | Order identifier (~0.5% intentional duplicates) |
| `event_timestamp` | string (ISO-8601, UTC) | When the order happened (event time) |
| `customer_id`, `customer_name`, `customer_email` | string | Customer data (Faker) |
| `customer_age` | int, nullable | Customer age (~3% nulls) |
| `store_id` | string | FK to `stores_catalog.csv` (`STR-0001`…`STR-1000`) |
| `city` | string, nullable | Delivery city (nulls and untrimmed values on purpose) |
| `country_region` | string | North, South, Center, West, East |
| `product_category` | string | Electronics, Groceries, Pharmacy, Fashion, Home, Beauty |
| `payment_method` | string | Credit Card, Debit Card, Cash, Digital Wallet |
| `items_count` | int | 1–12 |
| `unit_price` | double | 5–850 (~0.5% negative on purpose) |
| `discount_pct` | double | 0, 5, 10, 15, 20 |
| `delivery_time_min`, `distance_km` | double | Delivery metrics |
| `customer_rating` | double, nullable | 1–5 (~4% nulls) |
| `order_status` | string | DELIVERED, RETURNED, CANCELLED |
| `notes` | string | Free text |

#### II.1.2 Architecture

```mermaid
flowchart LR
    subgraph Source["Data source"]
        G["generate_dataset.py<br/>build_order_record()<br/>(same code as Part I)"]
        P["producer/kafka_producer.py<br/>confluent-kafka<br/>acks=all · idempotent · key=store_id"]
        G --> P
    end
    P -- "JSON events" --> K[("Apache Kafka 4.1 (KRaft)<br/>topic: orders-stream<br/>3 partitions")]
    subgraph Spark["Spark Structured Streaming (PySpark 3.5.1)"]
        R["readStream.format('kafka')"] --> J["from_json (explicit schema)<br/>split valid / rejected"]
        J --> C["withWatermark + dropDuplicatesWithinWatermark<br/>cleaning + derived columns"]
        S[("stores_catalog.csv<br/>(static)")] --> E
        C --> E["stream-static broadcast join<br/>platform_fee, flags"]
        E --> W1["orders documents"]
        E --> W2["1-min tumbling window<br/>region × category"]
        E --> W3["running KPIs per store"]
    end
    K --> R
    W1 -- "foreachBatch upsert" --> M
    W2 -- "foreachBatch upsert" --> M
    W3 -- "foreachBatch upsert" --> M
    J -- "foreachBatch insert" --> M
    M[("MongoDB 7<br/>db: qcommerce<br/>orders · metrics_by_window<br/>store_kpis · orders_rejected")]
    M --> UI["Mongo Express UI /<br/>aggregation pipelines"]
```

#### II.1.3 Technologies and rationale

| Technology | Role | Why |
|---|---|---|
| **Apache Kafka 4.1 (KRaft)** | Durable, partitioned event log | Decouples producer and consumer, replayable (offsets), standard Spark source. KRaft removes ZooKeeper. |
| **confluent-kafka (Python)** | Producer client | librdkafka-based, supports idempotence, `acks=all`, compression and delivery callbacks. |
| **PySpark 3.5.1 Structured Streaming** | Stream processing | Same DataFrame API as Part I, so the batch transformations are reused; exactly-once with checkpoints; watermarks and windowed state. |
| **MongoDB 7 + mongo-spark-connector 10.4** | Sink | See below. |
| **Docker Compose** | Local infrastructure | Reproducible Kafka + MongoDB + UI with one command. |

**Why MongoDB instead of Neo4j.** Our data is an *event/document* problem, not a *relationship*
problem: each order is a self-contained record that is naturally represented as one document with
embedded sub-documents (`customer`, `store`, `amounts`, `delivery`, `kafka`). The queries we need
(revenue per region, per-window metrics, top stores) are aggregations, which MongoDB's
aggregation pipeline handles natively. MongoDB also supports idempotent **upserts by `_id`**,
which is exactly what a streaming sink needs to tolerate micro-batch replays after a failure, and
its flexible schema (enforced with a `$jsonSchema` validator) lets us evolve fields without
migrations. A graph database would add value only if we traversed relationships such as
customer → store → customer recommendations, which is out of scope.

---

### II.2. Producer Application

File: [`producer/kafka_producer.py`](https://github.com/Xixigv/ProyectoDM/blob/fa512ce4ee5bbd2d46ea117917d9bf0d82066aa3/producer/kafka_producer.py) — PR: https://github.com/Xixigv/ProyectoDM/pull/1

**Same information as Part I.** The record-building logic of `generate_dataset.py` was refactored
into a single function, `build_order_record()`, which is now used by **both** the batch generator
(Part I, writes `.jsonl` files to S3) and the Kafka producer (Part II, one JSON message per event).
We verified the refactor is behaviour-preserving: the batch generator produces byte-identical
files before and after the change. The store catalog is regenerated with the same seed (42), so
`store_id`s match the catalog used in EMR.

Main features:

- **Topic management:** creates `orders-stream` with 3 partitions if it does not exist.
- **Message key = `store_id`:** all events of a store go to the same partition (per-store ordering).
- **Reliability:** `acks=all`, `enable.idempotence=true`, delivery callback counting successes/errors,
  `flush()` on exit, clean `Ctrl+C` handling.
- **Throughput:** `linger.ms=20` + `lz4` compression; configurable rate (`--rate`, events/s) and
  size (`--max-events`).
- **Event time:** in `synthetic` mode `event_timestamp` is set to the current UTC time so windowed
  aggregations are meaningful live. In `replay` mode the producer re-emits the `.jsonl` files from
  Part I as-is.
- **Data-quality testing:** `--corrupt-every N` injects a malformed JSON message every N events;
  the Part I generator already injects duplicates, nulls and negative prices.

Run:

```bash
python producer/kafka_producer.py --rate 20 --corrupt-every 200
```

*Figure II-2.1 — Producer (middle pane) sending ~17 events/s to `orders-stream`, running at the same
time as the consumer (left) and the MongoDB validation script (right).*

![Producer, consumer and validation terminals](img/terminals_1.png)

---

### II.3. Consumer Application

File: [`consumer/streaming_consumer.py`](https://github.com/Xixigv/ProyectoDM/blob/fa512ce4ee5bbd2d46ea117917d9bf0d82066aa3/consumer/streaming_consumer.py)

The consumer is a single streaming DataFrame that keeps growing, with four streaming queries
attached to it:

1. **Source:** `spark.readStream.format("kafka")` with `subscribe=orders-stream`,
   `startingOffsets=earliest` and `maxOffsetsPerTrigger=2000` (backpressure).
2. **Safe parsing:** `CAST(value AS STRING)` → `from_json` with the **same explicit schema as
   Part I** (`SparkUtils.generate_schema`). Malformed JSON never crashes the query; it yields
   nulls.
3. **Validation / quarantine:** each row gets a `reject_reason` (`MALFORMED_JSON`,
   `INVALID_TIMESTAMP`, `NON_POSITIVE_PRICE`, `NON_POSITIVE_ITEMS`). Rejected rows are written to
   `orders_rejected`; valid rows continue.
4. **Cleaning (Part I logic):** `withWatermark("event_ts", "2 minutes")` +
   `dropDuplicatesWithinWatermark(["order_id"])` (bounded-state deduplication), `trim(city)`,
   `fillna` for city/rating/age.
5. **Column derivation:** `gross_amount`, `net_amount`, `discount_amount`, `delivery_sla`
   (FAST/ON_TIME/LATE), `age_group`, `speed_kmh`, `processing_lag_sec` (Kafka ingest time − event
   time).
6. **Stream-static join:** broadcast join with `stores_catalog.csv` → `store_name`, `store_tier`,
   `commission_rate`, and derived `platform_fee`.
7. **Outputs:**
   - **orders** (`append`): one nested document per order.
   - **metrics_by_window** (`update`): 1-minute **tumbling windows** by region × category with
     orders, revenue, avg ticket, platform fees, avg delivery time, avg rating, cancel rate, late
     rate and approx. distinct customers. The watermark lets Spark drop old window state.
   - **store_kpis** (`update`): running KPIs per store (bounded state: 1,000 keys).
   - **orders_rejected** (`append`): quarantined messages with their raw JSON.

Fault tolerance: each query has its own checkpoint directory, so offsets and state are recovered
after a restart. Writes to `orders`, `metrics_by_window` and `store_kpis` are upserts by `_id`, so
replaying a micro-batch does not duplicate documents. `orders_rejected` uses `insert`, so a replay
may duplicate quarantined records.

Run:

```bash
python consumer/streaming_consumer.py
```

*Figure II-3.1 — Spark UI, Structured Streaming tab: the four streaming queries running concurrently
(`orders_upsert`, `metrics_by_window`, `store_kpis`, `orders_rejected`).*

![Active streaming queries](img/spark_ui_queries.webp)

*Figure II-3.2 — Input rate, process rate, input rows per micro-batch and batch duration.*

![Streaming rates](img/spark_ui_rates_2.png)

*Figure II-3.3 — Operation duration, global watermark gap (stabilises at ~2 minutes, the configured
watermark) and stateful-operator rows: state grows and is then evicted as the watermark advances.*

![Watermark and state](img/spark_ui_state.png)

*Figure II-3.4 — Consumer terminal (left) writing micro-batches to `qcommerce.orders`, while the
producer keeps sending (middle).*

![Consumer micro-batches](img/terminals_2.png)

---

### II.4. Data Persistence (MongoDB)

#### II.4.1 Collection schema

Defined and enforced with a `$jsonSchema` validator in
[`mongo/init_collections.py`](https://github.com/Xixigv/ProyectoDM/blob/fa512ce4ee5bbd2d46ea117917d9bf0d82066aa3/mongo/init_collections.py), plus indexes.

**`orders`** (`_id` = `order_id`):

```json
{
  "_id": "3f2b…", "order_id": "3f2b…",
  "event_ts": ISODate, "order_date": ISODate, "order_status": "DELIVERED",
  "country_region": "West", "product_category": "Groceries", "payment_method": "Cash",
  "customer": { "id": "CUST-001234", "name": "…", "email": "…", "age": 34, "age_group": "ADULT", "rating": 4.2 },
  "store":    { "id": "STR-0042", "name": "…", "tier": "Premium", "commission_rate": 0.15, "city": "…" },
  "amounts":  { "items_count": 3, "unit_price": 120.5, "discount_pct": 10, "gross_amount": 361.5,
                "discount_amount": 36.15, "net_amount": 325.35, "platform_fee": 48.8 },
  "delivery": { "time_min": 23.4, "distance_km": 5.1, "speed_kmh": 13.08, "sla": "ON_TIME" },
  "kafka":    { "partition": 1, "offset": 5321, "ingested_at": ISODate, "processing_lag_sec": 0.02 },
  "notes": "…"
}
```

**`metrics_by_window`** (`_id` = `"<window_start>|<region>|<category>"`): `window_start`,
`window_end`, `country_region`, `product_category`, `total_orders`, `total_revenue`, `avg_ticket`,
`total_platform_fees`, `avg_delivery_min`, `avg_rating`, `cancel_rate_pct`, `late_rate_pct`,
`unique_customers`, `updated_at`.

**`store_kpis`** (`_id` = `store_id`): `store_name`, `store_tier`, `total_orders`,
`total_revenue`, `total_platform_fees`, `avg_rating`, `cancelled_orders`, `returned_orders`,
`last_order_at`, `updated_at`.

**`orders_rejected`**: `raw_json`, `reject_reason`, Kafka coordinates, `rejected_at`.

#### II.4.2 Connector, upserts and write concern

Each query uses `foreachBatch` and the **mongo-spark-connector 10.4** (`format("mongodb")`):

```python
batch_df.write.format("mongodb").mode("append") \
    .option("connection.uri", MONGODB_URI) \
    .option("database", "qcommerce").option("collection", collection) \
    .option("operationType", "replace").option("upsertDocument", "true") \
    .option("idFieldList", "_id") \
    .option("writeConcern.w", "majority") \
    .option("writeConcern.journal", "true") \
    .option("writeConcern.wTimeoutMS", "10000") \
    .save()
```

- `operationType=replace` + `upsertDocument=true` → **upsert** by `_id` (`orders`,
  `metrics_by_window` and `store_kpis`). `orders_rejected` uses `operationType=insert`.
- **Write concern** `w=majority, j=true`: a write is acknowledged only after it is journaled on a
  majority of replica-set members, so acknowledged results survive a node crash.

#### II.4.3 Credential management

No credentials are in the code. `MONGODB_URI`, `MONGODB_DATABASE`, `KAFKA_BOOTSTRAP_SERVERS` and
`KAFKA_TOPIC` are read from environment variables or from a local `.env` file, which is listed in
`.gitignore`; the repository only contains `.env.example` with placeholder values. The same
variables feed `docker-compose.yml` (MongoDB root user). In production (e.g. EMR) they would come
from AWS Secrets Manager or the step's environment.

#### II.4.4 Validation queries

[`mongo/validate_queries.py`](https://github.com/Xixigv/ProyectoDM/blob/fa512ce4ee5bbd2d46ea117917d9bf0d82066aa3/mongo/validate_queries.py) runs aggregation pipelines over the
persisted data; e.g. revenue and cancellation rate per region:

```javascript
db.orders.aggregate([
  { $group: { _id: "$country_region", orders: { $sum: 1 },
              revenue: { $sum: "$amounts.net_amount" },
              cancelled: { $sum: { $cond: [{ $eq: ["$order_status", "CANCELLED"] }, 1, 0] } } } },
  { $project: { orders: 1, revenue: { $round: ["$revenue", 2] },
                cancel_rate_pct: { $round: [{ $multiply: [{ $divide: ["$cancelled", "$orders"] }, 100] }, 2] } } },
  { $sort: { revenue: -1 } }
])
```

*Figure II-4.1 — Output of `python mongo/validate_queries.py --watch 5` (right pane in Figures II-2.1 and
II-3.4): per-window totals and rejected messages by reason grow between refreshes
(`NON_POSITIVE_PRICE` 17 → 20, `MALFORMED_JSON` 13 → 14), proving records are persisted in real
time.*

*Figure II-4.2 — Mongo Express: the four collections of the `qcommerce` database.*

![Collections](img/mongo_express_collections.png)

*Figure II-4.3 — `orders` documents with the embedded `customer`, `store` and `amounts`
sub-documents.*

![Order documents](img/mongo_express_orders.png)

*Figure II-4.4 — `orders_rejected`: malformed JSON and negative-price events quarantined with their raw
payload and Kafka coordinates; the pipeline never crashed.*

![Rejected messages](img/mongo_express_rejected.png)

---

### II.5. Presentation (live demo agenda)

1. `docker compose up -d` → show Kafka, MongoDB and Mongo Express running.
2. Start the **consumer** (`python consumer/streaming_consumer.py --reset`).
3. Start the **producer** (`python producer/kafka_producer.py --rate 20 --corrupt-every 200`).
4. Show both terminals working at the same time (producer counters, consumer micro-batches).
5. In a third terminal, `python mongo/validate_queries.py --watch 5`: counts and aggregations grow
   in real time; refresh Mongo Express to see new documents.
6. Show `orders_rejected` with the corrupt messages (pipeline did not crash).
7. Stop and restart the consumer to show checkpoint recovery (no duplicate orders thanks to upserts).
