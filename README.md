# Supply Chain Near-Real-Time Data Pipeline

A lightweight Data Engineering project combining **PySpark batch processing**, a **Bronze/Silver/Gold Medallion lakehouse**, **Kafka-compatible Redpanda streaming**, PostgreSQL and Streamlit. It is configured for a laptop with 8 GB RAM and runs through Docker Compose.

## Architecture

```mermaid
flowchart TD
  A[Historical CSV files] --> B[PySpark batch job]
  B --> C[Bronze: raw Parquet]
  C --> D[Silver: cleaned and deduplicated Parquet]
  D --> E[Gold: business-ready Parquet]
  E --> F[PostgreSQL serving tables]
  G[Live event simulator] --> H[Redpanda Kafka API]
  H --> I[Spark Structured Streaming]
  I --> J[Validation, deduplication, event-time windows]
  J --> F
  F --> K[Streamlit dashboard]
```

## What is implemented

### 1. PySpark batch processing

`processing/spark_batch_pipeline.py` uses PySpark in local mode (`local[2]`) so it does not need a Spark cluster. It reads the six source CSV files, performs deduplication, type conversion, filtering, joins, derived columns and aggregations. Spark settings are deliberately small: 1 GB driver memory and four shuffle partitions.

### 2. Medallion layers

The batch job writes Parquet files under `lakehouse/`:

```text
lakehouse/
├── bronze/       # Source rows with source filename and ingestion timestamp
│   ├── products/
│   ├── orders/
│   ├── shipments/
│   ├── inventory/
│   ├── suppliers/
│   └── warehouses/
├── silver/       # Typed, deduplicated and basic quality-filtered datasets
│   ├── products/
│   ├── orders/
│   ├── shipments/
│   ├── inventory/
│   ├── suppliers/
│   └── warehouses/
└── gold/         # Business-ready facts and aggregates
    ├── fact_orders/
    ├── fact_shipments/
    ├── inventory_health/
    └── delivery_performance/
```

- **Bronze:** Raw source data in Parquet, retaining source metadata.
- **Silver:** Cleaned data with duplicates removed, typed timestamps/numbers and basic validity filters.
- **Gold:** Enriched order facts, shipment delivery metrics, inventory health and carrier performance.

Gold Parquet remains in the lakehouse. The same Gold DataFrames are also loaded into PostgreSQL so the existing dashboard can query them easily. PostgreSQL is the serving/query layer; Parquet is the lakehouse storage layer.

### 3. Kafka-compatible streaming

The existing event simulator publishes `ORDER_PLACED`, `SHIPMENT_CREATED` and `INVENTORY_RECEIPT` events to Redpanda using its Kafka API. The Spark Structured Streaming job reads events from Redpanda, validates and routes invalid messages to `rejected_events`, deduplicates valid events, applies a 5-second event-time watermark, performs 10-second event-time aggregations and upserts streaming metrics into PostgreSQL. Separate durable checkpoints are used for rejected-event handling and aggregation progress.

> Redpanda is Kafka API-compatible. Spark Structured Streaming reads its Kafka API directly; this project does not run an Apache Kafka broker.

## Requirements

- Docker Desktop with Docker Compose v2
- Recommended Docker Desktop memory allocation: 5 GB or more
- Approximately 3–4 GB free disk space for images and data
- No local Python, Java, Spark or Kafka installation required

## Quick start (Docker)

Open a terminal in the project root.

### Step 1: Start PostgreSQL and Redpanda

```bash
docker compose up -d postgres redpanda
```

Wait until PostgreSQL is healthy:

```bash
docker compose ps
```

### Step 2: Build and run the PySpark batch job

```bash
docker compose --profile batch build spark-batch
docker compose --profile batch run --rm spark-batch
```

The job creates `lakehouse/bronze`, `lakehouse/silver` and `lakehouse/gold`, then loads Gold tables into PostgreSQL. It is safe to rerun for this sample project: the layer folders are overwritten and Gold serving tables are refreshed.

### Step 3: Start streaming and dashboard services

```bash
docker compose up -d --build stream-processor event-producer dashboard
```

- Dashboard: http://localhost:8501
- PostgreSQL (host): localhost:5432
- Redpanda Kafka API (host): localhost:19092

The producer and Spark Structured Streaming processor run continuously. The first streaming startup downloads the Spark Kafka connector package from Maven Central, so internet access is required. The event producer sends a new event approximately every two seconds.

### Useful Docker commands

```bash
# View service status
docker compose ps

# Follow Spark batch logs (during the run)
docker compose --profile batch run --rm spark-batch

# Follow Spark Structured Streaming logs
docker compose logs -f stream-processor

# Follow producer logs
docker compose logs -f event-producer

# Stop containers but keep persisted data
docker compose down

# Stop and delete database/broker volumes (DELETES persisted data)
docker compose down -v
```

## Run only the batch job locally (optional)

If you already have Java 17 and Python installed, install the Spark requirements and run:

```bash
pip install -r requirements-spark.txt
python processing/spark_batch_pipeline.py
```

For local execution, PostgreSQL must be reachable at `localhost:5432`. You can override `POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `SOURCE_DATA_DIR` and `LAKEHOUSE_DIR` using environment variables.

## Memory-conscious design

- Spark runs in `local[2]`, not as a multi-container Spark cluster.
- Driver memory is capped at 1 GB and shuffle partitions are set to four.
- Spark is an on-demand Compose profile; it does not run continuously.
- Redpanda is configured with one CPU core and 512 MB memory.
- PostgreSQL, dashboard and Spark streaming services have Compose memory limits.
- The source data is a small synthetic dataset, appropriate for local development and learning.

Docker memory limits are ceilings, not guaranteed actual usage. If Docker Desktop becomes slow, stop the dashboard and streaming services while running the Spark batch job, then start them afterward.

## Project structure

```text
supply_chain_data_pipeline/
├── config/
├── data/sample/                 # Source CSV files
├── dashboard/                   # Streamlit dashboard
├── ingestion/
│   ├── generate_data.py
│   └── kafka_producer.py
├── kafka/
├── lakehouse/                   # Created by the batch job (git-ignored)
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── processing/
│   ├── spark_batch_pipeline.py  # PySpark + Medallion batch pipeline
│   └── spark_streaming_pipeline.py # Spark Structured Streaming job
├── sql/
├── tests/
├── warehouse/schema/init.sql
├── Dockerfile.app
├── Dockerfile.spark
├── docker-compose.yml
├── requirements.txt
└── requirements-spark.txt
```

## Streaming implementation notes

- `processing/spark_streaming_pipeline.py` is the active streaming implementation. `processing/stream_processor.py` is retained unchanged as the previous Python consumer for reference and is not started by Docker Compose.
- The Spark job uses two independent streaming queries with separate checkpoints: one persists invalid events, and one performs deduplication and event-time aggregation.
- Spark Structured Streaming drops records that arrive beyond the configured watermark from stateful aggregation. The existing dashboard metric names remain compatible; `processed_events` is recalculated from finalized windows. Spark does not expose a simple exact count of dropped late events or deduplicated records through this aggregation, so the old Python consumer-specific `late_events` and `duplicate_events` counters are not reproduced as exact counts.
- Checkpoint files are persisted in the local `./checkpoints` folder. Do not delete this folder while expecting the streaming query to resume from its prior offsets/state.

## Important scope and limitations

- PySpark is used for both historical batch processing and near-real-time processing through Spark Structured Streaming. The streaming job uses Redpanda as its Kafka-compatible source and stores checkpoints under `checkpoints/`.
- The lakehouse layers are Parquet folders on the local project disk, not cloud object storage such as S3.
- The current batch job refreshes the sample Gold tables on each run; it is not an incremental CDC pipeline.
- Spark checkpoints preserve source progress and streaming state, while PostgreSQL writes use idempotent window upserts. This is not an end-to-end exactly-once guarantee across Redpanda, Spark and PostgreSQL.
- Redpanda is a single-node local broker with replication factor one; this is not a highly available production deployment.

## Technology stack

| Layer | Technology |
|---|---|
| Batch processing | PySpark 3.5.1, local mode |
| Lakehouse storage | Parquet, Bronze/Silver/Gold |
| Streaming broker | Redpanda (Kafka API) |
| Streaming engine | Spark Structured Streaming 3.5.1 |
| Serving database | PostgreSQL 16 |
| Dashboard | Streamlit, Plotly |
| Runtime | Docker Compose |
