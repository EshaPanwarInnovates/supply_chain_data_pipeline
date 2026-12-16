# Supply Chain Dashboard

The Streamlit dashboard reads the Gold serving tables and streaming metrics from PostgreSQL.

## Run with Docker (recommended)

From the project root:

```bash
docker compose up -d postgres redpanda
docker compose --profile batch run --rm spark-batch
docker compose up -d --build stream-processor event-producer dashboard
```

Open http://localhost:8501.

The historical panels use the Gold tables populated by `processing/spark_batch_pipeline.py`. The live panels use `stream_metrics`, `pipeline_metrics` and `rejected_events` populated by the Kafka-compatible Redpanda consumer.
