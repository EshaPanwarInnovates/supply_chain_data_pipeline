"""Supply-chain event processing with Spark Structured Streaming.

Reads Kafka-compatible events from Redpanda, validates and rejects bad
records, deduplicates valid events, performs 10-second event-time window
aggregations with a 5-second watermark, and writes results to PostgreSQL.
"""

import hashlib
import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    from_json,
    lit,
    sum as spark_sum,
    to_timestamp,
    when,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "supply-chain-events")
CHECKPOINT_ROOT = os.getenv(
    "SPARK_CHECKPOINT_DIR", "/app/checkpoints/supply-chain"
)
PG = {
    "dbname": os.getenv("POSTGRES_DB", "supply_chain"),
    "user": os.getenv("POSTGRES_USER", "sc_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "sc_password"),
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
}

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("warehouse_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("shipment_id", StringType(), True),
    StructField("quantity_delta", IntegerType(), True),
])
VALID_TYPES = ["ORDER_PLACED", "SHIPMENT_CREATED", "INVENTORY_RECEIPT"]


def postgres_connection():
    return psycopg2.connect(**PG)


def write_rejected(batch_df, batch_id):
    """Persist invalid records; this sink is safe to replay by event_id."""
    rows = batch_df.select(
        "event_id", "event_type", "event_time", "reason", "payload"
    ).collect()
    if not rows:
        return

    with postgres_connection() as conn:
        with conn.cursor() as cur:
            for row in rows:
                payload = row.payload or "{}"
                event_id = row.event_id or "INVALID-" + hashlib.sha256(payload.encode("utf-8")).hexdigest()
                cur.execute(
                    """INSERT INTO rejected_events
                       (event_id, event_type, event_time, reason, payload)
                       VALUES (%s, %s, %s, %s, %s::jsonb)
                       ON CONFLICT(event_id) DO NOTHING""",
                    (event_id, row.event_type, row.event_time, row.reason, payload),
                )
            cur.execute(
                """INSERT INTO pipeline_metrics(metric, metric_value)
                   VALUES ('invalid_events', (SELECT COUNT(*) FROM rejected_events))
                   ON CONFLICT(metric) DO UPDATE SET
                     metric_value = EXCLUDED.metric_value"""
            )


def write_window_metrics(batch_df, batch_id):
    """Upsert finalized event-time windows into the existing serving table."""
    rows = batch_df.collect()
    if not rows:
        return

    with postgres_connection() as conn:
        with conn.cursor() as cur:
            for row in rows:
                cur.execute(
                    """INSERT INTO stream_metrics
                       (window_start, window_end, orders, shipments,
                        inventory_receipts, order_value, processed_at)
                       VALUES (%s, %s, %s, %s, %s, %s, now())
                       ON CONFLICT(window_start) DO UPDATE SET
                         window_end = EXCLUDED.window_end,
                         orders = EXCLUDED.orders,
                         shipments = EXCLUDED.shipments,
                         inventory_receipts = EXCLUDED.inventory_receipts,
                         order_value = EXCLUDED.order_value,
                         processed_at = now()""",
                    (
                        row.window.start,
                        row.window.end,
                        int(row.orders or 0),
                        int(row.shipments or 0),
                        int(row.inventory_receipts or 0),
                        float(row.order_value or 0.0),
                    ),
                )
            # Derive this counter from the idempotently upserted window table,
            # rather than incrementing it, so a replayed foreachBatch is safe.
            cur.execute(
                """INSERT INTO pipeline_metrics(metric, metric_value)
                   VALUES ('processed_events',
                     (SELECT COALESCE(SUM(orders + shipments + inventory_receipts), 0)
                      FROM stream_metrics))
                   ON CONFLICT(metric) DO UPDATE SET
                     metric_value = EXCLUDED.metric_value"""
            )


def main():
    spark = (
        SparkSession.builder
        .appName("SupplyChainStructuredStreaming")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    decoded = kafka.select(
        col("value").cast("string").alias("payload")
    ).withColumn("data", from_json(col("payload"), EVENT_SCHEMA))

    parsed = decoded.select(
        "payload",
        col("data.event_id").alias("event_id"),
        col("data.event_type").alias("event_type"),
        to_timestamp(col("data.event_time")).alias("event_time"),
        col("data.order_id").alias("order_id"),
        col("data.product_id").alias("product_id"),
        col("data.warehouse_id").alias("warehouse_id"),
        col("data.quantity").alias("quantity"),
        col("data.unit_price").alias("unit_price"),
        col("data.shipment_id").alias("shipment_id"),
        col("data.quantity_delta").alias("quantity_delta"),
    )

    order_invalid = (
        (col("event_type") == "ORDER_PLACED")
        & (
            col("product_id").isNull()
            | col("warehouse_id").isNull()
            | col("quantity").isNull()
            | (col("quantity") <= 0)
            | col("unit_price").isNull()
            | (col("unit_price") <= 0)
        )
    )
    inventory_invalid = (
        (col("event_type") == "INVENTORY_RECEIPT")
        & (
            col("product_id").isNull()
            | col("warehouse_id").isNull()
            | col("quantity_delta").isNull()
            | (col("quantity_delta") <= 0)
        )
    )
    shipment_invalid = (
        (col("event_type") == "SHIPMENT_CREATED")
        & (col("shipment_id").isNull() | col("order_id").isNull())
    )

    reason = (
        when(col("event_id").isNull() | (col("event_id") == ""), "missing event_id")
        .when(col("event_type").isNull(), "missing event_type")
        .when(col("event_time").isNull(), "invalid or missing event_time")
        .when(~col("event_type").isin(*VALID_TYPES), "invalid event_type")
        .when(order_invalid, "invalid order values or missing order fields")
        .when(inventory_invalid, "invalid inventory quantity or missing fields")
        .when(shipment_invalid, "missing shipment_id or order_id")
    )

    classified = parsed.withColumn("reason", reason)
    invalid = classified.filter(col("reason").isNotNull())
    valid = classified.filter(col("reason").isNull())

    # Invalid events are routed to the same rejected_events table as before.
    invalid_query = (
        invalid.writeStream
        .outputMode("append")
        .foreachBatch(write_rejected)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/invalid")
        .start()
    )

    # Spark maintains deduplication state and event-time windows across
    # micro-batches. Events later than the watermark are excluded from state.
    deduplicated = (
        valid.withWatermark("event_time", "5 seconds")
        .dropDuplicates(["event_id"])
    )
    enriched = deduplicated.withColumn(
        "order_value",
        when(
            col("event_type") == "ORDER_PLACED",
            col("quantity") * col("unit_price"),
        ).otherwise(lit(0.0)),
    )
    aggregated = (
        enriched.groupBy(window(col("event_time"), "10 seconds"))
        .agg(
            count(when(col("event_type") == "ORDER_PLACED", 1)).alias("orders"),
            count(when(col("event_type") == "SHIPMENT_CREATED", 1)).alias("shipments"),
            count(when(col("event_type") == "INVENTORY_RECEIPT", 1)).alias("inventory_receipts"),
            spark_sum("order_value").alias("order_value"),
        )
    )

    metrics_query = (
        aggregated.writeStream
        .outputMode("append")
        .foreachBatch(write_window_metrics)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/aggregates")
        .start()
    )

    print(
        f"Spark Structured Streaming started: topic={TOPIC}, broker={BOOTSTRAP}",
        flush=True,
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
