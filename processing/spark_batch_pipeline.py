"""Lightweight local PySpark batch pipeline.

Reads CSV source files, writes Bronze/Silver/Gold Parquet layers, and publishes
Gold tables to PostgreSQL for the existing Streamlit dashboard.
"""
import os
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
SOURCE = Path(os.getenv("SOURCE_DATA_DIR", str(ROOT / "data" / "sample")))
LAKEHOUSE = Path(os.getenv("LAKEHOUSE_DIR", str(ROOT / "lakehouse")))
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "supply_chain")
PG_USER = os.getenv("POSTGRES_USER", "sc_user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sc_password")

FILES = ["products", "orders", "shipments", "inventory", "suppliers", "warehouses"]

# It is the entry point for working with Spark DataFrames, SQL and Spark operations.
def make_spark():
    return (
        SparkSession.builder
        .appName("SupplyChain-Medallion-Batch")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

# read csv files:
def read_sources(spark):
    data = {}
    for name in FILES:
        path = SOURCE / f"{name}.csv"
        if not path.exists():
            raise FileNotFoundError(f"Missing source CSV: {path}")
        data[name] = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(path))
            .withColumn("_source_file", F.lit(path.name))
            .withColumn("_ingested_at", F.current_timestamp())
        )
    return data


def write_parquet(df, path):
    # One output part per small sample dataset keeps the local project tidy.
    df.coalesce(1).write.mode("overwrite").parquet(str(path))

# Bronze is the raw ingestion layer.
def write_bronze(raw):
    for name, df in raw.items():
        write_parquet(df, LAKEHOUSE / "bronze" / name)
        print(f"[BRONZE] {name}: {df.count()} rows", flush=True)

# data is cleaned here:
def build_silver(raw):
    products = (raw["products"]
        .dropDuplicates(["product_id"])
        .filter(F.col("product_id").isNotNull())
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .filter(F.col("unit_price") > 0))

    orders = (raw["orders"]
        .dropDuplicates(["order_id"])
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("order_timestamp", F.to_timestamp("order_timestamp"))
        .filter(F.col("order_id").isNotNull() & F.col("product_id").isNotNull())
        .filter(F.col("quantity") > 0))

    shipments = (raw["shipments"]
        .dropDuplicates(["shipment_id"])
        .withColumn("ship_timestamp", F.to_timestamp("ship_timestamp"))
        .withColumn("promised_delivery", F.to_timestamp("promised_delivery"))
        .withColumn("actual_delivery", F.to_timestamp("actual_delivery"))
        .filter(F.col("shipment_id").isNotNull()))

    inventory = (raw["inventory"]
        .dropDuplicates(["product_id", "warehouse_id"])
        .withColumn("current_stock", F.col("current_stock").cast("int"))
        .withColumn("reorder_level", F.col("reorder_level").cast("int"))
        .filter(F.col("product_id").isNotNull() & F.col("warehouse_id").isNotNull()))

    suppliers = raw["suppliers"].dropDuplicates(["supplier_id"])
    warehouses = raw["warehouses"].dropDuplicates(["warehouse_id"])
    return {"products": products, "orders": orders, "shipments": shipments,
            "inventory": inventory, "suppliers": suppliers, "warehouses": warehouses}


def build_gold(silver):
    orders = (silver["orders"].join(
        silver["products"].select("product_id", "product_name", "category", "unit_price"),
        "product_id", "left")
        .withColumn("order_value", F.col("quantity") * F.col("unit_price"))
        .select("order_id", "product_id", "product_name", "category", "warehouse_id",
                "quantity", "status", "order_timestamp", "unit_price", "order_value"))

    shipments = (silver["shipments"]
        .withColumn("delivery_days", F.datediff("actual_delivery", "ship_timestamp"))
        .withColumn("delay_days", F.greatest(
            F.datediff("actual_delivery", "promised_delivery"), F.lit(0)))
        .select("shipment_id", "order_id", "carrier", "ship_timestamp",
                "promised_delivery", "actual_delivery", "status", "delivery_days", "delay_days"))

    inventory = (silver["inventory"]
        .join(silver["products"].select("product_id", "product_name"), "product_id", "left")
        .withColumn("inventory_status",
            F.when(F.col("current_stock") <= F.col("reorder_level") * 0.5, "CRITICAL")
             .when(F.col("current_stock") <= F.col("reorder_level"), "REORDER")
             .otherwise("NORMAL"))
        .select("product_id", "product_name", "warehouse_id", "current_stock",
                "reorder_level", "updated_at", "inventory_status"))

    delivery = (shipments.groupBy("carrier").agg(
        F.count("shipment_id").alias("shipments"),
        F.avg("delivery_days").alias("avg_delivery_days"),
        F.avg("delay_days").alias("avg_delay_days"),
        F.sum(F.when(F.col("status") == "DELAYED", 1).otherwise(0)).alias("delayed_shipments")))
    return {"fact_orders": orders, "fact_shipments": shipments,
            "inventory_health": inventory, "delivery_performance": delivery}


DDL = {
 "fact_orders": """CREATE TABLE IF NOT EXISTS fact_orders (order_id TEXT, product_id TEXT, 
                                                            product_name TEXT, category TEXT, 
                                                            warehouse_id TEXT, quantity BIGINT, 
                                                            status TEXT, order_timestamp TIMESTAMP, 
                                                            unit_price DOUBLE PRECISION, 
                                                            order_value DOUBLE PRECISION)""",
 "fact_shipments": """CREATE TABLE IF NOT EXISTS fact_shipments (shipment_id TEXT, order_id TEXT, 
                                                                carrier TEXT, ship_timestamp TIMESTAMP,
                                                                promised_delivery TIMESTAMP, actual_delivery TIMESTAMP,
                                                                 status TEXT, delivery_days BIGINT, delay_days BIGINT)""",
 "inventory_health": """CREATE TABLE IF NOT EXISTS inventory_health (product_id TEXT, product_name TEXT, 
                                                                    warehouse_id TEXT, current_stock BIGINT, 
                                                                    reorder_level BIGINT, updated_at TIMESTAMP, 
                                                                    inventory_status TEXT)""",
 "delivery_performance": """CREATE TABLE IF NOT EXISTS delivery_performance (carrier TEXT, shipments BIGINT, 
                                                                            avg_delivery_days DOUBLE PRECISION,
                                                                              avg_delay_days DOUBLE PRECISION,
                                                                                delayed_shipments BIGINT)"""
}


def publish_gold_to_postgres(gold):
    """Load the small Gold result sets into PostgreSQL for dashboard queries."""
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB,
                            user=PG_USER, password=PG_PASSWORD)
    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            for table, df in gold.items():
                cur.execute(DDL[table])
                cur.execute(f'TRUNCATE TABLE "{table}"')
                columns = df.columns
                placeholders = ",".join(["%s"] * len(columns))
                col_sql = ",".join(f'"{c}"' for c in columns)
                sql = f'INSERT INTO "{table}" ({col_sql}) VALUES ({placeholders})'
                batch = []
                for row in df.toLocalIterator():
                    batch.append(tuple(row[c] for c in columns))
                    if len(batch) >= 500:
                        cur.executemany(sql, batch)
                        batch.clear()
                if batch:
                    cur.executemany(sql, batch)
            cur.execute("INSERT INTO pipeline_runs(pipeline_name, status) VALUES (%s, %s)",
                        ("spark_medallion_batch", "SUCCESS"))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main():
    LAKEHOUSE.mkdir(parents=True, exist_ok=True)
    spark = make_spark()
    try:
        print("Starting local PySpark batch pipeline...", flush=True)
        raw = read_sources(spark)
        write_bronze(raw)

        silver = build_silver(raw)
        for name, df in silver.items():
            write_parquet(df, LAKEHOUSE / "silver" / name)
            print(f"[SILVER] {name}: {df.count()} rows", flush=True)

        gold = build_gold(silver)
        for name, df in gold.items():
            write_parquet(df, LAKEHOUSE / "gold" / name)
            print(f"[GOLD] {name}: {df.count()} rows", flush=True)

        publish_gold_to_postgres(gold)
        print("SUCCESS: Bronze, Silver and Gold Parquet layers created.", flush=True)
        print(f"Lakehouse location: {LAKEHOUSE}", flush=True)
        print("Gold tables loaded into PostgreSQL for the dashboard.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

    # Apache Parquet is a columnar storage file format, and it is the default, preferred file 
    # format used with Apache Spark DataFrames.
# • Column Pruning (Faster Reads): If your Spark query only selects 2 out of 50 columns, Spark skips the other 48 columns completely on disk. 
#         This drastically reduces disk I/O and speeds up queries.
# • Predicate Pushdown (Smart Filtering): Parquet stores metadata (like the minimum and maximum values) for chunks of data.
#              If you filter for age > 50, Spark checks the metadata and skips entire blocks of data where the maximum age is 40, without even reading the rows.
# • High Compression: Because all values in a single column have the exact same data type (e.g., all integers or all dates),
#         Parquet compresses files much tighter than CSVs—often reducing storage size by 75% or more.