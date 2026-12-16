CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id SERIAL PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    run_timestamp TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rejected_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT,
    event_time TIMESTAMPTZ,
    reason TEXT,
    payload JSONB
);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric TEXT PRIMARY KEY,
    metric_value BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS stream_metrics (
    window_start TIMESTAMPTZ PRIMARY KEY,
    window_end TIMESTAMPTZ,
    orders BIGINT,
    shipments BIGINT,
    inventory_receipts BIGINT,
    order_value DOUBLE PRECISION,
    processed_at TIMESTAMPTZ
);

-- Gold-layer serving tables populated by the PySpark batch job.
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id TEXT, product_id TEXT, product_name TEXT, category TEXT,
    warehouse_id TEXT, quantity BIGINT, status TEXT, order_timestamp TIMESTAMP,
    unit_price DOUBLE PRECISION, order_value DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS fact_shipments (
    shipment_id TEXT, order_id TEXT, carrier TEXT, ship_timestamp TIMESTAMP,
    promised_delivery TIMESTAMP, actual_delivery TIMESTAMP, status TEXT,
    delivery_days BIGINT, delay_days BIGINT
);
CREATE TABLE IF NOT EXISTS inventory_health (
    product_id TEXT, product_name TEXT, warehouse_id TEXT, current_stock BIGINT,
    reorder_level BIGINT, updated_at TEXT, inventory_status TEXT
);
CREATE TABLE IF NOT EXISTS delivery_performance (
    carrier TEXT, shipments BIGINT, avg_delivery_days DOUBLE PRECISION,
    avg_delay_days DOUBLE PRECISION, delayed_shipments BIGINT
);
