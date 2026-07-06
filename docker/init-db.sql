-- ─────────────────────────────────────────────────────────────
--  TimescaleDB Schema — Sparkplug B Device Metrics
-- ─────────────────────────────────────────────────────────────

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Main metrics table
CREATE TABLE IF NOT EXISTS device_metrics (
    time        TIMESTAMPTZ     NOT NULL,
    group_id    TEXT            NOT NULL,
    edge_node   TEXT            NOT NULL,
    device_id   TEXT            NOT NULL,
    metric_name TEXT            NOT NULL,
    value_float DOUBLE PRECISION,
    value_bool  BOOLEAN,
    value_int   BIGINT,
    value_str   TEXT,
    datatype    TEXT
);

-- Convert to hypertable (time-series optimised)
SELECT create_hypertable('device_metrics', 'time', if_not_exists => TRUE);

-- Indexes for fast device/metric queries
CREATE INDEX IF NOT EXISTS idx_device_metrics_device
    ON device_metrics (group_id, edge_node, device_id, time DESC);

CREATE INDEX IF NOT EXISTS idx_device_metrics_name
    ON device_metrics (metric_name, time DESC);

-- Device state registry — tracks online/offline
CREATE TABLE IF NOT EXISTS device_state (
    group_id    TEXT        NOT NULL,
    edge_node   TEXT        NOT NULL,
    device_id   TEXT,
    state       TEXT        NOT NULL,  -- 'ONLINE' | 'OFFLINE'
    last_seen   TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (group_id, edge_node, COALESCE(device_id, ''))
);

-- Continuous aggregate: per-minute average (auto-refreshes)
CREATE MATERIALIZED VIEW IF NOT EXISTS metrics_per_minute
WITH (timescaledb.continuous) AS
    SELECT
        time_bucket('1 minute', time) AS bucket,
        group_id,
        edge_node,
        device_id,
        metric_name,
        AVG(value_float)  AS avg_value,
        MIN(value_float)  AS min_value,
        MAX(value_float)  AS max_value,
        COUNT(*)          AS sample_count
    FROM device_metrics
    WHERE value_float IS NOT NULL
    GROUP BY bucket, group_id, edge_node, device_id, metric_name
WITH NO DATA;

-- Seed some test data for Grafana dashboard
INSERT INTO device_metrics (time, group_id, edge_node, device_id, metric_name, value_float, datatype)
SELECT
    NOW() - (i || ' seconds')::interval,
    'Factory-A',
    'PLC-Line1',
    'TempSensor-01',
    'Temperature',
    68 + random() * 10,
    'FLOAT'
FROM generate_series(1, 60) AS s(i);

INSERT INTO device_metrics (time, group_id, edge_node, device_id, metric_name, value_float, datatype)
SELECT
    NOW() - (i || ' seconds')::interval,
    'Factory-A',
    'PLC-Line1',
    'TempSensor-01',
    'Humidity',
    40 + random() * 20,
    'FLOAT'
FROM generate_series(1, 60) AS s(i);
