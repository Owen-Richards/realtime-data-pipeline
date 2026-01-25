-- Initialize PostgreSQL database for pipeline metadata

-- Create schemas
CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Aggregation state table (for recovery)
CREATE TABLE IF NOT EXISTS metadata.aggregation_state (
    id SERIAL PRIMARY KEY,
    aggregation_name VARCHAR(100) NOT NULL UNIQUE,
    last_window_start TIMESTAMP WITH TIME ZONE,
    last_window_end TIMESTAMP WITH TIME ZONE,
    last_offset BIGINT,
    checkpoint_data JSONB,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Job runs history
CREATE TABLE IF NOT EXISTS metadata.job_runs (
    id SERIAL PRIMARY KEY,
    job_name VARCHAR(100) NOT NULL,
    start_time TIMESTAMP WITH TIME ZONE NOT NULL,
    end_time TIMESTAMP WITH TIME ZONE,
    status VARCHAR(20) NOT NULL DEFAULT 'running',
    records_processed BIGINT DEFAULT 0,
    error_message TEXT,
    metadata JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Create index for job lookups
CREATE INDEX IF NOT EXISTS idx_job_runs_name_time ON metadata.job_runs(job_name, start_time DESC);

-- Data quality metrics
CREATE TABLE IF NOT EXISTS metadata.data_quality_metrics (
    id SERIAL PRIMARY KEY,
    check_name VARCHAR(100) NOT NULL,
    check_time TIMESTAMP WITH TIME ZONE NOT NULL,
    table_name VARCHAR(100),
    passed BOOLEAN NOT NULL,
    metric_value DOUBLE PRECISION,
    threshold_value DOUBLE PRECISION,
    details JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Hourly aggregated metrics (materialized)
CREATE TABLE IF NOT EXISTS analytics.hourly_metrics (
    id SERIAL PRIMARY KEY,
    hour_start TIMESTAMP WITH TIME ZONE NOT NULL,
    dimension_type VARCHAR(50) NOT NULL,
    dimension_value VARCHAR(100) NOT NULL,
    order_count BIGINT NOT NULL DEFAULT 0,
    total_revenue DECIMAL(15, 2) NOT NULL DEFAULT 0,
    avg_order_value DECIMAL(10, 2) NOT NULL DEFAULT 0,
    unique_customers BIGINT NOT NULL DEFAULT 0,
    new_customers BIGINT NOT NULL DEFAULT 0,
    total_items BIGINT NOT NULL DEFAULT 0,
    total_discount DECIMAL(15, 2) NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(hour_start, dimension_type, dimension_value)
);

-- Create index for time-based queries
CREATE INDEX IF NOT EXISTS idx_hourly_metrics_time ON analytics.hourly_metrics(hour_start DESC);
CREATE INDEX IF NOT EXISTS idx_hourly_metrics_dimension ON analytics.hourly_metrics(dimension_type, dimension_value);

-- Daily aggregated metrics
CREATE TABLE IF NOT EXISTS analytics.daily_metrics (
    id SERIAL PRIMARY KEY,
    day_start DATE NOT NULL,
    dimension_type VARCHAR(50) NOT NULL,
    dimension_value VARCHAR(100) NOT NULL,
    order_count BIGINT NOT NULL DEFAULT 0,
    total_revenue DECIMAL(15, 2) NOT NULL DEFAULT 0,
    avg_order_value DECIMAL(10, 2) NOT NULL DEFAULT 0,
    unique_customers BIGINT NOT NULL DEFAULT 0,
    new_customers BIGINT NOT NULL DEFAULT 0,
    total_items BIGINT NOT NULL DEFAULT 0,
    total_discount DECIMAL(15, 2) NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(day_start, dimension_type, dimension_value)
);

-- Top products tracking
CREATE TABLE IF NOT EXISTS analytics.top_products (
    id SERIAL PRIMARY KEY,
    period_start TIMESTAMP WITH TIME ZONE NOT NULL,
    period_type VARCHAR(20) NOT NULL, -- 'hourly', 'daily', 'weekly'
    product_id VARCHAR(50) NOT NULL,
    product_name VARCHAR(200),
    category VARCHAR(100),
    quantity_sold BIGINT NOT NULL DEFAULT 0,
    total_revenue DECIMAL(15, 2) NOT NULL DEFAULT 0,
    order_count BIGINT NOT NULL DEFAULT 0,
    rank INTEGER,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_top_products_period ON analytics.top_products(period_start DESC, period_type);

-- Alert history
CREATE TABLE IF NOT EXISTS metadata.alert_history (
    id SERIAL PRIMARY KEY,
    alert_name VARCHAR(100) NOT NULL,
    severity VARCHAR(20) NOT NULL, -- 'info', 'warning', 'critical'
    fired_at TIMESTAMP WITH TIME ZONE NOT NULL,
    resolved_at TIMESTAMP WITH TIME ZONE,
    message TEXT,
    labels JSONB,
    annotations JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_alert_history_time ON metadata.alert_history(fired_at DESC);
CREATE INDEX IF NOT EXISTS idx_alert_history_severity ON metadata.alert_history(severity, fired_at DESC);

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA metadata TO pipeline;
GRANT ALL PRIVILEGES ON SCHEMA analytics TO pipeline;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA metadata TO pipeline;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA analytics TO pipeline;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA metadata TO pipeline;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA analytics TO pipeline;
