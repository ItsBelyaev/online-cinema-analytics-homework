CREATE TABLE IF NOT EXISTS metric_values (
    metric_date DATE NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    dimension VARCHAR(200) NOT NULL DEFAULT 'all',
    metric_value NUMERIC(20, 6) NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (metric_date, metric_name, dimension)
);

CREATE INDEX IF NOT EXISTS idx_metric_values_name_date
    ON metric_values(metric_name, metric_date DESC);
