CREATE DATABASE IF NOT EXISTS cinema;

CREATE TABLE IF NOT EXISTS cinema.movie_events
(
    event_id UUID,
    user_id String,
    movie_id String,
    event_type LowCardinality(String),
    event_time DateTime64(3, 'UTC'),
    device_type LowCardinality(String),
    session_id String,
    progress_seconds UInt32,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (toDate(event_time), user_id, event_time, event_id);

CREATE TABLE IF NOT EXISTS cinema.movie_events_kafka
(
    event_id String,
    user_id String,
    movie_id String,
    event_type String,
    timestamp DateTime64(3, 'UTC'),
    device_type String,
    session_id String,
    progress_seconds Int32
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-1:9092,kafka-2:9092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'clickhouse-movie-events-v1',
    kafka_format = 'AvroConfluent',
    kafka_num_consumers = 2,
    kafka_thread_per_consumer = 1,
    kafka_handle_error_mode = 'stream',
    format_avro_schema_registry_url = 'http://schema-registry:8081';

CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.movie_events_mv
TO cinema.movie_events
AS
SELECT
    toUUID(event_id) AS event_id,
    user_id,
    movie_id,
    event_type,
    timestamp AS event_time,
    device_type,
    session_id,
    toUInt32(progress_seconds) AS progress_seconds,
    now64(3) AS ingested_at
FROM cinema.movie_events_kafka;

CREATE TABLE IF NOT EXISTS cinema.daily_metrics
(
    metric_date Date,
    metric_name LowCardinality(String),
    metric_value Float64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(metric_date)
ORDER BY (metric_date, metric_name);

CREATE TABLE IF NOT EXISTS cinema.daily_top_movies
(
    metric_date Date,
    movie_id String,
    views UInt64,
    rank UInt16,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(metric_date)
ORDER BY (metric_date, movie_id);

CREATE TABLE IF NOT EXISTS cinema.retention_cohorts
(
    cohort_date Date,
    day_number UInt8,
    cohort_size UInt64,
    returned_users UInt64,
    retention_rate Float64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(cohort_date)
ORDER BY (cohort_date, day_number);
