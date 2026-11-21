import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    clickhouse_host: str = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    clickhouse_port: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    clickhouse_user: str = os.getenv("CLICKHOUSE_USER", "cinema")
    clickhouse_password: str = os.getenv("CLICKHOUSE_PASSWORD", "cinema")
    clickhouse_database: str = os.getenv("CLICKHOUSE_DATABASE", "cinema")
    postgres_dsn: str = os.getenv(
        "POSTGRES_DSN",
        "postgresql://analytics:analytics@postgres:5432/analytics",
    )
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "minio")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "minio123")
    minio_bucket: str = os.getenv("MINIO_BUCKET", "movie-analytics")
    schedule_seconds: int = int(os.getenv("AGGREGATION_INTERVAL_SECONDS", "300"))


settings = Settings()
