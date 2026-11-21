import json
import logging
import time
from datetime import date, datetime
from decimal import Decimal

import boto3
import clickhouse_connect
import psycopg
from botocore.client import Config

from .settings import settings

log = logging.getLogger(__name__)


def clickhouse_client():
    return clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database=settings.clickhouse_database,
    )


def upsert_postgres(rows: list[tuple]) -> None:
    if not rows:
        return
    metric_date = rows[0][0]
    sql = """
        INSERT INTO metric_values
            (metric_date, metric_name, dimension, metric_value, computed_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (metric_date, metric_name, dimension)
        DO UPDATE SET metric_value = EXCLUDED.metric_value,
                      computed_at = EXCLUDED.computed_at
    """
    last_error = None
    for attempt in range(1, 4):
        try:
            with psycopg.connect(settings.postgres_dsn) as connection:
                with connection.cursor() as cursor:
                    cursor.execute("DELETE FROM metric_values WHERE metric_date = %s", (metric_date,))
                    cursor.executemany(sql, rows)
            return
        except psycopg.Error as error:
            last_error = error
            delay = 0.5 * (2 ** (attempt - 1))
            log.warning("PostgreSQL write failed attempt=%s delay=%.1f", attempt, delay)
            time.sleep(delay)
    raise RuntimeError("PostgreSQL write failed") from last_error


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def export_metrics(metric_date: date) -> dict:
    with psycopg.connect(settings.postgres_dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT metric_date, metric_name, dimension, metric_value, computed_at
                FROM metric_values
                WHERE metric_date = %s
                ORDER BY metric_name, dimension
                """,
                (metric_date,),
            )
            records = cursor.fetchall()

    payload = [
        {
            "metric_date": row[0].isoformat(),
            "metric_name": row[1],
            "dimension": row[2],
            "metric_value": float(row[3]) if isinstance(row[3], Decimal) else row[3],
            "computed_at": row[4].isoformat(),
        }
        for row in records
    ]
    client = s3_client()
    try:
        client.head_bucket(Bucket=settings.minio_bucket)
    except Exception:
        client.create_bucket(Bucket=settings.minio_bucket)

    key = f"daily/{metric_date.isoformat()}/aggregates.json"
    client.put_object(
        Bucket=settings.minio_bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode(),
        ContentType="application/json",
    )
    log.info("export completed date=%s records=%s key=%s", metric_date, len(payload), key)
    return {"bucket": settings.minio_bucket, "key": key, "records": len(payload)}
