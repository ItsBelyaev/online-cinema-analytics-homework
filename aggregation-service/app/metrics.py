import logging
import math
import time
from datetime import date, datetime, timezone

from .storage import clickhouse_client, upsert_postgres

log = logging.getLogger(__name__)


def _finite(value) -> float:
    result = float(value or 0.0)
    return result if math.isfinite(result) else 0.0


def calculate_metrics(metric_date: date) -> dict:
    started = time.monotonic()
    log.info("aggregation started date=%s", metric_date)
    client = clickhouse_client()
    date_text = metric_date.isoformat()

    summary = client.query(
        f"""
        SELECT
            uniqExact(user_id) AS dau,
            avgIf(toFloat64(progress_seconds), event_type = 'VIEW_FINISHED') AS avg_watch_seconds,
            countIf(event_type = 'VIEW_STARTED') AS starts,
            countIf(event_type = 'VIEW_FINISHED') AS finishes
        FROM movie_events
        WHERE toDate(event_time) = toDate('{date_text}')
        """
    ).first_row
    dau, average_watch, starts, finishes = summary
    conversion = float(finishes) / float(starts) if starts else 0.0

    top_movies = client.query(
        f"""
        SELECT movie_id, countIf(event_type = 'VIEW_STARTED') AS views
        FROM movie_events
        WHERE toDate(event_time) = toDate('{date_text}')
        GROUP BY movie_id
        HAVING views > 0
        ORDER BY views DESC, movie_id
        LIMIT 10
        """
    ).result_rows

    cohort_size = client.query(
        f"""
        SELECT uniqExact(user_id)
        FROM
        (
            SELECT user_id, min(toDate(event_time)) AS cohort_date
            FROM movie_events
            WHERE event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
            GROUP BY user_id
        )
        WHERE cohort_date = toDate('{date_text}')
        """
    ).first_row[0]

    retention_rows = client.query(
        f"""
        WITH
            first_activity AS
            (
                SELECT user_id, min(toDate(event_time)) AS cohort_date
                FROM movie_events
                WHERE event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
                GROUP BY user_id
            ),
            cohort AS
            (
                SELECT user_id, cohort_date
                FROM first_activity
                WHERE cohort_date = toDate('{date_text}')
            ),
            activity AS
            (
                SELECT DISTINCT user_id, toDate(event_time) AS activity_date
                FROM movie_events
                WHERE event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
            )
        SELECT
            toUInt8(dateDiff('day', cohort.cohort_date, activity.activity_date)) AS day_number,
            uniqExact(activity.user_id) AS returned_users
        FROM cohort
        INNER JOIN activity USING (user_id)
        WHERE activity.activity_date BETWEEN cohort.cohort_date AND cohort.cohort_date + INTERVAL 7 DAY
        GROUP BY day_number
        ORDER BY day_number
        """
    ).result_rows
    returned_by_day = {int(day): int(users) for day, users in retention_rows}
    retention = [
        {
            "day": day,
            "cohort_size": int(cohort_size),
            "returned_users": returned_by_day.get(day, 0),
            "rate": returned_by_day.get(day, 0) / int(cohort_size) if cohort_size else 0.0,
        }
        for day in range(8)
    ]

    computed_at = datetime.now(timezone.utc)
    daily = [
        [metric_date, "dau", _finite(dau), computed_at],
        [metric_date, "average_watch_seconds", _finite(average_watch), computed_at],
        [metric_date, "view_conversion", _finite(conversion), computed_at],
        [metric_date, "retention_d1", retention[1]["rate"], computed_at],
        [metric_date, "retention_d7", retention[7]["rate"], computed_at],
    ]
    client.insert(
        "daily_metrics",
        daily,
        column_names=["metric_date", "metric_name", "metric_value", "computed_at"],
    )
    if top_movies:
        client.insert(
            "daily_top_movies",
            [
                [metric_date, movie_id, int(views), rank, computed_at]
                for rank, (movie_id, views) in enumerate(top_movies, start=1)
            ],
            column_names=["metric_date", "movie_id", "views", "rank", "computed_at"],
        )
    client.insert(
        "retention_cohorts",
        [
            [metric_date, row["day"], row["cohort_size"], row["returned_users"], row["rate"], computed_at]
            for row in retention
        ],
        column_names=[
            "cohort_date",
            "day_number",
            "cohort_size",
            "returned_users",
            "retention_rate",
            "computed_at",
        ],
    )

    postgres_rows = [
        (metric_date, name, "all", value, computed_at)
        for _, name, value, _ in daily
    ]
    postgres_rows.extend(
        (metric_date, "top_movie_views", movie_id, int(views), computed_at)
        for movie_id, views in top_movies
    )
    postgres_rows.extend(
        (metric_date, "retention_cohort", f"day_{row['day']}", row["rate"], computed_at)
        for row in retention
    )
    upsert_postgres(postgres_rows)

    processed = client.query(
        f"SELECT count() FROM movie_events WHERE toDate(event_time) = toDate('{date_text}')"
    ).first_row[0]
    duration = time.monotonic() - started
    log.info(
        "aggregation completed date=%s processed=%s metrics=%s duration_seconds=%.3f",
        metric_date,
        processed,
        len(postgres_rows),
        duration,
    )
    return {
        "date": date_text,
        "processed_events": int(processed),
        "metrics_written": len(postgres_rows),
        "duration_seconds": round(duration, 3),
        "dau": int(dau),
        "average_watch_seconds": _finite(average_watch),
        "conversion": conversion,
        "retention_d1": retention[1]["rate"],
        "retention_d7": retention[7]["rate"],
    }
