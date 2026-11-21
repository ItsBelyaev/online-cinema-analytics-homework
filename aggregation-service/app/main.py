import logging
import os
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import FastAPI, HTTPException

from .metrics import calculate_metrics
from .settings import settings
from .storage import clickhouse_client, export_metrics

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger(__name__)
scheduler = BackgroundScheduler(timezone="UTC")


def scheduled_cycle() -> None:
    today = datetime.now(timezone.utc).date()
    yesterday = today - timedelta(days=1)
    try:
        # Retention of an old cohort changes when users return on Day 1..7,
        # therefore the recent cohorts must be recalculated, not only yesterday.
        for days_ago in range(8, 0, -1):
            calculate_metrics(today - timedelta(days=days_ago))
        export_metrics(yesterday)
    except Exception:
        log.exception("scheduled cycle failed; it will retry on the next run")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    scheduler.add_job(
        scheduled_cycle,
        "interval",
        seconds=settings.schedule_seconds,
        id="daily-aggregation",
        replace_existing=True,
        next_run_time=datetime.now(timezone.utc) + timedelta(seconds=15),
    )
    scheduler.start()
    log.info("scheduler started interval_seconds=%s", settings.schedule_seconds)
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(title="Cinema Aggregation Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    try:
        clickhouse_client().command("SELECT 1")
        return {"status": "ok"}
    except Exception as error:
        raise HTTPException(status_code=503, detail="ClickHouse unavailable") from error


@app.post("/aggregate/{metric_date}")
def aggregate(metric_date: date) -> dict:
    try:
        return calculate_metrics(metric_date)
    except Exception as error:
        log.exception("manual aggregation failed date=%s", metric_date)
        raise HTTPException(status_code=500, detail="aggregation failed") from error


@app.post("/export/{metric_date}")
def export(metric_date: date) -> dict:
    try:
        return export_metrics(metric_date)
    except Exception as error:
        log.exception("manual export failed date=%s", metric_date)
        raise HTTPException(status_code=500, detail="export failed") from error


@app.post("/cycle/{metric_date}")
def cycle(metric_date: date) -> dict:
    try:
        aggregation = calculate_metrics(metric_date)
        exported = export_metrics(metric_date)
        return {"aggregation": aggregation, "export": exported}
    except Exception as error:
        log.exception("manual cycle failed date=%s", metric_date)
        raise HTTPException(status_code=500, detail="cycle failed") from error
