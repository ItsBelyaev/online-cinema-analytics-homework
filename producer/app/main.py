import asyncio
import logging
import os
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException, Query

from .generator import generate_events
from .kafka import MovieEventProducer
from .models import GenerateResponse, MovieEvent, PublishResponse

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger(__name__)

producer: MovieEventProducer | None = None


async def periodic_generator() -> None:
    interval = int(os.getenv("GENERATOR_INTERVAL_SECONDS", "30"))
    while True:
        assert producer is not None
        count = await asyncio.to_thread(generate_events, producer, 5, 8)
        log.info("automatic generator published_events=%s", count)
        await asyncio.sleep(interval)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global producer
    producer = MovieEventProducer()
    task = None
    if os.getenv("GENERATOR_ENABLED", "false").lower() == "true":
        task = asyncio.create_task(periodic_generator())
    yield
    if task:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="Movie Event Producer", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/events", response_model=PublishResponse, status_code=202)
def publish_event(event: MovieEvent) -> PublishResponse:
    try:
        assert producer is not None
        producer.publish(event)
        return PublishResponse(event_id=event.event_id)
    except Exception as error:
        log.exception("event publication failed event_id=%s", event.event_id)
        raise HTTPException(status_code=503, detail="Kafka publication failed") from error


@app.post("/generate", response_model=GenerateResponse)
def generate(
    users: int = Query(default=20, ge=1, le=200),
    days: int = Query(default=8, ge=1, le=30),
) -> GenerateResponse:
    try:
        assert producer is not None
        published = generate_events(producer, users, days)
        return GenerateResponse(published_events=published, users=users, days=days)
    except Exception as error:
        log.exception("synthetic generation failed")
        raise HTTPException(status_code=503, detail="generation failed") from error
