import os
import time
import uuid
from datetime import datetime, timezone

import requests

producer_url = os.getenv("PRODUCER_URL", "http://producer:8000")
clickhouse_url = os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123")
schema_registry_url = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
clickhouse_auth = (
    os.getenv("CLICKHOUSE_USER", "cinema"),
    os.getenv("CLICKHOUSE_PASSWORD", "cinema"),
)

event_id = str(uuid.uuid4())
user_id = f"integration-user-{event_id[:8]}"
payload = {
    "event_id": event_id,
    "user_id": user_id,
    "movie_id": "integration-movie",
    "event_type": "VIEW_STARTED",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "device_type": "DESKTOP",
    "session_id": str(uuid.uuid4()),
    "progress_seconds": 0,
}

versions = requests.get(
    f"{schema_registry_url}/subjects/movie-events-value/versions",
    timeout=10,
)
versions.raise_for_status()
assert versions.json(), "Avro schema has no registered versions"

response = requests.post(f"{producer_url}/events", json=payload, timeout=20)
response.raise_for_status()
assert response.json()["event_id"] == event_id

query = f"""
    SELECT event_id, user_id, movie_id, event_type, device_type, progress_seconds
    FROM cinema.movie_events
    WHERE event_id = toUUID('{event_id}')
    FORMAT JSONEachRow
"""

row = None
for _ in range(30):
    result = requests.post(
        clickhouse_url,
        params={"database": "cinema"},
        data=query.encode(),
        auth=clickhouse_auth,
        timeout=10,
    )
    result.raise_for_status()
    if result.text.strip():
        row = result.json()
        break
    time.sleep(1)

assert row is not None, "event did not reach ClickHouse within 30 seconds"
assert row["event_id"] == event_id
assert row["user_id"] == user_id
assert row["movie_id"] == "integration-movie"
assert row["event_type"] == "VIEW_STARTED"
assert row["device_type"] == "DESKTOP"
assert row["progress_seconds"] == 0

print(f"PASS: event {event_id} travelled Producer -> Kafka -> ClickHouse")
print(f"PASS: Schema Registry versions {versions.json()}")
