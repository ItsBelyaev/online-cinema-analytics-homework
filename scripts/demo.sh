#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

pretty() {
  python3 -m json.tool
}

section() {
  printf '\n\033[1;34m%s\033[0m\n' "$1"
}

section "1. Контейнеры"
docker compose ps

section "2. Schema Registry: зарегистрированная Avro-схема"
curl -fsS http://localhost:8085/subjects/movie-events-value/versions | pretty

section "3. Kafka topic: 3 партиции, replication factor 2"
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092 \
  --describe --topic movie-events

section "4. Генерация реалистичных событий за 8 дней"
BEFORE_COUNT="$(docker compose exec -T clickhouse clickhouse-client \
  --user cinema --password cinema --database cinema \
  --query 'SELECT count() FROM movie_events')"
GENERATION_JSON="$(curl -fsS -X POST 'http://localhost:8100/generate?users=24&days=8')"
printf '%s\n' "$GENERATION_JSON" | pretty
PUBLISHED="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["published_events"])' <<<"$GENERATION_JSON")"
TARGET_COUNT=$((BEFORE_COUNT + PUBLISHED))

section "5. Ожидание ingestion Kafka -> ClickHouse"
COUNT=0
for _ in {1..30}; do
  COUNT="$(docker compose exec -T clickhouse clickhouse-client \
    --user cinema --password cinema --database cinema \
    --query 'SELECT count() FROM movie_events')"
  if [ "$COUNT" -ge "$TARGET_COUNT" ]; then
    echo "raw events: $COUNT"
    break
  fi
  sleep 1
done
if [ "$COUNT" -lt "$TARGET_COUNT" ]; then
  echo "В ClickHouse появилось $COUNT событий, ожидалось не меньше $TARGET_COUNT" >&2
  exit 1
fi

section "6. Ручной пересчёт и экспорт метрик за последние 8 дней"
while IFS= read -r METRIC_DATE; do
  echo "date=$METRIC_DATE"
  curl -fsS -X POST "http://localhost:8101/cycle/$METRIC_DATE" | pretty
done < <(python3 - <<'PY'
from datetime import datetime, timedelta, timezone
today = datetime.now(timezone.utc).date()
for offset in range(7, -1, -1):
    print(today - timedelta(days=offset))
PY
)

section "7. Материализованные агрегаты в ClickHouse"
docker compose exec -T clickhouse clickhouse-client \
  --user cinema --password cinema --database cinema \
  --query "SELECT metric_date, metric_name, round(argMax(metric_value, computed_at), 3) value FROM daily_metrics GROUP BY metric_date, metric_name ORDER BY metric_date, metric_name FORMAT PrettyCompact"

section "8. Идемпотентные готовые метрики в PostgreSQL"
docker compose exec -T postgres psql -U analytics -d analytics -c \
  "SELECT metric_date, metric_name, dimension, round(metric_value, 3) AS value FROM metric_values ORDER BY metric_date DESC, metric_name, dimension LIMIT 30;"

section "9. Файлы в S3/MinIO"
docker compose --profile tools run --rm minio-client

section "10. Grafana"
echo "http://localhost:3000  login: admin  password: admin"
echo "Dashboard: Online Cinema / Online Cinema Analytics"
