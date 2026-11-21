# Online Cinema Analytics — ДЗ5

Учебный pipeline аналитики онлайн-кинотеатра: события проходят через Kafka и Schema Registry в ClickHouse, отдельный сервис считает бизнес-метрики, сохраняет их в PostgreSQL, экспортирует в MinIO и показывает в Grafana.

```mermaid
flowchart LR
    Client[HTTP client] --> Producer[Movie Service / Producer]
    Producer -->|Avro, key=user_id| Kafka[Kafka cluster<br/>2 brokers]
    Registry[Schema Registry] --- Producer
    Registry --- ClickHouse
    Kafka -->|Kafka Engine| ClickHouse[(ClickHouse raw events)]
    ClickHouse --> Aggregator[Aggregation Service]
    Aggregator --> ClickHouseAggregates[(ClickHouse aggregates)]
    Aggregator --> Postgres[(PostgreSQL metrics)]
    Aggregator --> MinIO[(MinIO / S3)]
    ClickHouseAggregates --> Grafana[Grafana]
```

## Стек

- Python 3.12, FastAPI;
- Kafka KRaft: 2 брокера;
- Confluent-compatible Schema Registry (Karapace) и Avro;
- ClickHouse: Kafka Engine, Materialized View, MergeTree;
- PostgreSQL;
- Grafana с ClickHouse datasource;
- MinIO как S3-совместимое хранилище;
- Docker Compose.

Используются зафиксированные MinIO-образы из официального legacy namespace Bitnami, потому что исходные публичные образы MinIO были удалены из Docker Hub.

## Запуск

Нужен только Docker Desktop.

```bash
docker compose up -d --build
```

Проверка:

```bash
docker compose ps
curl http://localhost:8100/health
curl http://localhost:8101/health
```

Первый запуск занимает несколько минут: Docker скачивает Kafka, ClickHouse, Grafana и устанавливает Grafana plugin.

Адреса:

| Компонент | Адрес |
|---|---|
| Producer API / Swagger | <http://localhost:8100/docs> |
| Aggregation API / Swagger | <http://localhost:8101/docs> |
| Schema Registry | <http://localhost:8085> |
| ClickHouse HTTP | <http://localhost:8123> |
| Grafana | <http://localhost:3000> (`admin` / `admin`) |
| MinIO API | <http://localhost:9002> |
| MinIO Console | <http://localhost:9003> (`minio` / `minio123`) |
| PostgreSQL | `localhost:5434` |

Остановка:

```bash
docker compose down
```

Полный сброс данных:

```bash
docker compose down -v
```

## Быстрая демонстрация

После запуска:

```bash
./scripts/demo.sh
```

Скрипт:

1. показывает зарегистрированную Avro-схему;
2. проверяет 3 партиции и replication factor 2;
3. генерирует реалистичные события за 8 дней;
4. ждёт их появления в ClickHouse;
5. пересчитывает метрики за каждую дату;
6. показывает агрегаты в ClickHouse и PostgreSQL;
7. показывает JSON-файлы в MinIO;
8. выводит адрес Grafana.

## Интеграционный тест

Тест полностью воспроизводим и сам поднимает pipeline:

```bash
./scripts/integration-test.sh
```

Он создаёт уникальное событие через HTTP Producer, проверяет версию схемы в Schema Registry, ждёт ingestion и сверяет все поля в ClickHouse. Уникальный `event_id` изолирует повторные запуски.

## 1. Kafka topic и Avro-схема

Схема: [`producer/schema/movie_event.avsc`](producer/schema/movie_event.avsc).

Поля:

- `event_id` — UUID;
- `user_id`, `movie_id`, `session_id`;
- `event_type` — Avro enum;
- `timestamp` — `timestamp-millis` в UTC;
- `device_type` — Avro enum;
- `progress_seconds`.

Producer автоматически регистрирует subject `movie-events-value`. Сейчас это версия 1; при совместимом изменении Registry создаст следующую версию.

Topic создаётся автоматически:

- имя `movie-events`;
- 3 партиции;
- replication factor 2;
- `min.insync.replicas=1`.

Ключ партиционирования — `user_id`. Поэтому события одного пользователя попадают в одну партицию и сохраняют порядок. Это важно для цепочки `VIEW_STARTED → VIEW_PAUSED → VIEW_RESUMED → VIEW_FINISHED` и пользовательской аналитики.

Проверка:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092 \
  --describe --topic movie-events

curl http://localhost:8085/subjects/movie-events-value/versions
```

## 2. Producer

### Приём одного события

```bash
curl -X POST http://localhost:8100/events \
  -H 'Content-Type: application/json' \
  -d '{
    "user_id": "user-demo",
    "movie_id": "movie-01",
    "event_type": "VIEW_STARTED",
    "timestamp": "2026-11-21T12:00:00Z",
    "device_type": "TV",
    "session_id": "session-demo",
    "progress_seconds": 0
  }'
```

`event_id` можно не указывать: сервис создаст UUID. FastAPI/Pydantic валидирует JSON до отправки.

Kafka-настройки Producer:

- `acks=all`;
- idempotent producer;
- до 5 попыток с exponential backoff;
- ключ сообщения `user_id`;
- логирование ID, типа и времени.

### Генератор

```bash
curl -X POST 'http://localhost:8100/generate?users=24&days=8'
```

Для каждой сессии сначала создаётся `VIEW_STARTED`, затем pause/resume; часть просмотров завершается, часть пользователь бросает. `progress_seconds` не уменьшается. Часть пользователей возвращается в D1 и D7, поэтому retention можно увидеть в Grafana.

Фоновый режим включается переменной:

```text
GENERATOR_ENABLED=true
GENERATOR_INTERVAL_SECONDS=30
```

## 3. ClickHouse ingestion

Миграция: [`clickhouse/init/001_pipeline.sql`](clickhouse/init/001_pipeline.sql).

Таблицы:

- `movie_events_kafka` — Kafka Engine + `AvroConfluent`;
- `movie_events_mv` — Materialized View;
- `movie_events` — постоянное MergeTree-хранилище;
- `daily_metrics`, `daily_top_movies`, `retention_cohorts` — материализованные агрегаты.

Raw-таблица партиционируется по месяцу события и сортируется по `(date, user_id, event_time, event_id)`. Такой порядок подходит для дневных метрик и пользовательской активности.

```bash
docker compose exec clickhouse clickhouse-client \
  --user cinema --password cinema --database cinema \
  --query 'SELECT event_type, count() FROM movie_events GROUP BY event_type'
```

## 4. Aggregation Service

Сервис является отдельным контейнером и читает raw-события напрямую из ClickHouse, а не из Kafka.

Ручной пересчёт:

```bash
curl -X POST http://localhost:8101/aggregate/2026-11-21
```

Пересчёт вместе с S3-экспортом:

```bash
curl -X POST http://localhost:8101/cycle/2026-11-21
```

Интервал scheduler настраивается:

```text
AGGREGATION_INTERVAL_SECONDS=300
```

Каждый цикл пересчитывает последние 8 когорт, чтобы обновлялись D1/D7 и Day 0–7,
после чего экспортирует метрики за вчера. В лог пишутся дата, количество
обработанных событий, число метрик и длительность.

### Метрики

| Метрика | Формула |
|---|---|
| DAU | `uniqExact(user_id)` |
| Среднее время | `avgIf(progress_seconds, event_type='VIEW_FINISHED')` |
| Топ фильмов | `countIf(event_type='VIEW_STARTED') GROUP BY movie_id` |
| Конверсия | `VIEW_FINISHED / VIEW_STARTED` |
| Retention D1/D7 | доля пользователей когорты с активностью через 1/7 дней |
| Cohort Day 0–7 | возвращаемость каждой дневной когорты по дням жизни |

Результаты сначала записываются в отдельные ClickHouse-таблицы, затем через PostgreSQL UPSERT попадают в `metric_values`. Повторный расчёт обновляет строки с тем же `(date, metric, dimension)`.

## 5. Grafana

Datasource и dashboard provisioned автоматически из папки `grafana/`.

Dashboard **Online Cinema Analytics** содержит:

- `Retention Cohort Heatmap (Day 0–7)`;
- `Daily Active Users`;
- `View Completion Conversion`;
- `Top Movies`.

Все панели используют таблицы агрегатов, а не raw-события.

## 6. Экспорт в S3

Ручной экспорт:

```bash
curl -X POST http://localhost:8101/export/2026-11-21
```

Файл:

```text
s3://movie-analytics/daily/2026-11-21/aggregates.json
```

Повторная выгрузка использует тот же key и перезаписывает объект. В файл попадают дата, название метрики, dimension, значение и время расчёта.

Проверка:

```bash
docker compose --profile tools run --rm minio-client
```

При ошибке автоматический цикл логирует её и повторяет работу на следующем запуске scheduler.

## 7. Отказоустойчивость Kafka

Kafka работает в KRaft-режиме:

- 2 broker/controller-ноды;
- общий cluster ID;
- quorum из двух controller;
- topic RF=2;
- ISR минимум 1;
- health checks у Kafka, Schema Registry и остальных постоянных компонентов.

Это минимальная учебная конфигурация. В production для устойчивого controller quorum потребовалось бы нечётное число controller, обычно 3.

## Соответствие критериям

| Баллы | Реализация |
|---|---|
| 1 | Avro, Schema Registry, 3 partitions, `user_id` key |
| 2 | HTTP Producer, validation, realistic generator, acks/retry/logs |
| 3 | ClickHouse Kafka Engine → MV → MergeTree |
| 4 | повторяемый integration test одной командой |
| 5–7 | отдельный scheduler-service, все метрики, CH materialization, PG UPSERT |
| 8 | provisioned Grafana cohort heatmap + 3 панели |
| 9 | MinIO, автоматический и ручной idempotent export |
| 10 | два Kafka broker, RF2, minISR1 и health checks |

## Структура

```text
producer/                 HTTP API, generator, Avro producer
aggregation-service/      scheduler, metrics, PostgreSQL, S3
clickhouse/init/          ingestion and aggregate tables
postgres/init/            metric_values migration
grafana/                  datasource and dashboard provisioning
tests/                    integration test container
scripts/                  demo and one-command test
docker-compose.yml        complete infrastructure
```

## Учебные ограничения

- два combined broker/controller подходят условию, но production quorum обычно состоит из трёх controller;
- используется один ClickHouse node и один PostgreSQL node;
- авторизация упрощена локальными учебными паролями;
- нет TLS и отдельного secret manager;
- `ReplacingMergeTree` удаляет старые версии асинхронно, поэтому dashboard использует `argMax(..., computed_at)`.
