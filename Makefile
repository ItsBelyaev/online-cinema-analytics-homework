.PHONY: up down reset test demo logs

up:
	docker compose up -d --build

down:
	docker compose down

reset:
	docker compose down -v

test:
	./scripts/integration-test.sh

demo:
	./scripts/demo.sh

logs:
	docker compose logs -f producer aggregation-service clickhouse
