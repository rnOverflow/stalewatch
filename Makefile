.PHONY: up down test report

up:
	docker compose up -d --build --wait
	@echo "Stalewatch: http://localhost:$${STALEWATCH_PORT:-8000}"

down:
	docker compose down

# Tests and the report reset Postgres and Redis, so they stop the running app first.
test:
	docker compose stop app
	docker compose run --rm app pytest

report:
	docker compose stop app
	docker compose run --rm app python -m scripts.report
