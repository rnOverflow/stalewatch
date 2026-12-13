.PHONY: up down test

up:
	docker compose up -d --build --wait
	@echo "Stalewatch: http://localhost:$${STALEWATCH_PORT:-8000}"

down:
	docker compose down

test:
	docker compose run --rm app pytest
