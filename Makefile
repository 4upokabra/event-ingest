.PHONY: up down logs test lint fmt bench

up:  ## Build and start the whole stack
	cp -n .env.example .env || true
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f api worker

test:
	pytest -q

lint:
	ruff check .
	ruff format --check .
	mypy app

fmt:
	ruff format .
	ruff check --fix .

bench: up
	./scripts/bench.sh
	python scripts/report.py results
