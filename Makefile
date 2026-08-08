.PHONY: up down logs run test lint fmt psql clean

up:            ## Поднять Postgres + Airflow (логин airflow / airflow)
	docker compose up -d --build

down:          ## Остановить всё
	docker compose down

logs:
	docker compose logs -f airflow-scheduler airflow-webserver

run:           ## Прогнать пайплайн локально, без Airflow
	python scripts/run_pipeline.py --days 2

test:
	pytest -v

lint:
	ruff check .

fmt:
	ruff format .

psql:
	docker compose exec postgres psql -U weather -d weather

clean:
	docker compose down -v
