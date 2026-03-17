.PHONY: install test lint run docker-build docker-init docker-up docker-down clean

install:
	pip install -r requirements.txt

test:
	PYTHONPATH=. python3 -m pytest tests/ -v --tb=short

lint:
	ruff check src/ dags/ tests/ monitoring/

run:
	@echo "Running full pipeline against the live Open Brewery DB API..."
	@PYTHONPATH=. DATA_LAKE_BASE_PATH=./data python3 -c "\
import datetime; \
from src.bronze.fetch_breweries import fetch_and_persist_breweries; \
from src.silver.transform_breweries import transform_to_silver; \
from src.gold.aggregate_breweries import aggregate_to_gold; \
date = datetime.date.today().isoformat(); \
bronze = fetch_and_persist_breweries(execution_date=date); \
silver = transform_to_silver(bronze_file_path=bronze['output_path']); \
gold = aggregate_to_gold(execution_date=date); \
print(f\"\nDone. Bronze={bronze['record_count']} records | Silver={silver['record_count']} records | Gold={gold['row_count']} aggregation rows\"); \
print(f\"Data lake: ./data/\")"

docker-build:
	docker compose build

docker-init:
	docker compose up airflow-init

docker-up:
	docker compose up -d airflow-webserver airflow-scheduler
	@echo "Airflow UI: http://localhost:8080 (admin / admin)"

docker-down:
	docker compose down

clean:
	rm -rf data/bronze/breweries data/silver/breweries data/gold/breweries_by_type_location
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
