# Local Airflow + MinIO stack for the Benergy telemetry pipeline.
# Uses Docker via `docker compose`; the Docker daemon (or Docker Desktop) must be running.

COMPOSE ?= docker compose

.DEFAULT_GOAL := help

.PHONY: help build up down stop restart ps logs shell trigger dag-test clean

help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

build: ## Build the MinIO and Airflow images
	$(COMPOSE) build

up: ## Build and start the stack, then show container status
	$(COMPOSE) up -d --build
	$(COMPOSE) ps

down: ## Stop and remove the containers (keeps minio_data)
	$(COMPOSE) down

stop: ## Stop the containers without removing them
	$(COMPOSE) stop

restart: ## Restart the containers
	$(COMPOSE) restart

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Follow the last 100 log lines of all services
	$(COMPOSE) logs -f --tail=100

shell: ## Open a bash shell in the airflow container
	$(COMPOSE) exec airflow bash

trigger: ## Trigger the benergy_telemetry_pipeline DAG
	$(COMPOSE) exec airflow airflow dags trigger benergy_telemetry_pipeline

dag-test: ## Run the DAG synchronously for 2026-12-08
	$(COMPOSE) exec airflow airflow dags test benergy_telemetry_pipeline 2026-12-08

clean: ## DESTRUCTIVE: remove containers AND the minio_data volume (all bronze/silver/gold data is deleted)
	$(COMPOSE) down -v
