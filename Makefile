# Local Airflow + MinIO stack for the Benergy telemetry pipeline.
# Rootless podman is auto-detected: its docker-compatible API socket is used via
# DOCKER_HOST, and the socket unit is started before any compose call.

PODMAN := $(shell command -v podman 2>/dev/null)
COMPOSE ?= docker compose

ifeq ($(strip $(PODMAN)),)
PODMAN_DEPS :=
else
export DOCKER_HOST ?= unix:///run/user/$(shell id -u)/podman/podman.sock
PODMAN_DEPS := podman-socket
endif

.DEFAULT_GOAL := help

.PHONY: help podman-socket build up down stop restart ps logs shell trigger dag-test clean

help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

podman-socket:
	@systemctl --user start podman.socket 2>/dev/null || true

build: $(PODMAN_DEPS) ## Build the MinIO and Airflow images
	$(COMPOSE) build

up: $(PODMAN_DEPS) ## Build and start the stack, then show container status
	$(COMPOSE) up -d --build
	$(COMPOSE) ps

down: $(PODMAN_DEPS) ## Stop and remove the containers (keeps minio_data)
	$(COMPOSE) down

stop: $(PODMAN_DEPS) ## Stop the containers without removing them
	$(COMPOSE) stop

restart: $(PODMAN_DEPS) ## Restart the containers
	$(COMPOSE) restart

ps: $(PODMAN_DEPS) ## Show container status
	$(COMPOSE) ps

logs: $(PODMAN_DEPS) ## Follow the last 100 log lines of all services
	$(COMPOSE) logs -f --tail=100

shell: $(PODMAN_DEPS) ## Open a bash shell in the airflow container
	$(COMPOSE) exec airflow bash

trigger: $(PODMAN_DEPS) ## Trigger the benergy_telemetry_pipeline DAG
	$(COMPOSE) exec airflow airflow dags trigger benergy_telemetry_pipeline

dag-test: $(PODMAN_DEPS) ## Run the DAG synchronously for 2026-12-08
	$(COMPOSE) exec airflow airflow dags test benergy_telemetry_pipeline 2026-12-08

clean: $(PODMAN_DEPS) ## DESTRUCTIVE: remove containers AND the minio_data volume (all bronze/silver/gold data is deleted)
	$(COMPOSE) down -v
