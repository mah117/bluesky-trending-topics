.PHONY: help up down clean ps logs psql test lint typecheck

COMPOSE ?= docker compose
PSQL = $(COMPOSE) exec -T postgres psql -U trends -d trends

help:  ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

up:  ## Build and start the whole stack, waiting until every service is healthy
	$(COMPOSE) up -d --build --wait

down:  ## Stop the stack (keeps volumes: Kafka data, checkpoints, Postgres, cursor)
	$(COMPOSE) down

clean:  ## Stop the stack and DELETE all volumes (fresh start)
	$(COMPOSE) down -v --remove-orphans

ps:  ## Service status
	$(COMPOSE) ps

logs:  ## Follow producer + spark logs
	$(COMPOSE) logs -f --tail=50 producer spark

psql:  ## Open psql on the trends database
	$(COMPOSE) exec postgres psql -U trends -d trends

test: lint typecheck  ## Lint, typecheck and run unit tests (no Docker needed)
	uv run pytest -q

lint:
	uv run ruff check .
	uv run ruff format --check .

typecheck:
	uv run mypy ingest streaming
