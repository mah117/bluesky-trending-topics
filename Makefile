.PHONY: help up down clean ps logs psql test lint typecheck record fault-ingest lateness spot-check test-correctness chaos bench

COMPOSE ?= docker compose
# macOS idle sleep suspends the Docker VM mid-test (observed twice); hold the machine awake
# for the long-running targets only.
AWAKE := $(shell command -v caffeinate >/dev/null 2>&1 && echo caffeinate -dimsu)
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

test: lint typecheck  ## Lint, typecheck, unit tests, resume-bullet number check (no Docker needed)
	uv run pytest -q
	uv run python scripts/check_bullets.py

lint:
	uv run ruff check .
	uv run ruff format --check .

typecheck:
	uv run --all-extras mypy ingest streaming

record:  ## Record live Jetstream traffic: make record SECONDS=600 OUT=data/recordings/x.jsonl.zst
	uv run python -m ingest.recorder --seconds $(or $(SECONDS),600) --out $(or $(OUT),data/recordings/slice.jsonl.zst)

fault-ingest:  ## Phase 2 test: producer kill -9 / partition / restart vs. independent recorder
	$(AWAKE) uv run python scripts/ingest_fault_test.py --report docs/results/phase2_ingest_faults.json

lateness:  ## Measure event-time lateness distribution (watermark choice, D-012)
	uv run python scripts/lateness_analysis.py --kafka --out docs/results/phase3_lateness.json

spot-check:  ## Recount top-N of one closed window per table from raw Kafka events
	uv run python scripts/spot_check.py --minutes-ago 8 --top 8

test-correctness:  ## Isolated stack: recorded slice + injected dups/late events vs. oracle (+ negative control)
	$(AWAKE) uv run python -m tests.correctness.run
	$(AWAKE) uv run python -m tests.correctness.run --negative-control --report docs/results/phase5_negative_control.json

chaos:  ## Isolated stack: 5x each of kill -9 Spark / restart Kafka / restart Postgres / kill -9 producer
	$(AWAKE) uv run python scripts/chaos.py --trials 5 --spacing 45

bench:  ## LIVE benchmark: 10 min of probe latency, throughput, lag, CPU (LABEL=name)
	$(AWAKE) uv run python scripts/bench.py --label $(or $(LABEL),live) --minutes $(or $(MINUTES),10)
