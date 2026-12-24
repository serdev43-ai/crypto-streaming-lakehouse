SHELL := /bin/bash
.DEFAULT_GOAL := help

# --project-directory . makes compose read .env from the repo root and resolve paths from it.
COMPOSE := docker compose --project-directory . -f compose/docker-compose.yml -p csl
UV := uv run
# The image the stack runs, so promtool and the server never differ.
PROMETHEUS_IMAGE = $(shell awk '/image: prom\/prometheus/ {print $$2}' compose/docker-compose.yml)

SAMPLE_SYMBOLS ?= btcusdt,solusdt,atomusdt
SAMPLE_SECONDS ?= 90

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

##@ Python
.PHONY: install
install: ## Install deps (uv sync) and pre-commit hooks
	uv sync
	$(UV) pre-commit install --hook-type pre-commit --hook-type commit-msg

.PHONY: lint
lint: ## ruff lint + format check + mypy (strict on src/)
	$(UV) ruff check .
	$(UV) ruff format --check .
	$(UV) mypy

.PHONY: fmt
fmt: ## Auto-fix lint and format code
	$(UV) ruff check --fix .
	$(UV) ruff format .

.PHONY: typecheck
typecheck: ## mypy only
	$(UV) mypy

.PHONY: test
test: ## Unit tests with coverage (no Docker, no network)
	$(UV) pytest -m "not integration and not live and not spark" --cov --cov-report=term

.PHONY: test-spark
test-spark: ## Spark tests inside the Spark image (no Java needed on the host)
	docker build -q -f compose/spark/Dockerfile --target test -t csl-spark-test:dev . >/dev/null
	@# When the VM runs out of memory the kernel must pick the tests, not the live stream.
	docker run --rm --oom-score-adj 1000 -e MALLOC_ARENA_MAX=2 csl-spark-test:dev pytest tests/spark -m spark -p no:cacheprovider \
		--cov --cov-config=tests/spark/.coveragerc --cov-report=term $(ARGS)

.PHONY: test-int
test-int: ## Integration tests (needs the compose stack: make up)
	$(UV) pytest -m integration -v

# Our own GitHub URLs are left out until the repository is public; localhost needs the stack.
.PHONY: check-links
check-links: ## Links in README and docs (lychee in Docker); ARGS=--offline checks files and headings only
	docker run --rm -v $(CURDIR):/repo:ro -w /repo lycheeverse/lychee:0.24.2 --no-progress --include-fragments \
		--exclude 'github.com/serdev43-ai' --exclude 'localhost' $(ARGS) README.md CHANGELOG.md 'docs/**/*.md'

.PHONY: test-alerts
test-alerts: ## Prometheus config, rules and alert unit tests (promtool in Docker)
	docker run --rm --entrypoint sh -v $(CURDIR)/compose/prometheus:/etc/prometheus:ro $(PROMETHEUS_IMAGE) -c \
		'promtool check rules /etc/prometheus/rules/*.yml && \
		 promtool check config --syntax-only /etc/prometheus/prometheus.yml && \
		 promtool test rules /etc/prometheus/tests/*.yml'

.PHONY: record-sample
record-sample: ## Record live Binance WS messages into tests/fixtures/ws_sample.jsonl
	$(UV) python scripts/record_ws_sample.py --symbols $(SAMPLE_SYMBOLS) --seconds $(SAMPLE_SECONDS) \
		--out tests/fixtures/ws_sample.jsonl --max-lines 500

.PHONY: schemas-register
schemas-register: ## Register Avro schemas in Schema Registry and set BACKWARD compatibility
	$(UV) python -m csl.common.schemas register

.PHONY: schemas-check
schemas-check: ## Test local schemas for compatibility with the registry (exit 1 if not)
	$(UV) python -m csl.common.schemas check

.PHONY: schemas-compat
schemas-compat: ## Compare local schemas with another git revision, as CI does: make schemas-compat BASE=main
	@tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	git archive $(or $(BASE),main) schemas/avro | tar -x -C "$$tmp" && \
	$(UV) python -m csl.common.schemas compat --baseline "$$tmp/schemas/avro"

.PHONY: peek-trades
peek-trades: ## Print the next 5 Avro records from md.trades.v1 (N=5, TOPIC=...)
	$(UV) python scripts/peek.py $(or $(TOPIC),md.trades.v1) -n $(or $(N),5)

.PHONY: lakehouse-trim
lakehouse-trim: ## Drop bronze/silver days older than LAKEHOUSE_RETENTION_DAYS, expire snapshots
	$(COMPOSE) run --rm --no-deps -e SPARK_DRIVER_MEMORY=768m -e LOG_LEVEL=INFO spark-streaming \
		python -m csl.batch.lakehouse_trim $(ARGS)

# Batch jobs run in a one-off `batch` container (768m heap; MEM=1400m for heavy ones).
BATCH_RUN = $(COMPOSE) run --rm --no-deps $(if $(MEM),-e SPARK_DRIVER_MEMORY=$(MEM)) batch

.PHONY: maintain
maintain: ## Compact small Iceberg files, expire snapshots (ARGS="--orphans" lists orphan files)
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.maintenance $(ARGS) 2>&1 | $(QUALITY_FILTER) \
		| tee docs/evidence/maintenance_$$(date -u +%Y-%m-%dT%H%M).txt

.PHONY: replay
replay: ## Re-read trades from Kafka into silver and gold: make replay FROM=2026-12-22T08:00 TO=2026-12-22T08:10
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.replay_offsets --from $(FROM) --to $(TO) $(if $(TOPIC),--topic $(TOPIC)) $(ARGS) 2>&1 | $(QUALITY_FILTER)

.PHONY: backfill
backfill: ## Load Binance daily dumps: make backfill SYMBOLS=btcusdt,ethusdt START=2026-12-20 END=2026-12-21
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.backfill_dumps $(if $(SYMBOLS),--symbols $(SYMBOLS)) $(if $(START),--start $(START)) $(if $(END),--end $(END)) $(ARGS) 2>&1 | $(QUALITY_FILTER)

.PHONY: backfill-gaps
backfill-gaps: ## Load dumps for symbols with missing trade ids: make backfill-gaps DATE=2026-12-21
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.backfill_dumps --gaps $(DATE) $(ARGS) 2>&1 | $(QUALITY_FILTER)

.PHONY: reconcile
reconcile: ## Compare gold with the official 1m klines: make reconcile DATE=2026-12-21
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.reconcile --date $(DATE) 2>&1 | $(QUALITY_FILTER) \
		| tee docs/evidence/reconciliation_$(DATE)$(if $(TAG),_$(TAG)).md

.PHONY: dq
dq: ## Data-quality checks: pass/fail table, results in gold.dq_results (exit 1 on FAIL)
	@set -o pipefail; $(BATCH_RUN) python -m csl.quality.dq 2>&1 | $(QUALITY_FILTER)

.PHONY: dlq-redrive
dlq-redrive: ## Show what can be sent back from the dead-letter topic; APPLY=1 sends it (ARGS="--stage spark")
	$(UV) python -m csl.batch.dlq_redrive $(if $(APPLY),--apply) $(ARGS)

# Runs in the batch container, under the lock of the scheduled jobs (needs `make up-batch`).
.PHONY: drill-proof
drill-proof: ## No loss, no duplicates from Kafka to ClickHouse: make drill-proof FROM=2026-12-23T08:00 TO=2026-12-23T08:12
	@set -o pipefail; docker exec csl-batch-1 flock /tmp/csl-batch.lock \
		python -m csl.quality.drill_proof --from $(FROM) --to $(TO) 2>&1 | $(QUALITY_FILTER)

DRILLS = kill-spark broker-restart store-down ws-chaos poison-pill schema-break
.PHONY: drills $(addprefix drill-,$(DRILLS))
drills: ## List the failure drills (make drill-kill-spark, ...); each writes docs/evidence/drill_*.md
	@printf 'make drill-%s\n' $(DRILLS)
$(addprefix drill-,$(DRILLS)): drill-%:
	$(UV) python scripts/drills.py $*

.PHONY: glue-tables
glue-tables: ## Regenerate the Glue table list for Terraform from sql/iceberg_ddl
	$(UV) python scripts/glue_tables.py

# --- AWS mirror (docs/aws_mapping.md): checked without an account, never applied to AWS ---
TF_DIR = infra/terraform
TFLINT = docker run --rm -v $(CURDIR)/$(TF_DIR):/data -v csl-tflint:/root/.tflint.d ghcr.io/terraform-linters/tflint:v0.66.0

.PHONY: tf-check
tf-check: ## Terraform: format, validate and test the module against a mocked provider
	terraform -chdir=$(TF_DIR) fmt -check -recursive
	terraform -chdir=$(TF_DIR)/modules/lakehouse_aws init -input=false >/dev/null
	terraform -chdir=$(TF_DIR)/modules/lakehouse_aws test

.PHONY: tf-lint
tf-lint: ## tflint with the AWS rules, from its Docker image
	$(TFLINT) --init >/dev/null
	$(TFLINT) --recursive --config /data/.tflint.hcl

.PHONY: tf-plan
tf-plan: ## PLAN-ONLY: what the module would create in AWS; needs no account
	terraform -chdir=$(TF_DIR)/envs/aws-plan-only init -input=false >/dev/null
	terraform -chdir=$(TF_DIR)/envs/aws-plan-only validate -no-color
	terraform -chdir=$(TF_DIR)/envs/aws-plan-only plan -input=false -no-color -lock=false

.PHONY: tf-emulator
tf-emulator: ## Apply and destroy the module on AWS Emulator (local, no account, 1 GiB of memory, 2.4 GB image)
	@bash scripts/tf_emulator.sh

.PHONY: demo-time-travel
demo-time-travel: ## Iceberg time travel and rollback on a throw-away copy
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.demos time-travel 2>&1 | $(QUALITY_FILTER) \
		| tee docs/evidence/demo_time_travel.txt

.PHONY: demo-partition-evolution
demo-partition-evolution: ## Iceberg partition evolution on a throw-away copy
	@set -o pipefail; $(BATCH_RUN) python -m csl.batch.demos partition-evolution 2>&1 | $(QUALITY_FILTER) \
		| tee docs/evidence/demo_partition_evolution.txt

.PHONY: reaggregate
reaggregate: ## Recompute gold windows from silver: make reaggregate FROM=2026-12-19T10:00 TO=2026-12-19T12:00
	$(COMPOSE) run --rm --no-deps -e SPARK_DRIVER_MEMORY=768m -e LOG_LEVEL=INFO spark-streaming \
		python -m csl.batch.reaggregate_late $(if $(FROM),--from $(FROM)) $(if $(TO),--to $(TO)) $(ARGS)

.PHONY: iceberg-init
iceberg-init: ## Create Iceberg namespaces and tables (idempotent; the streaming app also runs it)
	$(COMPOSE) run --rm --no-deps -e SPARK_DRIVER_MEMORY=768m spark-streaming python -m csl.streaming.ddl

.PHONY: sql
sql: ## Run Spark SQL on the lakehouse: make sql q="SELECT count(*) FROM silver.trades"
	@$(COMPOSE) run --rm --no-deps -e SPARK_DRIVER_MEMORY=768m -e LOG_LEVEL=WARN spark-streaming \
		python -m csl.streaming.sql "$(q)" 2>&1 | grep -v -E '(^| )(WARN|WARNING:?) |^(Setting default log level|To adjust logging|Using Spark)'

CH_CLIENT = $(COMPOSE) exec -T clickhouse sh -c 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --multiquery'

QUALITY_RUN = $(COMPOSE) run --rm --no-deps -e SPARK_DRIVER_MEMORY=768m -e LOG_LEVEL=WARN spark-streaming
# CatalogNotFound: Iceberg's CALL first tries `bronze` as a catalog name, logs that with a stack trace
# (the `at` lines), and goes on.
QUALITY_FILTER = grep --line-buffered -v -E 'CatalogNotFoundException|^[[:space:]]+at |(^| )(WARN|WARNING:?) |^(Setting default log level|To adjust logging|Using Spark)'

.PHONY: verify-gold
verify-gold: ## Gold: unique keys, all symbols present, OHLCV = recount from silver (exit 1 on FAIL)
	@set -o pipefail; $(QUALITY_RUN) python -m csl.quality.verify_gold 2>&1 | $(QUALITY_FILTER)

.PHONY: verify-serving
verify-serving: ## ClickHouse vs lakehouse: no Kafka errors, four gold tables equal, trade counts agree [ARGS="--hours 24"]
	@set -o pipefail; $(QUALITY_RUN) python -m csl.quality.verify_serving $(ARGS) 2>&1 | $(QUALITY_FILTER)

.PHONY: e2e-latency
e2e-latency: ## p50/p95/p99 latency per path; saved to docs/evidence/latency_<date>.txt
	@set -o pipefail; $(QUALITY_RUN) python -m csl.quality.latency $(ARGS) 2>&1 | $(QUALITY_FILTER) \
		| tee docs/evidence/latency_$$(date -u +%Y-%m-%d).txt

.PHONY: ch-init
ch-init: ## Apply sql/clickhouse/*.sql to the running ClickHouse (idempotent)
	@for f in sql/clickhouse/*.sql; do echo "-- $$f"; $(CH_CLIENT) < $$f || exit 1; done

.PHONY: ch-replay
ch-replay: ## Re-read trades from Kafka into ClickHouse (idempotent): make ch-replay SINCE=2026-12-21T15:50
	@bash scripts/ch_replay.sh $(SINCE)

.PHONY: ch
ch: ## Query ClickHouse: make ch q="SELECT count() FROM md.trades FINAL"
	@echo "$(q) FORMAT PrettyCompactMonoBlock" | $(CH_CLIENT)

.PHONY: producer-local
producer-local: ## Run the producer on the host against the compose broker
	$(UV) python -m csl.producer.main

##@ Stack
.env:
	cp .env.example .env

.PHONY: up
up: .env ## Start the lite profile (default)
	$(COMPOSE) --profile lite up -d --build --wait

.PHONY: up-full
up-full: .env ## Start the full profile (more RAM)
	$(COMPOSE) --profile lite --profile full up -d --build --wait

.PHONY: up-batch
up-batch: .env ## Start the batch scheduler (orchestration/crontab) next to the running stack
	$(COMPOSE) --profile orchestration up -d --build --wait batch pushgateway

.PHONY: down
down: ## Stop containers (volumes are kept)
	$(COMPOSE) --profile '*' down

.PHONY: nuke
nuke: ## Stop containers AND delete volumes (asks first)
	@read -r -p "Delete all csl volumes (Kafka data, lakehouse, checkpoints)? [y/N] " ans; \
	if [[ "$$ans" == "y" ]]; then $(COMPOSE) --profile '*' down -v --remove-orphans; else echo "aborted"; fi

.PHONY: logs
logs: ## Follow logs (S=service to filter)
	$(COMPOSE) logs -f --tail=100 $(S)

.PHONY: ps
ps: ## Container status
	$(COMPOSE) ps

.PHONY: stats
stats: ## One-shot memory/CPU per container (for the README RAM table)
	docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}' \
		$$($(COMPOSE) ps -q)

.PHONY: demo
demo: up ## Start everything, print the URLs, count two minutes of traffic per layer
	$(UV) python scripts/demo.py

.PHONY: record-demo
record-demo: ## Record docs/images: two screenshots and the GIF (needs Chrome and ffmpeg)
	uv run --with playwright==1.60.0 python scripts/record_demo.py $(ARGS)

.PHONY: verify-dashboards
verify-dashboards: ## Run the query of every Grafana panel (exit 1 on an error or an empty panel)
	$(UV) python scripts/verify_dashboards.py
