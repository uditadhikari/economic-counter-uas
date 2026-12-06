SHELL := /bin/bash
.DEFAULT_GOAL := help

# Configurable defaults (override on CLI, e.g. `make sim-smoke WEATHER=STORM TRACKS=50`)
BOOTSTRAP        ?= localhost:9092
KAFKA_CONTAINER  ?= cuas-kafka
TOPICS           := radar-events rf-events acoustic-events eoir-events resource-events weather-events

SEED             ?= 42
SCENARIO         ?= local-demo
TRACKS           ?= 30
TICKS            ?= 20
WEATHER          ?= CLEAR

REGION           ?= sector-alpha
LAT              ?= 42.3601
LON              ?= -71.0589
WEATHER_MODE     ?= open-meteo-fallback
POLL_INTERVAL    ?= 1
MAX_POLLS        ?= 3
TOPIC            ?= radar-events
DELTA_DIR        ?= data/delta
CHECKPOINT_DIR   ?= data/checkpoints
STREAM_TRIGGER   ?= processing-time:5s
WATERMARK_DELAY  ?= 10m
WEATHER_ALIGN    ?= as-of-or-latest
VENV_DIR         ?= .venv
PYTHON           ?= $(VENV_DIR)/bin/python
JUPYTER          ?= $(VENV_DIR)/bin/jupyter
GROUND_TRUTH     ?= data/ground_truth
RESULTS_DIR      ?= experiments/benchmarks/results
CHARTS_DIR       ?= experiments/benchmarks/charts
NOTEBOOK_PATH    ?= experiments/notebooks/cuas_analysis_report.ipynb

.PHONY: help compile test test-common test-analytics test-sim test-weather test-stream \
        kafka-up kafka-wait kafka-topics kafka-topics-reset kafka-down kafka-reset kafka-offsets kafka-tail kafka-tail-topic \
        sim-smoke sim-storm sim-scale sim-dry-run \
        weather-smoke weather-live weather-mock weather-dry-run \
        stream-smoke stream-live gold-smoke gold-live gold-reset delta-reset \
        ground-truth run-local \
        exp-setup exp-eval exp-eval-multi exp-charts exp-notebook exp-notebook-exec exp-all

help: ## Show all available local run, Kafka, and test targets
	@echo "C-UAS Multi-Sensor Economic Defense Optimizer — Unified Local Makefile"
	@echo ""
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'
	@echo ""
	@echo "Example overrides:"
	@echo "  make run-local WEATHER=STORM TRACKS=50"
	@echo "  make kafka-tail-topic TOPIC=weather-events"
	@echo "  make sim-scale SEED=99"

# ------------------------------------------------------------------------------
# Build & Test
# ------------------------------------------------------------------------------

compile: ## Compile all sbt modules
	sbt compile

test: ## Run unit and integration tests across all 5 modules
	sbt "common/test" "analytics/test" "simulator/test" "weather-collector/test" "streaming/test"

test-common: ## Run common module unit tests
	sbt "common/test"

test-analytics: ## Run analytics module unit tests (fusion, Bayesian classifier, ExpectedLoss)
	sbt "analytics/test"

test-sim: ## Run simulator unit tests
	sbt "simulator/test"

test-weather: ## Run weather-collector unit tests
	sbt "weather-collector/test"

test-stream: ## Run streaming Bronze, Silver & Gold unit + Delta integration tests
	sbt "streaming/test"

# ------------------------------------------------------------------------------
# Local Kafka Infrastructure
# ------------------------------------------------------------------------------

kafka-up: ## Start Kafka via Docker Compose and create all 6 partitioned topics
	docker compose up -d kafka
	@$(MAKE) kafka-wait
	@$(MAKE) kafka-topics

kafka-wait: ## Wait until local Kafka broker accepts connections
	@echo "Waiting for Kafka ($(KAFKA_CONTAINER)) to become ready..."
	@for i in $$(seq 1 30); do \
		if docker exec $(KAFKA_CONTAINER) /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server $(BOOTSTRAP) >/dev/null 2>&1; then \
			echo "Kafka is ready."; \
			exit 0; \
		fi; \
		sleep 2; \
	done; \
	echo "Timed out waiting for Kafka." >&2; \
	exit 1

kafka-topics: ## Create all 6 partitioned C-UAS Kafka topics (idempotent)
	@for topic in $(TOPICS); do \
		docker exec $(KAFKA_CONTAINER) /opt/kafka/bin/kafka-topics.sh \
			--bootstrap-server $(BOOTSTRAP) \
			--create --if-not-exists \
			--topic "$$topic" --partitions 3 --replication-factor 1; \
	done

kafka-topics-reset: ## Delete and recreate all 6 Kafka topics without restarting Docker
	@for topic in $(TOPICS); do \
		docker exec $(KAFKA_CONTAINER) /opt/kafka/bin/kafka-topics.sh \
			--bootstrap-server $(BOOTSTRAP) \
			--delete --topic "$$topic" 2>/dev/null || true; \
	done
	@sleep 2
	@$(MAKE) kafka-topics

kafka-offsets: ## Print partition message counts across all 6 Kafka topics
	@for topic in $(TOPICS); do \
		echo "=== $$topic ==="; \
		docker exec $(KAFKA_CONTAINER) /opt/kafka/bin/kafka-get-offsets.sh \
			--bootstrap-server $(BOOTSTRAP) --topic "$$topic"; \
	done

kafka-tail: ## Live-tail JSON events across all 6 Kafka topics (Ctrl+C to stop)
	docker exec -it $(KAFKA_CONTAINER) /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server $(BOOTSTRAP) \
		--include 'radar-events|rf-events|acoustic-events|eoir-events|resource-events|weather-events' \
		--property print.topic=true \
		--property print.key=true \
		--property key.separator=" | "

kafka-tail-topic: ## Live-tail a single topic from beginning (override with TOPIC=<name>)
	docker exec -it $(KAFKA_CONTAINER) /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server $(BOOTSTRAP) \
		--topic "$(TOPIC)" \
		--from-beginning \
		--property print.key=true \
		--property key.separator=" | "

kafka-down: ## Stop Kafka container (preserving topic data)
	docker compose stop kafka

kafka-reset: ## Stop and remove Kafka container + data volume for a clean slate
	docker compose down -v

# ------------------------------------------------------------------------------
# Simulator Targets
# ------------------------------------------------------------------------------

sim-smoke: ## Run simulator smoke test publishing to Kafka (override TRACKS/TICKS/WEATHER/SEED)
	sbt "simulator/run --seed $(SEED) --scenario-id $(SCENARIO) --tracks $(TRACKS) --ticks-per-track $(TICKS) --weather $(WEATHER) --bootstrap-servers $(BOOTSTRAP)"

sim-storm: ## Run simulator under STORM weather to observe elevated noise & EO/IR dropouts
	sbt "simulator/run --seed $(SEED) --scenario-id $(SCENARIO)-storm --tracks 40 --ticks-per-track 25 --weather STORM --bootstrap-servers $(BOOTSTRAP)"

sim-scale: ## Run full-scale 1M+ event simulation (2,500 tracks x 110 ticks) into Kafka
	sbt "simulator/run --seed $(SEED) --scenario-id scale-1m --tracks 2500 --ticks-per-track 110 --weather $(WEATHER) --bootstrap-servers $(BOOTSTRAP)"

sim-dry-run: ## Run simulator locally without Kafka (writes ground truth JSONL only)
	sbt "simulator/run --seed $(SEED) --scenario-id $(SCENARIO)-dry --tracks $(TRACKS) --ticks-per-track $(TICKS) --weather $(WEATHER) --dry-run"

# ------------------------------------------------------------------------------
# Weather Collector Targets
# ------------------------------------------------------------------------------

weather-smoke: ## Poll Open-Meteo (with offline fallback) MAX_POLLS times and publish to Kafka
	sbt "weather-collector/run --region-id $(REGION) --lat $(LAT) --lon $(LON) --mode $(WEATHER_MODE) --max-polls $(MAX_POLLS) --poll-interval-sec $(POLL_INTERVAL) --bootstrap-servers $(BOOTSTRAP)"

weather-live: ## Continuously poll Open-Meteo every 30s and publish to Kafka (Ctrl+C to stop)
	sbt "weather-collector/run --region-id $(REGION) --lat $(LAT) --lon $(LON) --mode $(WEATHER_MODE) --poll-interval-sec 30 --bootstrap-servers $(BOOTSTRAP)"

weather-mock: ## Publish 6 offline mock weather events cycling all 6 WeatherRegimes
	sbt "weather-collector/run --region-id $(REGION) --mode mock --mock-seed $(SEED) --max-polls 6 --poll-interval-sec 1 --bootstrap-servers $(BOOTSTRAP)"

weather-dry-run: ## Fetch 1 weather observation and print JSON without publishing to Kafka
	sbt "weather-collector/run --region-id $(REGION) --lat $(LAT) --lon $(LON) --mode $(WEATHER_MODE) --max-polls 1 --dry-run"

# ------------------------------------------------------------------------------
# Streaming Bronze & Silver Targets (Pattern 2 Single-Pass)
# ------------------------------------------------------------------------------

stream-smoke: ## Drain Kafka in a single pass into Bronze + Silver Delta tables and print summary
	sbt "streaming/runMain cuas.stream.pipeline.BronzeSilverSmokeApp --bootstrap-servers $(BOOTSTRAP) --delta-dir $(DELTA_DIR) --checkpoint-dir $(CHECKPOINT_DIR) --watermark-delay $(WATERMARK_DELAY) --weather-alignment $(WEATHER_ALIGN)"

stream-live: ## Continuously stream Kafka -> Bronze + Silver in memory (Ctrl+C to stop)
	sbt "streaming/runMain cuas.stream.pipeline.LiveBronzeSilverApp --bootstrap-servers $(BOOTSTRAP) --delta-dir $(DELTA_DIR) --checkpoint-dir $(CHECKPOINT_DIR) --watermark-delay $(WATERMARK_DELAY) --weather-alignment $(WEATHER_ALIGN) --trigger $(STREAM_TRIGGER)"

gold-smoke: ## Drain Silver Delta tables into all 6 Gold tables and print policy comparison + samples
	sbt "streaming/runMain cuas.stream.gold.GoldSmokeApp --delta-dir $(DELTA_DIR) --checkpoint-dir $(CHECKPOINT_DIR)"

gold-live: ## Continuously stream Silver -> all 6 Gold tables with independent checkpoints (Ctrl+C to stop)
	sbt "streaming/runMain cuas.stream.gold.GoldApp --delta-dir $(DELTA_DIR) --checkpoint-dir $(CHECKPOINT_DIR) --trigger $(STREAM_TRIGGER)"

gold-reset: ## Remove only Gold Delta tables and Gold checkpoints (keeps Bronze + Silver for replay)
	rm -rf $(DELTA_DIR)/gold_* $(CHECKPOINT_DIR)/gold_*
	@echo "Removed Gold Delta tables and checkpoints."

delta-reset: ## Remove all local Delta tables and Spark checkpoints for a clean full replay
	rm -rf $(DELTA_DIR) $(CHECKPOINT_DIR)
	@echo "Removed $(DELTA_DIR) and $(CHECKPOINT_DIR)."

# ------------------------------------------------------------------------------
# Ground Truth & Unified End-to-End Local Run
# ------------------------------------------------------------------------------

ground-truth: ## Inspect isolated local ground-truth JSONL files under data/ground_truth/
	@ls -lh data/ground_truth/
	@echo "--- First 5 lines of newest ground-truth file ---"
	@newest=$$(ls -t data/ground_truth/*.jsonl 2>/dev/null | head -n 1); \
	if [ -n "$$newest" ]; then \
		echo "File: $$newest"; \
		head -n 5 "$$newest"; \
	else \
		echo "No ground-truth files found yet."; \
	fi

run-local: ## Start Kafka, create topics, run simulator + weather-collector together, and verify outputs
	@$(MAKE) kafka-up
	@echo ""
	@echo "=== Running simulator and weather-collector against $(BOOTSTRAP) ==="
	sbt "simulator/run --seed $(SEED) --scenario-id $(SCENARIO) --tracks $(TRACKS) --ticks-per-track $(TICKS) --weather $(WEATHER) --bootstrap-servers $(BOOTSTRAP)" \
		"weather-collector/run --region-id $(REGION) --lat $(LAT) --lon $(LON) --mode $(WEATHER_MODE) --max-polls $(MAX_POLLS) --poll-interval-sec $(POLL_INTERVAL) --bootstrap-servers $(BOOTSTRAP)"
	@echo ""
	@echo "=== Verifying Kafka topic offsets ==="
	@$(MAKE) kafka-offsets
	@echo ""
	@echo "=== Verifying isolated ground truth ==="
	@$(MAKE) ground-truth

# ------------------------------------------------------------------------------
# Experiments — Offline Validation, Charts & Jupyter Report (Step 6)
# ------------------------------------------------------------------------------

exp-setup: ## Create Python venv and install experiments/requirements.txt
	@if command -v uv >/dev/null 2>&1; then \
		uv venv $(VENV_DIR) && uv pip install -r experiments/requirements.txt --python $(PYTHON); \
	else \
		python3 -m venv $(VENV_DIR) && $(VENV_DIR)/bin/pip install --upgrade pip && $(VENV_DIR)/bin/pip install -r experiments/requirements.txt; \
	fi

exp-eval: ## Run offline ground-truth evaluation against DELTA_DIR (auto-matches ground truth)
	$(PYTHON) experiments/validation/evaluate_pipeline.py \
		--delta-dir $(DELTA_DIR) \
		--ground-truth $(GROUND_TRUTH) \
		--output-dir $(RESULTS_DIR)

exp-eval-multi: ## Run combined CLEAR + FOG + STORM multi-weather offline evaluation
	$(PYTHON) experiments/validation/evaluate_pipeline.py \
		--run clear=data/delta::data/ground_truth/ground_truth_bench-clear_seed42.jsonl \
		--run fog=data/delta_bench_fog::data/ground_truth/ground_truth_bench-fog_seed77.jsonl \
		--run storm=data/delta_bench_storm::data/ground_truth/ground_truth_bench-storm_seed99.jsonl \
		--output-dir $(RESULTS_DIR)

exp-charts: ## Generate 300-DPI PNG and interactive Plotly HTML benchmark charts
	$(PYTHON) experiments/benchmarks/generate_charts.py \
		--results-dir $(RESULTS_DIR) \
		--charts-dir $(CHARTS_DIR)

exp-notebook: ## Launch Jupyter Lab on the interactive C-UAS analysis report
	$(JUPYTER) lab $(NOTEBOOK_PATH)

exp-notebook-exec: ## Execute the Jupyter analysis notebook headlessly in-place
	$(JUPYTER) nbconvert --to notebook --execute --inplace $(NOTEBOOK_PATH)

exp-all: ## Run single-dir offline evaluation, regenerate charts, and execute notebook
	@$(MAKE) exp-eval
	@$(MAKE) exp-charts
	@$(MAKE) exp-notebook-exec
