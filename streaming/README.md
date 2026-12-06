# `streaming` Module (`cuas.stream`)

Spark Structured Streaming (3.5.6) + Delta Lake (3.3.3) Bronze, Silver, and Gold streaming pipelines built in Scala 2.13:

```text
Kafka (6 topics) ──► [Pattern 2 Single-Pass: LiveBronzeSilverJob]  (checkpoint: live_bronze_silver)
                          │
                          ├──► Bronze Side-Output (raw JSON + Kafka metadata, retains malformed rows)
                          │      bronze_radar | bronze_rf | bronze_acoustic | bronze_eoir | bronze_resources | bronze_weather
                          │
                          └──► In-Memory Silver Transform (zero Bronze disk read)
                                 • Fail-open validation & ground-truth leakage guard (SilverValidator)
                                 • Quarantine side-output -> silver_quarantine
                                 • Bounded event-time watermarking & event_id dedup (SilverWatermarkState)
                                 • Same-batch live weather alignment -> WeatherTimeline (as-of + latest-fallback)
                                 • Writes: silver_weather | silver_resources | silver_sensor_observations | silver_data_quality
                                                │
                                                ▼
                     [Gold Layer: GoldAnalyticsJob — 6 Independent Queries & Checkpoints]
                       1. gold_event_statistics      (checkpoint: gold_event_statistics)
                       2. gold_sensor_statistics     (checkpoint: gold_sensor_statistics — distributed Welford monoid)
                       3. gold_economic_metrics      (checkpoint: gold_economic_metrics)
                       4. gold_policy_comparison     (checkpoint: gold_policy_comparison — cost_aware vs baselines)
                       5. gold_pipeline_performance  (checkpoint: gold_pipeline_performance — throughput & p50/p95/p99)
                       6. gold_data_quality          (checkpoint: gold_data_quality)
```

---

## Key Architectural Properties

- **Preparation (Bronze + Silver, Pattern 2 Single-Pass):** Subscribes to all 6 Kafka topics once in memory (`StorageLevel.MEMORY_ONLY`). Raw payloads (including malformed JSON) are side-written to `data/delta/bronze_*` while Silver validation, quarantine routing, bounded watermarking/deduplication, and same-batch weather enrichment run immediately in memory—zero intermediate disk reads between Bronze and Silver.
- **Computation (Gold, 6 Independent Checkpoints):** Consumes Silver Delta tables across 6 independent Spark Structured Streaming queries, each with its own checkpoint under `data/checkpoints/gold_*`. Per-policy effector inventory and cooldowns are tracked strictly inside Gold state (no Kafka feedback loop).
- **Clean Logging:** [log4j2.properties](src/main/resources/log4j2.properties) routes `INFO`/`WARN` to `stdout` (`[info]` in `sbt`) and reserves `stderr` (`[error]`) strictly for `ERROR`/`FATAL`.

---

## Quick Start (from repository root)

### Bronze + Silver (Pattern 2 Single-Pass)
```bash
# Drain Kafka once and print Bronze + Silver counts & samples:
make stream-smoke

# Continuous live streaming from Kafka (Ctrl+C to stop):
make stream-live
```

### Gold Analytics (6 Independent Queries)
```bash
# Drain Silver once into all 6 Gold tables and print policy comparison + samples:
make gold-smoke

# Continuous live Gold streaming from Silver (Ctrl+C to stop):
make gold-live

# Reset only Gold tables/checkpoints (keeps Bronze + Silver for fast Gold replay):
make gold-reset

# Reset ALL local Delta tables & checkpoints (Bronze + Silver + Gold):
make delta-reset
```

---

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--bootstrap-servers <host:port>` | `localhost:9092` | Kafka broker address (Bronze+Silver) |
| `--starting-offsets <earliest\|latest>` | `earliest` | Kafka starting offset for a fresh checkpoint |
| `--max-offsets-per-trigger <long>` | *(unlimited)* | Optional cap on Kafka offsets consumed per micro-batch |
| `--delta-dir <path>` | `data/delta` | Root directory for Bronze, Silver, and Gold Delta Lake tables |
| `--checkpoint-dir <path>` | `data/checkpoints` | Root directory for Structured Streaming checkpoints |
| `--watermark-delay <duration>` | `10m` | Event-time watermark delay (e.g. `30s`, `5m`, `10m`) |
| `--trigger <mode>` | `available-now` | `available-now` or `processing-time:<duration>` (e.g. `processing-time:5s`) |
| `--weather-alignment <mode>` | `as-of-or-latest` | `as-of-or-latest` or `latest-only` |
| `--shuffle-partitions <int>` | `4` | Spark SQL shuffle partitions |
| `--enable-ui` | `false` | Enable local Spark UI |

---

## Running Tests

```bash
sbt "streaming/test"
# or:
make test-stream
```

- **`SilverValidatorSpec`**: Pure unit tests for normalization, missing-observation flags, quarantine reasons, ground-truth leakage guard, `WeatherTimeline`, `SilverWatermarkState`, `SilverQualityCalculator`, and CLI parsing.
- **`BronzeSilverIntegrationSpec`**: Local Spark + Delta test across two batches (including checkpoint restart) verifying raw+malformed Bronze retention, same-batch weather enrichment, quarantine routing, within-batch and cross-batch deduplication, watermark late-event dropping, and `silver_data_quality`.
- **`GoldAnalyticsIntegrationSpec`**: End-to-end local Spark + Delta test verifying all 6 Gold Delta tables, 6 independent checkpoints, track splits, swarm clusters, distributed Welford statistics, `cost_aware` savings over baselines, throughput/latency, and data quality rollups.
