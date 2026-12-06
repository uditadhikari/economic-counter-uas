# `streaming` Module (`cuas.stream`)

Spark Structured Streaming (3.5.6) + Delta Lake (3.3.3) Bronze & Silver pipeline built in Scala 2.13 using a **Pattern 2 single-pass in-memory architecture**:

```text
Kafka (6 topics) ──► [In-Memory Single Pass: LiveBronzeSilverJob]
                          │
                          ├──► Bronze Side-Output (raw JSON + Kafka metadata, retains malformed rows)
                          │      bronze_radar | bronze_rf | bronze_acoustic | bronze_eoir | bronze_resources | bronze_weather
                          │
                          └──► In-Memory Silver Transform (zero Bronze disk read)
                                 • Fail-open JSON/schema/bounds/ground-truth-leakage validation (SilverValidator)
                                 • Quarantine side-output -> silver_quarantine
                                 • Bounded event-time watermarking & event_id deduplication (SilverWatermarkState)
                                 • Same-batch live weather alignment -> WeatherTimeline (as-of + latest-fallback)
                                 • Unified, normalized, enriched outputs:
                                     silver_weather | silver_resources | silver_sensor_observations | silver_data_quality
```

---

## Key Architectural Properties

- **Single-Pass Kafka Consumption (No Bronze Disk Hop):** Subscribes to all 6 Kafka topics (`radar-events`, `rf-events`, `acoustic-events`, `eoir-events`, `resource-events`, `weather-events`) once. Raw events are side-written to `data/delta/bronze_*` for audit and replay while Silver validation, deduplication, watermarking, and weather enrichment execute immediately in memory in the same micro-batch.
- **Fail-Open Per Event:** Malformed JSON, missing required envelope fields (`event_id`, `event_time`, `source_id`, `schema_version`), type mismatches, physical out-of-bounds readings, or forbidden ground-truth fields (`true_drone_class`, `true_cost_usd`, etc.) are routed to `silver_quarantine` with an explicit `quarantine_reason` without ever stalling valid observations.
- **Same-Batch Weather Enrichment:** Weather events arriving in the same micro-batch update the in-memory `WeatherTimeline` before sensor observations are enriched. Under the default `as-of-or-latest` strategy, observations match the latest weather snapshot at or before `event_time`, falling back cleanly to the latest available snapshot when simulated timestamps differ from live Open-Meteo timestamps.
- **Bounded Watermarking & Deduplication:** `SilverWatermarkState` enforces event-time watermarks and drops both within-batch and cross-batch duplicate `event_id`s, evicting expired keys beyond the watermark window and seeding from existing Silver tables on restart.

---

## Quick Start (from repository root)

### Drain-and-verify smoke run (`Trigger.AvailableNow`)
```bash
make stream-smoke
# or directly:
sbt "streaming/runMain cuas.stream.pipeline.BronzeSilverSmokeApp --bootstrap-servers localhost:9092 --delta-dir data/delta --checkpoint-dir data/checkpoints"
```

### Continuous live streaming (`processing-time:5s`; Ctrl+C to stop)
```bash
make stream-live
# or directly:
sbt "streaming/runMain cuas.stream.pipeline.LiveBronzeSilverApp --bootstrap-servers localhost:9092 --delta-dir data/delta --checkpoint-dir data/checkpoints --trigger processing-time:5s"
```

### Clean local Delta tables & checkpoints
```bash
make delta-reset
```

---

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--bootstrap-servers <host:port>` | `localhost:9092` | Kafka broker address |
| `--starting-offsets <earliest\|latest>` | `earliest` | Kafka starting offset when initializing a fresh checkpoint |
| `--max-offsets-per-trigger <long>` | *(unlimited)* | Optional cap on Kafka offsets consumed per micro-batch |
| `--delta-dir <path>` | `data/delta` | Root directory for Bronze and Silver Delta Lake tables |
| `--checkpoint-dir <path>` | `data/checkpoints` | Root directory for Structured Streaming checkpoints |
| `--watermark-delay <duration>` | `10 minutes` | Event-time watermark delay (e.g. `30 seconds`, `5 minutes`) |
| `--trigger <mode>` | `available-now` | `available-now` or `processing-time:<interval>` |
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

- `SilverValidatorSpec`: Pure unit tests for angle/unit/timestamp normalization, missing-observation flags, quarantine reasons, ground-truth leakage guard, `WeatherTimeline`, `SilverWatermarkState`, `SilverQualityCalculator`, and CLI parsing.
- `BronzeSilverIntegrationSpec`: Local Spark + Delta integration test across two batches (including query restart from checkpoint) verifying raw+malformed Bronze retention, same-batch weather enrichment, quarantine routing, within-batch and cross-batch deduplication, watermark late-event dropping, and `silver_data_quality`.
