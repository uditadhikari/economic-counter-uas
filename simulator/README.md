# `simulator` Module (`cuas.sim`)

Seeded probabilistic C-UAS telemetry and defense-resource generator built in Scala 2.13. It models all **7 threat archetypes**, flight-phase transitions (`TRANSIT` -> `LOITER` -> `TERMINAL_DIVE`, `STANDOFF_ORBIT`, `INBOUND_MISSILE`), **radar track splits** (`parent_track_id` for missiles spawned from standoff strike carriers), **Poisson swarm bursts**, and **weather-dependent sensor noise and dropouts**.

> All numeric parameters are synthetic/hypothetical academic assumptions documented in [`../docs/statistical_assumptions.md`](../docs/statistical_assumptions.md).

---

## Output Streams & Strict Ground-Truth Isolation

| Output | Destination | Partition Key | Notes |
| :--- | :--- | :--- | :--- |
| `RadarEvent` | Kafka `radar-events` | `track_id` | Includes `parent_track_id` on spawned child missiles; `null` metrics on dropout |
| `RfEvent` | Kafka `rf-events` | `track_id` | Active RF/ELINT emissions & GNSS reliance; `null` metrics when RF-silent |
| `AcousticEvent` | Kafka `acoustic-events` | `track_id` | Rotor/motor harmonic cueing + weather-shifted ambient noise floor |
| `EoIrEvent` | Kafka `eoir-events` | `track_id` | Close-range optical/thermal confirmation; degraded LOS in fog/rain/storm |
| `ResourceEvent` | Kafka `resource-events` | `resource_id` | Periodic inventory, unit cost, cooldown, and engagement envelope for all 6 countermeasures |
| `GroundTruthRecord` | **Local JSONL only** (`data/ground_truth/`) | N/A | **Never published to Kafka** (enforced at compile time—does not extend `CuasEvent`) |

---

## Quick Start (from repository root)

### Smoke run (30 tracks, ~2,460 events)
```bash
sbt "simulator/run --seed 42 --scenario-id smoke --tracks 30 --ticks-per-track 20 --weather CLEAR --bootstrap-servers localhost:9092"
```

### Adverse weather run (`STORM` or `FOG`)
```bash
sbt "simulator/run --seed 42 --scenario-id storm-demo --tracks 40 --ticks-per-track 25 --weather STORM --bootstrap-servers localhost:9092"
```

### Full-scale benchmark (2,500 tracks × 110 ticks -> 1M+ events)
```bash
sbt "simulator/run --seed 42 --scenario-id scale-1m --tracks 2500 --ticks-per-track 110 --weather CLEAR --bootstrap-servers localhost:9092"
```

### Dry run (local generation + ground truth JSONL without Kafka)
```bash
sbt "simulator/run --seed 42 --scenario-id dry-test --tracks 50 --ticks-per-track 20 --dry-run"
```

---

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--seed <long>` | `42` | Deterministic `MersenneTwister` seed (identical seed = identical events) |
| `--scenario-id <str>` | `scen-default` | Scenario identifier stamped into local ground-truth JSONL filename |
| `--tracks <int>` | `30` | Target number of root tracks (swarms and child missiles may add extra tracks) |
| `--ticks-per-track <int>` | `25` | Number of time ticks simulated per track |
| `--tick-interval-sec <double>` | `1.0` | Seconds between consecutive ticks |
| `--weather <regime>` | `CLEAR` | One of `CLEAR`, `CLOUDY`, `HIGH_WIND`, `RAIN`, `FOG`, `STORM` |
| `--start-time <ISO-8601>` | `2026-04-15T12:00:00Z` | Base event-time timestamp |
| `--ground-truth-dir <path>` | `data/ground_truth` | Local directory for isolated `GroundTruthRecord` JSONL logs |
| `--bootstrap-servers <host:port>` | `localhost:9092` | Kafka broker address |
| `--wave-rate <double>` | `0.25` | Exponential arrival rate (waves/sec) |
| `--swarm-mean-size <double>` | `10.0` | Mean Poisson burst size for `coordinated_swarm` (clamped to `[5, 25]`) |
| `--missile-spawn-prob <double>` | `0.75` | Probability a `standoff_strike_uav` spawns 1–2 child missiles |
| `--resource-interval-sec <int>` | `10` | Interval (in simulated seconds) between `resource-events` snapshots |
| `--dry-run` | `false` | Skip Kafka publishing while still validating JSON serialization & writing ground truth |

---

## Running Tests

```bash
sbt "simulator/test"
```

Verifies seed reproducibility, monotonic event-time ordering across all 5 topics and 6 countermeasures, Section 6 RCS log-normal tier ordering, flight-phase transitions, weather-driven noise/dropout shifts, `parentTrackId` track-split linkage, swarm grouping, and strict ground-truth isolation.
