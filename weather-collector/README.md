# `weather-collector` Module (`cuas.weather`)

Periodic meteorological poller built in Scala 2.13 using Java 17's built-in `HttpClient` and a zero-dependency RFC-8259 JSON parser. It fetches live observations from the **Open-Meteo REST API**, classifies them into discrete `WeatherRegime`s (`CLEAR`, `CLOUDY`, `HIGH_WIND`, `RAIN`, `FOG`, `STORM`), and publishes snake_case `WeatherEvent` JSON payloads to Kafka topic `weather-events` keyed by `region_id`.

---

## Source Modes

- `open-meteo`: Strict live HTTP polling against Open-Meteo (`/v1/forecast` `current` endpoint).
- `open-meteo-fallback` *(default)*: Attempts live Open-Meteo polling first and falls back to a seeded deterministic mock (`provider = "mock-fallback"`) if offline or unreachable.
- `mock`: Deterministic offline generator cycling through all 6 `WeatherRegime`s for local tests and demos.

---

## Quick Start (from repository root)

### 3 live polls to Kafka (1s interval)
```bash
sbt "weather-collector/run --region-id sector-alpha --lat 42.3601 --lon -71.0589 --mode open-meteo-fallback --max-polls 3 --poll-interval-sec 1 --bootstrap-servers localhost:9092"
```

### Continuous live polling (every 60s; Ctrl+C to stop)
```bash
sbt "weather-collector/run --region-id sector-alpha --mode open-meteo-fallback --poll-interval-sec 60 --bootstrap-servers localhost:9092"
```

### Offline mock mode (6 polls cycling all 6 regimes)
```bash
sbt "weather-collector/run --region-id sector-alpha --mode mock --mock-seed 42 --max-polls 6 --poll-interval-sec 1 --bootstrap-servers localhost:9092"
```

### Dry run (print JSON without Kafka)
```bash
sbt "weather-collector/run --region-id sector-alpha --mode open-meteo-fallback --max-polls 1 --dry-run"
```

---

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--region-id <str>` | `sector-alpha` | Geographic defense sector ID (used as Kafka partition key) |
| `--lat <double>` | `42.3601` | Latitude in `[-90, 90]` (default: Boston/Cambridge) |
| `--lon <double>` | `-71.0589` | Longitude in `[-180, 180]` |
| `--mode <mode>` | `open-meteo-fallback` | `open-meteo`, `open-meteo-fallback`, or `mock` |
| `--poll-interval-sec <int>` | `60` | Delay in seconds between consecutive polls |
| `--max-polls <int>` | *(unlimited)* | Optional cap on total polls (omit for continuous polling) |
| `--source-id <str>` | `open-meteo-poller-01` | Envelope `source_id` metadata |
| `--api-url <url>` | `https://api.open-meteo.com/v1/forecast` | Base REST API URL |
| `--mock-seed <long>` | `42` | Seed used by `mock` and `mock-fallback` modes |
| `--bootstrap-servers <host:port>` | `localhost:9092` | Kafka broker address |
| `--http-timeout-sec <int>` | `10` | HTTP connect & request timeout in seconds |
| `--dry-run` | `false` | Print serialized `WeatherEvent` JSON to stdout instead of publishing to Kafka |

---

## `WeatherRegime` Classification Priority

Evaluated in strict priority order (documented in [`../docs/statistical_assumptions.md`](../docs/statistical_assumptions.md)):

1. `STORM`: WMO code `{95, 96, 99}`, OR (`precip >= 7.5 mm/hr` AND `wind >= 12.0 m/s`), OR (`precip >= 2.0 mm/hr` AND `wind >= 18.0 m/s`)
2. `FOG`: WMO code `{45, 48}`, OR `visibility < 1,000 m`
3. `RAIN`: WMO code `{51..67, 71..77, 80..86}`, OR `precip >= 0.5 mm/hr`
4. `HIGH_WIND`: `wind >= 10.8 m/s`
5. `CLOUDY`: `cloud_cover >= 50%`, OR WMO code `{2, 3}`
6. `CLEAR`: default

---

## Running Tests

```bash
sbt "weather-collector/test"
```

Verifies RFC-8259 JSON parsing, all 6 `WeatherRegimeMapper` priority rules, Open-Meteo `current` payload parsing (including missing/null fields and invalid inputs), mock reproducibility, offline fallback recovery, and CLI config validation.
