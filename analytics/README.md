# `analytics` Module (`cuas.analytics`)

Pure, deterministic Scala 2.13 analytical core implementing multi-sensor fusion, Bayesian threat classification, flight-phase/swarm detection, economic countermeasure optimization (`ExpectedLoss(c)`), side-by-side policy comparison, and streaming performance metrics—with **zero Spark/Kafka side effects** and **strict isolation from ground-truth labels**.

---

## Packages & Core Components

### 1. Statistical Fusion & Inference (`cuas.analytics.statistical`)
- **`SensorFusion` & `WeatherDegradationModel`**: Weather-adjusted inverse-variance precision weighting (`cuas.common.statistics.PrecisionWeighting`) fusing overlapping continuous measurements (speed, altitude, range) across Radar, Acoustic, and EO/IR sensors.
- **`BayesianThreatClassifier`**: Log-likelihood Bayesian classifier over all 7 `ThreatArchetype`s strictly from observed multi-sensor features (kinematics, log-normal RCS, RF activity/frequency/GNSS/ELINT, acoustic SPL/frequency, EO/IR thermal signature, swarm density, radar track-split `parent_track_id`) and weather context:
  $$\ell(C) = \log P(C) + \sum_{s \in \text{observed}} \log P(x_s \mid C, \text{weather})$$
  Outputs calibrated class posteriors, top-1 predicted archetype, and posterior-expected threat/asset values ($V_{\text{inferred\_uas}}$, $V_{\text{asset\_risk}}$).
- **`TrackPhaseDetector`**: Deterministic state transition detector for `TRANSIT`, `LOITER`, `TERMINAL_DIVE`, `STANDOFF_ORBIT`, and `INBOUND_MISSILE`, plus spatial-temporal connected-component swarm cluster detection.
- **`DistributedWelford`**: Monoid helpers built on `cuas.common.statistics.WelfordStats` (Chan's parallel variance combine) for exact distributed mean, variance, precision, and dropout-rate rollups.

### 2. Economic Policy Optimizer (`cuas.analytics.economics`)
- **`ExpectedLossOptimizer`**: Evaluates all six countermeasures (`signal_jamming`, `gps_jamming`, `laser_guns`, `microwave_attack`, `burst_shell`, `missiles`) under:
  $$\text{ExpectedLoss}(c) = \text{Cost}_{\text{shot}}(c) + \bigl(1 - P_{\text{kill}}(c, \text{state})\bigr) \cdot \bigl(V_{\text{inferred\_uas}} + V_{\text{collateral}}(c) + V_{\text{asset\_risk}}\bigr)$$
  Enforces strict pre-scoring eligibility gating for operational status, remaining inventory, cooldowns, range/altitude envelopes, RF-silent/low-GNSS constraints, and weather/LOS blocking (e.g., `laser_guns` blocked in `FOG`/`STORM` or obscured LOS).
- **`PolicyComparisonEngine`**: Evaluates three policies side-by-side on identical threat streams with **independent per-policy inventory and cooldown state**:
  1. `cost_aware`: Minimizes `ExpectedLoss(c)`.
  2. `always_highest_pkill`: Naive conservative baseline selecting the eligible effector with highest $P_{\text{kill}}$.
  3. `fixed_priority`: Naive fixed-escalation baseline (`burst_shell` $\rightarrow$ `missiles` $\rightarrow$ `laser_guns` $\rightarrow$ `microwave_attack` $\rightarrow$ `signal_jamming` $\rightarrow$ `gps_jamming`).

### 3. Performance & Quality Metrics (`cuas.analytics.performance`)
- **`PerformanceMetrics`**: Pure functions for event throughput (`events/sec`), latency percentiles (`p50`/`p95`/`p99`), and multi-stream `DataQualityRollup` aggregation.

---

## Running Tests

```bash
sbt "analytics/test"
# or:
make test-analytics
```

- **`StatisticalAnalyticsSpec`**: Verifies weather-adjusted precision weighting, Bayesian classification across archetypes, phase/swarm detection, distributed Welford merge accuracy, latency percentiles, and quality rollups.
- **`EconomicPolicySpec`**: Verifies envelope/inventory/cooldown/weather/LOS eligibility gating, archetype-specific optimal countermeasure selection, and cumulative cost + expected-loss savings of `cost_aware` over both naive baselines with independent magazine depletion.
