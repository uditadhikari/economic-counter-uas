# C-UAS Experiments — Offline Validation, Benchmarks & Presentation

This folder contains Stage 5 (**Presentation & Offline Validation**) of the **C-UAS Multi-Sensor Economic Defense Optimizer**:

- Reading all 6 Gold Delta Lake tables plus `silver_sensor_observations` directly from `data/delta/` (with Parquet/CSV fallback).
- Joining **offline** with isolated ground-truth logs (`data/ground_truth/*.jsonl`) on `track_id` (preserving strict zero-leakage isolation during streaming).
- Validating empirical sensor noise and weather-regime degradation against [`docs/statistical_assumptions.md`](../docs/statistical_assumptions.md).
- Generating publication-ready **300-DPI PNG** and **interactive Plotly HTML** charts and an executable **Jupyter analysis notebook** covering all 4 Core Analytical Questions.

---

## Directory Layout

```text
experiments/
├── README.md                                  # This guide
├── requirements.txt                           # Pinned Python dependencies
├── validation/
│   └── evaluate_pipeline.py                   # Delta/CSV loader + offline ground-truth join
├── benchmarks/
│   ├── generate_charts.py                     # 300-DPI PNG + interactive Plotly HTML generator
│   ├── results/                               # Exported summary CSVs, gold_csv/, evaluation_summary.json
│   └── charts/                                # 01..05 PNG & interactive HTML charts
└── notebooks/
    └── cuas_analysis_report.ipynb             # Self-contained analysis report (all 4 analytical Qs)
```

---

## 1. One-Time Python Environment Setup

Run all commands from the **repository root** (`economic-counter-uas/`).

### Option A — Using `uv` (recommended, fastest)
```bash
uv venv .venv
uv pip install -r experiments/requirements.txt --python .venv/bin/python
source .venv/bin/activate
```

### Option B — Using standard `python3 -m venv`
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r experiments/requirements.txt
```

> If you already ran Step 6 in this workspace, `.venv/` is already created and ready—just run `source .venv/bin/activate` or invoke `.venv/bin/python` directly.

---

## 2. Quick Start (Run on Existing `data/delta/` + `data/ground_truth/`)

If you already have Gold and Silver Delta tables under `data/delta/` (e.g., after running `make stream-smoke && make gold-smoke`):

```bash
# 1. Run offline ground-truth evaluation & export summary CSVs + JSON
.venv/bin/python experiments/validation/evaluate_pipeline.py \
  --delta-dir data/delta \
  --ground-truth data/ground_truth \
  --output-dir experiments/benchmarks/results

# 2. Generate 300-DPI PNG + interactive Plotly HTML charts
.venv/bin/python experiments/benchmarks/generate_charts.py \
  --results-dir experiments/benchmarks/results \
  --charts-dir experiments/benchmarks/charts

# 3. Re-execute the Jupyter notebook headlessly (updates embedded tables & charts)
.venv/bin/jupyter nbconvert --to notebook --execute --inplace \
  experiments/notebooks/cuas_analysis_report.ipynb
```

> **Note on ground-truth matching:** When `--ground-truth` is a directory (`data/ground_truth`), `evaluate_pipeline.py` automatically selects the single `.jsonl` file with the highest `track_id` overlap against `data/delta/` to prevent cross-run `trk-000001` collisions. You can also pass an explicit file with `--ground-truth data/ground_truth/ground_truth_<scenario>_seed<seed>.jsonl`.

---

## 3. Reproducing the Full Multi-Weather Benchmark (`CLEAR` + `FOG` + `STORM`)

To run the full pipeline from scratch across three distinct weather regimes (~516 tracks, ~51,900 events) with collision-free offline joins:

### Step A — Start Kafka (if not already running)
```bash
make kafka-up
```

### Step B — Run Each Weather Scenario Through Kafka → Bronze/Silver → Gold

Helper snippet to clear Kafka topics cleanly between scenarios:
```bash
reset_topics() {
  for t in radar-events rf-events acoustic-events eoir-events resource-events weather-events; do
    docker exec cuas-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$t" 2>/dev/null || true
  done
  sleep 2
  make kafka-topics
}
```

#### 1. `CLEAR` Scenario (200+ tracks → `data/delta`)
```bash
rm -rf data/delta data/checkpoints
reset_topics
sbt \
  "weather-collector/run --region-id sector-alpha --mode mock --mock-seed 42 --max-polls 1 --poll-interval-sec 1 --bootstrap-servers localhost:9092" \
  "simulator/run --seed 42 --scenario-id bench-clear --tracks 200 --ticks-per-track 25 --weather CLEAR --bootstrap-servers localhost:9092" \
  "streaming/runMain cuas.stream.pipeline.BronzeSilverSmokeApp --bootstrap-servers localhost:9092 --delta-dir data/delta --checkpoint-dir data/checkpoints --watermark-delay 10m --weather-alignment as-of-or-latest" \
  "streaming/runMain cuas.stream.gold.GoldSmokeApp --delta-dir data/delta --checkpoint-dir data/checkpoints"
```

#### 2. `FOG` Scenario (120+ tracks → `data/delta_bench_fog`)
```bash
rm -rf data/delta_bench_fog data/checkpoints_bench_fog
reset_topics
sbt \
  "weather-collector/run --region-id sector-alpha --mode mock --mock-seed 77 --max-polls 5 --poll-interval-sec 1 --bootstrap-servers localhost:9092" \
  "simulator/run --seed 77 --scenario-id bench-fog --tracks 120 --ticks-per-track 25 --weather FOG --bootstrap-servers localhost:9092" \
  "streaming/runMain cuas.stream.pipeline.BronzeSilverSmokeApp --bootstrap-servers localhost:9092 --delta-dir data/delta_bench_fog --checkpoint-dir data/checkpoints_bench_fog --watermark-delay 10m --weather-alignment as-of-or-latest" \
  "streaming/runMain cuas.stream.gold.GoldSmokeApp --delta-dir data/delta_bench_fog --checkpoint-dir data/checkpoints_bench_fog"
```

#### 3. `STORM` Scenario (180+ tracks → `data/delta_bench_storm`)
```bash
rm -rf data/delta_bench_storm data/checkpoints_bench_storm
reset_topics
sbt \
  "weather-collector/run --region-id sector-alpha --mode mock --mock-seed 99 --max-polls 6 --poll-interval-sec 1 --bootstrap-servers localhost:9092" \
  "simulator/run --seed 99 --scenario-id bench-storm --tracks 180 --ticks-per-track 25 --weather STORM --bootstrap-servers localhost:9092" \
  "streaming/runMain cuas.stream.pipeline.BronzeSilverSmokeApp --bootstrap-servers localhost:9092 --delta-dir data/delta_bench_storm --checkpoint-dir data/checkpoints_bench_storm --watermark-delay 10m --weather-alignment as-of-or-latest" \
  "streaming/runMain cuas.stream.gold.GoldSmokeApp --delta-dir data/delta_bench_storm --checkpoint-dir data/checkpoints_bench_storm"
```

### Step C — Run Combined Multi-Weather Evaluation, Charts & Notebook
```bash
# Offline ground-truth join across all 3 weather regimes (scoped per run to avoid track_id collisions)
.venv/bin/python experiments/validation/evaluate_pipeline.py \
  --run clear=data/delta::data/ground_truth/ground_truth_bench-clear_seed42.jsonl \
  --run fog=data/delta_bench_fog::data/ground_truth/ground_truth_bench-fog_seed77.jsonl \
  --run storm=data/delta_bench_storm::data/ground_truth/ground_truth_bench-storm_seed99.jsonl \
  --output-dir experiments/benchmarks/results

# Regenerate all 5 static PNGs + interactive HTML figures
.venv/bin/python experiments/benchmarks/generate_charts.py \
  --results-dir experiments/benchmarks/results \
  --charts-dir experiments/benchmarks/charts

# Re-execute the Jupyter analysis report
.venv/bin/jupyter nbconvert --to notebook --execute --inplace \
  experiments/notebooks/cuas_analysis_report.ipynb
```

---

## 4. Viewing the Interactive Charts & Notebook

### Open Interactive Plotly HTML Charts in Your Browser (macOS)
```bash
open experiments/benchmarks/charts/*.html
```

### Launch Jupyter Lab / Notebook Interactively
```bash
.venv/bin/jupyter lab experiments/notebooks/cuas_analysis_report.ipynb
```

---

## 5. CSV / Parquet Fallback Mode

If you want to run `evaluate_pipeline.py` without local Delta tables (using previously exported CSV or Parquet snapshots):

```bash
.venv/bin/python experiments/validation/evaluate_pipeline.py \
  --delta-dir /nonexistent \
  --fallback-dir experiments/benchmarks/results/gold_csv \
  --ground-truth data/ground_truth/ground_truth_bench-clear_seed42.jsonl \
  --output-dir experiments/benchmarks/results \
  --no-export-raw-gold
```

---

## 6. Key Outputs Reference

| Artifact | Path | Description |
| :--- | :--- | :--- |
| Master Summary JSON | `benchmarks/results/evaluation_summary.json` | Headline accuracy, cost errors, policy savings, throughput, latency & DQ KPIs |
| Policy & Adaptation CSVs | `benchmarks/results/policy_comparison_summary.csv`, `effector_mix_by_policy.csv`, `effector_by_true_class.csv`, `phase_and_swarm_adaptation.csv` | Economic comparison and phase/swarm/track-split effector breakdown |
| Ground-Truth Validation CSVs | `benchmarks/results/confusion_matrix.csv`, `classification_metrics_by_class.csv`, `cost_estimation_errors.csv`, `weather_sensitivity_validation.csv`, `synthetic_distribution_validation.csv` | Offline accuracy, cost estimation error, and empirical vs. theoretical weather/distribution validation |
| Chart 1 | `benchmarks/charts/01_cumulative_economics.(png\|html)` | Cumulative defense spend & expected economic loss across policies |
| Chart 2 | `benchmarks/charts/02_effector_mix_by_policy.(png\|html)` | Effector mix by policy + cost-aware allocation heatmap by true archetype |
| Chart 3 | `benchmarks/charts/03_pipeline_performance_dq.(png\|html)` | Windowed throughput (events/sec), p50/p95/p99 latency, and stream DQ rates |
| Chart 4 | `benchmarks/charts/04_ground_truth_validation.(png\|html)` | 7-archetype confusion matrix + weather-regime dropout & $\sigma$ shift |
| Chart 5 | `benchmarks/charts/05_cost_inference_and_adaptation.(png\|html)` | Log-log inferred vs. true threat cost + flight-phase/swarm adaptation |
| Analysis Notebook | `notebooks/cuas_analysis_report.ipynb` | Executed report walking through all 4 Core Analytical Questions |
