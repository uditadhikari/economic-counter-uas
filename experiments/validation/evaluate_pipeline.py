#!/usr/bin/env python3
"""Offline Ground-Truth Evaluation & Pipeline Validation for C-UAS Streaming Analytics.

Reads all 6 Gold Delta tables plus `silver_sensor_observations` directly from
`data/delta/` (with Parquet/CSV fallback), joins offline with isolated
ground-truth JSONL records in `data/ground_truth/` on `track_id`, validates
synthetic sensor distributions and weather degradation against
`docs/statistical_assumptions.md`, and exports summary CSVs + JSON metrics to
`experiments/benchmarks/results/`.

Usage:
  # Single Delta directory (auto-matches best ground-truth JSONL)
  python experiments/validation/evaluate_pipeline.py \
      --delta-dir data/delta \
      --ground-truth data/ground_truth \
      --output-dir experiments/benchmarks/results

  # Multi-weather benchmark runs (collision-free track_id scoping per run)
  python experiments/validation/evaluate_pipeline.py \
      --run clear=data/delta::data/ground_truth/ground_truth_bench-clear_seed42.jsonl \
      --run fog=data/delta_fog::data/ground_truth/ground_truth_bench-fog_seed77.jsonl \
      --run storm=data/delta_storm::data/ground_truth/ground_truth_bench-storm_seed99.jsonl \
      --output-dir experiments/benchmarks/results
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

try:
    from deltalake import DeltaTable
except ImportError:  # pragma: no cover - fallback path
    DeltaTable = None  # type: ignore


# ---------------------------------------------------------------------------
# Reference Constants from docs/c_uas_streaming_analytics_architecture.md
# and docs/statistical_assumptions.md (Hypothetical Modeling Assumptions)
# ---------------------------------------------------------------------------

GOLD_TABLES: Tuple[str, ...] = (
    "gold_event_statistics",
    "gold_sensor_statistics",
    "gold_economic_metrics",
    "gold_policy_comparison",
    "gold_pipeline_performance",
    "gold_data_quality",
)

ALL_ARCHETYPES: Tuple[str, ...] = (
    "commercial_quadcopter",
    "low_rcs_rf_silent_scout",
    "low_altitude_fast_fpv",
    "loitering_munition",
    "coordinated_swarm",
    "standoff_strike_uav",
    "spawned_standoff_missile",
)

ARCHETYPE_LABELS: Dict[str, str] = {
    "commercial_quadcopter": "Commercial Quadcopter",
    "low_rcs_rf_silent_scout": "Low-RCS RF-Silent Scout",
    "low_altitude_fast_fpv": "Low-Alt Fast FPV",
    "loitering_munition": "Loitering Munition",
    "coordinated_swarm": "Coordinated Swarm",
    "standoff_strike_uav": "Standoff Strike UAV",
    "spawned_standoff_missile": "Spawned Standoff Missile",
}

ALL_COUNTERMEASURES: Tuple[str, ...] = (
    "signal_jamming",
    "gps_jamming",
    "laser_guns",
    "microwave_attack",
    "burst_shell",
    "missiles",
)

ALL_POLICIES: Tuple[str, ...] = (
    "cost_aware",
    "always_highest_pkill",
    "fixed_priority",
)

WEATHER_ORDER: Tuple[str, ...] = (
    "CLEAR",
    "CLOUDY",
    "HIGH_WIND",
    "RAIN",
    "FOG",
    "STORM",
)

# Theoretical archetype reference parameters (docs/statistical_assumptions.md Sections 2 & 3)
THEORETICAL_ARCHETYPES: Dict[str, Dict[str, float]] = {
    "commercial_quadcopter": {
        "true_cost_mean_usd": 1500.0,
        "true_asset_risk_usd": 15000.0,
        "speed_mean_mps": 17.0,
        "altitude_mean_m": 120.0,
        "rcs_median_sqm": 0.030,
        "radar_det_prob_clear": 0.90,
        "rf_active_prob": 0.96,
        "acoustic_spl_base_db": 64.0,
        "acoustic_freq_hz": 185.0,
        "thermal_k": 318.0,
    },
    "low_rcs_rf_silent_scout": {
        "true_cost_mean_usd": 8500.0,
        "true_asset_risk_usd": 45000.0,
        "speed_mean_mps": 24.0,
        "altitude_mean_m": 110.0,
        "rcs_median_sqm": 0.008,
        "radar_det_prob_clear": 0.68,
        "rf_active_prob": 0.03,
        "acoustic_spl_base_db": 58.0,
        "acoustic_freq_hz": 145.0,
        "thermal_k": 314.0,
    },
    "low_altitude_fast_fpv": {
        "true_cost_mean_usd": 4500.0,
        "true_asset_risk_usd": 120000.0,
        "speed_mean_mps": 56.0,
        "altitude_mean_m": 35.0,
        "rcs_median_sqm": 0.005,
        "radar_det_prob_clear": 0.82,
        "rf_active_prob": 0.70,
        "acoustic_spl_base_db": 74.0,
        "acoustic_freq_hz": 360.0,
        "thermal_k": 332.0,
    },
    "loitering_munition": {
        "true_cost_mean_usd": 55000.0,
        "true_asset_risk_usd": 350000.0,
        "speed_mean_mps": 48.0,  # blend of orbit (32-34) and terminal dive (85)
        "altitude_mean_m": 480.0,
        "rcs_median_sqm": 0.100,
        "radar_det_prob_clear": 0.95,
        "rf_active_prob": 0.55,
        "acoustic_spl_base_db": 78.0,
        "acoustic_freq_hz": 220.0,
        "thermal_k": 365.0,
    },
    "coordinated_swarm": {
        "true_cost_mean_usd": 3000.0,
        "true_asset_risk_usd": 250000.0,
        "speed_mean_mps": 30.0,
        "altitude_mean_m": 115.0,
        "rcs_median_sqm": 0.030,
        "radar_det_prob_clear": 0.90,
        "rf_active_prob": 0.88,
        "acoustic_spl_base_db": 76.0,
        "acoustic_freq_hz": 210.0,
        "thermal_k": 325.0,
    },
    "standoff_strike_uav": {
        "true_cost_mean_usd": 1100000.0,
        "true_asset_risk_usd": 600000.0,
        "speed_mean_mps": 66.0,
        "altitude_mean_m": 4150.0,
        "rcs_median_sqm": 0.800,
        "radar_det_prob_clear": 0.99,
        "rf_active_prob": 0.92,
        "acoustic_spl_base_db": 52.0,
        "acoustic_freq_hz": 110.0,
        "thermal_k": 430.0,
    },
    "spawned_standoff_missile": {
        "true_cost_mean_usd": 320000.0,
        "true_asset_risk_usd": 2500000.0,
        "speed_mean_mps": 275.0,
        "altitude_mean_m": 1600.0,  # descending 2000-3000m -> 50-300m
        "rcs_median_sqm": 0.020,
        "radar_det_prob_clear": 0.94,
        "rf_active_prob": 0.18,
        "acoustic_spl_base_db": 92.0,
        "acoustic_freq_hz": 480.0,
        "thermal_k": 620.0,
    },
}

# Theoretical weather degradation multipliers (docs/statistical_assumptions.md Section 4.1)
THEORETICAL_WEATHER_MULTIPLIERS: Dict[str, Dict[str, float]] = {
    "CLEAR": {
        "radar_sigma_mult": 1.00,
        "radar_det_mult": 1.00,
        "rf_sigma_mult": 1.00,
        "acoustic_sigma_mult": 1.00,
        "acoustic_det_mult": 1.00,
        "ambient_noise_shift_db": 0.0,
        "eoir_los_mult": 1.00,
        "eoir_sigma_mult": 1.00,
        "eoir_conf_scale": 1.00,
    },
    "CLOUDY": {
        "radar_sigma_mult": 1.05,
        "radar_det_mult": 0.99,
        "rf_sigma_mult": 1.02,
        "acoustic_sigma_mult": 1.05,
        "acoustic_det_mult": 0.98,
        "ambient_noise_shift_db": 2.0,
        "eoir_los_mult": 0.92,
        "eoir_sigma_mult": 1.10,
        "eoir_conf_scale": 0.95,
    },
    "HIGH_WIND": {
        "radar_sigma_mult": 1.12,
        "radar_det_mult": 0.97,
        "rf_sigma_mult": 1.05,
        "acoustic_sigma_mult": 1.85,
        "acoustic_det_mult": 0.58,
        "ambient_noise_shift_db": 16.0,
        "eoir_los_mult": 0.88,
        "eoir_sigma_mult": 1.20,
        "eoir_conf_scale": 0.92,
    },
    "RAIN": {
        "radar_sigma_mult": 1.35,
        "radar_det_mult": 0.90,
        "rf_sigma_mult": 1.15,
        "acoustic_sigma_mult": 1.60,
        "acoustic_det_mult": 0.68,
        "ambient_noise_shift_db": 12.0,
        "eoir_los_mult": 0.55,
        "eoir_sigma_mult": 1.65,
        "eoir_conf_scale": 0.74,
    },
    "FOG": {
        "radar_sigma_mult": 1.10,
        "radar_det_mult": 0.96,
        "rf_sigma_mult": 1.05,
        "acoustic_sigma_mult": 1.10,
        "acoustic_det_mult": 0.95,
        "ambient_noise_shift_db": 1.0,
        "eoir_los_mult": 0.22,
        "eoir_sigma_mult": 2.20,
        "eoir_conf_scale": 0.52,
    },
    "STORM": {
        "radar_sigma_mult": 1.75,
        "radar_det_mult": 0.78,
        "rf_sigma_mult": 1.35,
        "acoustic_sigma_mult": 2.30,
        "acoustic_det_mult": 0.35,
        "ambient_noise_shift_db": 22.0,
        "eoir_los_mult": 0.18,
        "eoir_sigma_mult": 2.60,
        "eoir_conf_scale": 0.45,
    },
}


@dataclass(frozen=True)
class RunSpec:
    label: str
    delta_dir: Path
    ground_truth_path: Path
    fallback_dir: Optional[Path] = None


# ---------------------------------------------------------------------------
# Delta / Parquet / CSV Loader with Graceful Fallback
# ---------------------------------------------------------------------------

def load_table(
    delta_dir: Path,
    table_name: str,
    fallback_dir: Optional[Path] = None,
) -> Tuple[pd.DataFrame, str]:
    """Load a Delta Lake table via `deltalake`, falling back to Parquet or CSV."""
    table_path = delta_dir / table_name

    # 1. Primary path: Delta Lake native reader
    if DeltaTable is not None and (table_path / "_delta_log").exists():
        try:
            df = DeltaTable(str(table_path)).to_pandas()
            return df, f"delta:{table_path}"
        except Exception as exc:
            print(f"[warn] Delta read failed for {table_path}: {exc}; trying fallback.", file=sys.stderr)

    # 2. Fallback: raw Parquet files inside table directory
    if table_path.is_dir():
        parquet_files = sorted(table_path.glob("*.parquet"))
        if parquet_files:
            df = pd.concat([pd.read_parquet(p) for p in parquet_files], ignore_index=True)
            return df, f"parquet:{table_path}"

    # 3. Fallback: exported Parquet or CSV in fallback_dir (or delta_dir)
    search_dirs = [d for d in (fallback_dir, delta_dir) if d is not None]
    for base in search_dirs:
        pq = base / f"{table_name}.parquet"
        if pq.is_file():
            return pd.read_parquet(pq), f"parquet:{pq}"
        csv = base / f"{table_name}.csv"
        if csv.is_file():
            return pd.read_csv(csv), f"csv:{csv}"

    return pd.DataFrame(), "missing"


def load_ground_truth_jsonl(path: Path) -> pd.DataFrame:
    """Read an isolated ground-truth JSONL file into a DataFrame."""
    records: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                records.append(json.loads(stripped))
            except json.JSONDecodeError as exc:
                print(f"[warn] Skipping malformed line {line_no} in {path}: {exc}", file=sys.stderr)
    df = pd.DataFrame(records)
    if not df.empty:
        df["ground_truth_file"] = path.name
    return df


def resolve_ground_truth(
    gt_path: Path,
    observed_track_ids: set[str],
) -> Tuple[pd.DataFrame, List[str]]:
    """Load ground-truth JSONL from a specific file or auto-select the best match in a dir."""
    if gt_path.is_file():
        return load_ground_truth_jsonl(gt_path), [str(gt_path)]

    if not gt_path.is_dir():
        raise FileNotFoundError(f"Ground-truth path does not exist: {gt_path}")

    candidates = sorted(gt_path.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not candidates:
        raise FileNotFoundError(f"No *.jsonl ground-truth files found in {gt_path}")

    best_df: Optional[pd.DataFrame] = None
    best_file: Optional[Path] = None
    best_score: Tuple[int, int, float] = (-1, -1, -1.0)

    for cand in candidates:
        df = load_ground_truth_jsonl(cand)
        if df.empty or "track_id" not in df.columns:
            continue
        gt_ids = set(df["track_id"].astype(str))
        overlap = len(observed_track_ids & gt_ids) if observed_track_ids else len(gt_ids)
        # Prefer highest overlap, then smallest symmetric difference (exact match), then newest mtime
        exact_bonus = -abs(len(gt_ids) - len(observed_track_ids)) if observed_track_ids else 0
        score = (overlap, exact_bonus, cand.stat().st_mtime)
        if score > best_score:
            best_score = score
            best_df = df
            best_file = cand

    if best_df is None or best_file is None:
        raise ValueError(f"No readable ground-truth records found in {gt_path}")

    return best_df, [str(best_file)]


def parse_run_spec(raw: str, fallback_dir: Optional[Path]) -> RunSpec:
    """Parse `label=delta_dir::ground_truth_path` into a RunSpec."""
    if "=" not in raw or "::" not in raw:
        raise ValueError(
            f"Invalid --run '{raw}'. Expected format: label=delta_dir::ground_truth_jsonl"
        )
    label, rest = raw.split("=", 1)
    delta_str, gt_str = rest.split("::", 1)
    return RunSpec(
        label=label.strip(),
        delta_dir=Path(delta_str.strip()),
        ground_truth_path=Path(gt_str.strip()),
        fallback_dir=fallback_dir,
    )


# ---------------------------------------------------------------------------
# Multi-Run Loading & Scoping
# ---------------------------------------------------------------------------

def load_all_runs(runs: Sequence[RunSpec]) -> Dict[str, Any]:
    """Load all Gold tables, Silver observations, and Ground Truth across 1+ runs."""
    collected: Dict[str, List[pd.DataFrame]] = {t: [] for t in GOLD_TABLES}
    collected["silver_sensor_observations"] = []
    gt_frames: List[pd.DataFrame] = []
    sources: Dict[str, Dict[str, str]] = {}
    gt_files_used: Dict[str, List[str]] = {}

    multi_run = len(runs) > 1

    for run in runs:
        run_sources: Dict[str, str] = {}
        run_tables: Dict[str, pd.DataFrame] = {}

        for tname in (*GOLD_TABLES, "silver_sensor_observations"):
            df, src = load_table(run.delta_dir, tname, run.fallback_dir)
            run_sources[tname] = src
            if not df.empty:
                df = df.copy()
                df["run_label"] = run.label
                if "track_id" in df.columns:
                    df["scoped_track_id"] = (
                        df["run_label"] + "::" + df["track_id"].astype(str)
                        if multi_run
                        else df["track_id"].astype(str)
                    )
            run_tables[tname] = df
            if not df.empty:
                collected[tname].append(df)

        # Gather observed track IDs for accurate ground-truth matching
        obs_ids: set[str] = set()
        for key in ("gold_economic_metrics", "silver_sensor_observations"):
            if not run_tables[key].empty and "track_id" in run_tables[key].columns:
                obs_ids |= set(run_tables[key]["track_id"].astype(str))

        gt_df, matched_files = resolve_ground_truth(run.ground_truth_path, obs_ids)
        gt_df = gt_df.copy()
        gt_df["run_label"] = run.label
        gt_df["scoped_track_id"] = (
            gt_df["run_label"] + "::" + gt_df["track_id"].astype(str)
            if multi_run
            else gt_df["track_id"].astype(str)
        )
        gt_frames.append(gt_df)
        sources[run.label] = run_sources
        gt_files_used[run.label] = matched_files

    merged: Dict[str, pd.DataFrame] = {
        name: (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame())
        for name, frames in collected.items()
    }
    merged["ground_truth"] = pd.concat(gt_frames, ignore_index=True) if gt_frames else pd.DataFrame()
    return {
        "tables": merged,
        "sources": sources,
        "ground_truth_files": gt_files_used,
        "multi_run": multi_run,
    }


# ---------------------------------------------------------------------------
# Analytical Computations
# ---------------------------------------------------------------------------

def safe_float(val: Any, default: float = 0.0) -> float:
    try:
        f = float(val)
        return default if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return default


def compute_policy_summary(
    gold_policy: pd.DataFrame,
    gold_econ: pd.DataFrame,
    gt: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Compute policy comparison, cumulative timeseries, effector mix, and phase/swarm adaptation."""
    # 1. Final cumulative policy snapshot per run (max batch_id per run_label & policy_name)
    if not gold_policy.empty:
        latest_batch = (
            gold_policy.sort_values("batch_id")
            .groupby(["run_label", "policy_name"], as_index=False)
            .last()
        )
        agg_cols = [
            "total_engagements",
            "engaged_count",
            "unengaged_count",
            "cumulative_shot_cost_usd",
            "cumulative_residual_risk_usd",
            "cumulative_expected_loss_usd",
            "signal_jamming_shots",
            "gps_jamming_shots",
            "laser_guns_shots",
            "microwave_attack_shots",
            "burst_shell_shots",
            "missiles_shots",
        ]
        # Weighted avg_p_kill across runs by total_engagements
        latest_batch["_pkill_weighted"] = (
            latest_batch["avg_p_kill"] * latest_batch["total_engagements"]
        )
        policy_summary = latest_batch.groupby("policy_name", as_index=False)[
            agg_cols + ["_pkill_weighted"]
        ].sum()
        policy_summary["avg_shot_cost_usd"] = np.where(
            policy_summary["total_engagements"] > 0,
            policy_summary["cumulative_shot_cost_usd"] / policy_summary["total_engagements"],
            0.0,
        )
        policy_summary["avg_p_kill"] = np.where(
            policy_summary["total_engagements"] > 0,
            policy_summary["_pkill_weighted"] / policy_summary["total_engagements"],
            0.0,
        )
        policy_summary = policy_summary.drop(columns=["_pkill_weighted"])
    elif not gold_econ.empty:
        rows = []
        for pname, grp in gold_econ.groupby("policy_name"):
            shots = grp["chosen_countermeasure"].fillna("unengaged").value_counts().to_dict()
            rows.append(
                {
                    "policy_name": pname,
                    "total_engagements": len(grp),
                    "engaged_count": int((~grp["no_eligible_effector"]).sum()),
                    "unengaged_count": int(grp["no_eligible_effector"].sum()),
                    "cumulative_shot_cost_usd": float(grp["shot_cost_usd"].sum()),
                    "cumulative_residual_risk_usd": float(grp["residual_risk_usd"].sum()),
                    "cumulative_expected_loss_usd": float(grp["expected_loss_usd"].sum()),
                    "avg_shot_cost_usd": float(grp["shot_cost_usd"].mean()),
                    "avg_p_kill": float(grp["p_kill"].mean()),
                    **{f"{cm}_shots": int(shots.get(cm, 0)) for cm in ALL_COUNTERMEASURES},
                }
            )
        policy_summary = pd.DataFrame(rows)
    else:
        policy_summary = pd.DataFrame()

    # Recompute exact savings columns against both baselines
    if not policy_summary.empty:
        by_pol = policy_summary.set_index("policy_name")
        hp_cost = float(by_pol.loc["always_highest_pkill", "cumulative_shot_cost_usd"]) if "always_highest_pkill" in by_pol.index else 0.0
        hp_loss = float(by_pol.loc["always_highest_pkill", "cumulative_expected_loss_usd"]) if "always_highest_pkill" in by_pol.index else 0.0
        fp_cost = float(by_pol.loc["fixed_priority", "cumulative_shot_cost_usd"]) if "fixed_priority" in by_pol.index else 0.0
        fp_loss = float(by_pol.loc["fixed_priority", "cumulative_expected_loss_usd"]) if "fixed_priority" in by_pol.index else 0.0

        policy_summary["cost_savings_vs_highest_pkill_usd"] = hp_cost - policy_summary["cumulative_shot_cost_usd"]
        policy_summary["cost_savings_vs_highest_pkill_pct"] = np.where(
            hp_cost > 0, (hp_cost - policy_summary["cumulative_shot_cost_usd"]) / hp_cost * 100.0, 0.0
        )
        policy_summary["expected_loss_savings_vs_highest_pkill_usd"] = hp_loss - policy_summary["cumulative_expected_loss_usd"]
        policy_summary["expected_loss_savings_vs_highest_pkill_pct"] = np.where(
            hp_loss > 0, (hp_loss - policy_summary["cumulative_expected_loss_usd"]) / hp_loss * 100.0, 0.0
        )
        policy_summary["cost_savings_vs_fixed_priority_usd"] = fp_cost - policy_summary["cumulative_shot_cost_usd"]
        policy_summary["cost_savings_vs_fixed_priority_pct"] = np.where(
            fp_cost > 0, (fp_cost - policy_summary["cumulative_shot_cost_usd"]) / fp_cost * 100.0, 0.0
        )
        policy_summary["expected_loss_savings_vs_fixed_priority_usd"] = fp_loss - policy_summary["cumulative_expected_loss_usd"]
        policy_summary["expected_loss_savings_vs_fixed_priority_pct"] = np.where(
            fp_loss > 0, (fp_loss - policy_summary["cumulative_expected_loss_usd"]) / fp_loss * 100.0, 0.0
        )
        order_map = {p: i for i, p in enumerate(ALL_POLICIES)}
        policy_summary["_ord"] = policy_summary["policy_name"].map(lambda x: order_map.get(x, 99))
        policy_summary = policy_summary.sort_values("_ord").drop(columns=["_ord"]).reset_index(drop=True)

    # 2. Cumulative economics timeseries across engagement sequence
    if not gold_econ.empty:
        ts_frames = []
        for pname, grp in gold_econ.groupby("policy_name"):
            g = grp.sort_values(["run_label", "event_time", "track_id", "batch_id"]).reset_index(drop=True)
            g["engagement_index"] = np.arange(1, len(g) + 1)
            g["cum_shot_cost_usd"] = g["shot_cost_usd"].cumsum()
            g["cum_residual_risk_usd"] = g["residual_risk_usd"].cumsum()
            g["cum_expected_loss_usd"] = g["expected_loss_usd"].cumsum()
            ts_frames.append(
                g[
                    [
                        "policy_name",
                        "run_label",
                        "weather_regime",
                        "engagement_index",
                        "event_time",
                        "scoped_track_id",
                        "flight_phase",
                        "predicted_class",
                        "chosen_countermeasure",
                        "shot_cost_usd",
                        "residual_risk_usd",
                        "expected_loss_usd",
                        "cum_shot_cost_usd",
                        "cum_residual_risk_usd",
                        "cum_expected_loss_usd",
                    ]
                ]
            )
        cum_timeseries = pd.concat(ts_frames, ignore_index=True)
    else:
        cum_timeseries = pd.DataFrame()

    # 3. Effector mix breakdown by policy
    effector_rows = []
    if not gold_econ.empty:
        for pname in ALL_POLICIES:
            sub = gold_econ[gold_econ["policy_name"] == pname]
            if sub.empty:
                continue
            total = len(sub)
            counts = sub["chosen_countermeasure"].fillna("unengaged").value_counts().to_dict()
            for cm in (*ALL_COUNTERMEASURES, "unengaged"):
                cnt = int(counts.get(cm, 0))
                cm_sub = sub[sub["chosen_countermeasure"].fillna("unengaged") == cm]
                effector_rows.append(
                    {
                        "policy_name": pname,
                        "countermeasure": cm,
                        "shot_count": cnt,
                        "share_pct": (cnt / total * 100.0) if total > 0 else 0.0,
                        "total_shot_cost_usd": float(cm_sub["shot_cost_usd"].sum()) if not cm_sub.empty else 0.0,
                        "avg_p_kill": float(cm_sub["p_kill"].mean()) if not cm_sub.empty else 0.0,
                    }
                )
    effector_mix = pd.DataFrame(effector_rows)

    # 4. Effector selection by TRUE drone class (joined offline with ground truth)
    effector_by_true = pd.DataFrame()
    if not gold_econ.empty and not gt.empty:
        econ_gt = gold_econ.merge(
            gt[["scoped_track_id", "true_drone_class", "true_cost_usd", "true_asset_risk_usd", "swarm_group_id"]],
            on="scoped_track_id",
            how="inner",
        )
        if not econ_gt.empty:
            econ_gt["effector_label"] = econ_gt["chosen_countermeasure"].fillna("unengaged")
            grouped = (
                econ_gt.groupby(["policy_name", "true_drone_class", "effector_label"], as_index=False)
                .agg(
                    engagements=("scoped_track_id", "count"),
                    avg_shot_cost_usd=("shot_cost_usd", "mean"),
                    total_shot_cost_usd=("shot_cost_usd", "sum"),
                    avg_p_kill=("p_kill", "mean"),
                    avg_expected_loss_usd=("expected_loss_usd", "mean"),
                )
            )
            totals = grouped.groupby(["policy_name", "true_drone_class"])["engagements"].transform("sum")
            grouped["share_within_class_pct"] = grouped["engagements"] / totals * 100.0
            effector_by_true = grouped

    # 5. Multi-stage phase, track-split & swarm adaptation (Core Analytical Question 3)
    adaptation_df = pd.DataFrame()
    if not gold_econ.empty:
        ca = gold_econ[gold_econ["policy_name"] == "cost_aware"].copy()
        if not ca.empty:
            ca["effector_label"] = ca["chosen_countermeasure"].fillna("unengaged")
            ca["is_swarm"] = ca["swarm_cluster_size"].fillna(1) >= 5
            ca["is_track_split"] = ca["parent_track_id"].notna() & (ca["parent_track_id"].astype(str) != "")
            ca["context_bucket"] = np.where(
                ca["is_track_split"],
                "TRACK_SPLIT_INBOUND_MISSILE",
                np.where(
                    ca["is_swarm"],
                    "SWARM_CLUSTER_" + ca["flight_phase"].astype(str),
                    "SOLO_" + ca["flight_phase"].astype(str),
                ),
            )
            adapt = (
                ca.groupby(["context_bucket", "flight_phase", "is_swarm", "is_track_split", "effector_label"], as_index=False)
                .agg(
                    engagements=("scoped_track_id", "count"),
                    avg_shot_cost_usd=("shot_cost_usd", "mean"),
                    avg_p_kill=("p_kill", "mean"),
                    avg_expected_loss_usd=("expected_loss_usd", "mean"),
                )
            )
            bucket_totals = adapt.groupby("context_bucket")["engagements"].transform("sum")
            adapt["share_pct"] = adapt["engagements"] / bucket_totals * 100.0
            adaptation_df = adapt.sort_values(["context_bucket", "engagements"], ascending=[True, False])

    return policy_summary, cum_timeseries, effector_mix, effector_by_true, adaptation_df


def compute_classification_and_cost_validation(
    gold_econ: pd.DataFrame,
    gt: pd.DataFrame,
) -> Dict[str, Any]:
    """Offline join on track_id to evaluate threat classification & economic value inference."""
    if gold_econ.empty or gt.empty:
        return {
            "confusion_matrix": pd.DataFrame(),
            "class_metrics": pd.DataFrame(),
            "weather_accuracy": pd.DataFrame(),
            "cost_errors": pd.DataFrame(),
            "track_predictions": pd.DataFrame(),
            "summary": {},
        }

    # Use cost_aware rows for inference evaluation (all 3 policies share identical classifier outputs)
    ca = gold_econ[gold_econ["policy_name"] == "cost_aware"].copy()
    if ca.empty:
        ca = gold_econ.drop_duplicates(subset=["scoped_track_id", "event_time", "flight_phase"]).copy()

    # Join per-engagement rows with ground truth
    eng_joined = ca.merge(
        gt[
            [
                "scoped_track_id",
                "track_id",
                "scenario_id",
                "seed",
                "true_drone_class",
                "true_cost_usd",
                "true_asset_risk_usd",
                "swarm_group_id",
                "parent_track_id",
            ]
        ].rename(columns={"parent_track_id": "gt_parent_track_id"}),
        on="scoped_track_id",
        how="inner",
        suffixes=("", "_gt"),
    )

    if eng_joined.empty:
        return {
            "confusion_matrix": pd.DataFrame(),
            "class_metrics": pd.DataFrame(),
            "weather_accuracy": pd.DataFrame(),
            "cost_errors": pd.DataFrame(),
            "track_predictions": pd.DataFrame(),
            "summary": {"matched_tracks": 0, "matched_engagements": 0},
        }

    # Track-level predictions: take the final (highest-evidence/latest) engagement per unique track
    track_preds = (
        eng_joined.sort_values(["scoped_track_id", "event_time", "batch_id"])
        .groupby("scoped_track_id", as_index=False)
        .last()
    )

    # Also attach chosen countermeasure for each baseline policy at the final engagement of each track
    for pol in ALL_POLICIES:
        pol_df = (
            gold_econ[gold_econ["policy_name"] == pol]
            .sort_values(["scoped_track_id", "event_time", "batch_id"])
            .groupby("scoped_track_id", as_index=False)
            .last()[["scoped_track_id", "chosen_countermeasure", "shot_cost_usd", "expected_loss_usd"]]
            .rename(
                columns={
                    "chosen_countermeasure": f"{pol}_effector",
                    "shot_cost_usd": f"{pol}_shot_cost_usd",
                    "expected_loss_usd": f"{pol}_expected_loss_usd",
                }
            )
        )
        track_preds = track_preds.merge(pol_df, on="scoped_track_id", how="left")

    track_preds["correct"] = track_preds["predicted_class"] == track_preds["true_drone_class"]
    eng_joined["correct"] = eng_joined["predicted_class"] == eng_joined["true_drone_class"]

    # 7x7 Confusion Matrix (track-level)
    cm_counts = pd.crosstab(
        pd.Categorical(track_preds["true_drone_class"], categories=ALL_ARCHETYPES),
        pd.Categorical(track_preds["predicted_class"], categories=ALL_ARCHETYPES),
        dropna=False,
    )
    cm_counts.index.name = "true_drone_class"
    cm_counts.columns.name = "predicted_class"

    # Per-class precision, recall, F1
    class_rows = []
    for cls in ALL_ARCHETYPES:
        tp = int(cm_counts.loc[cls, cls])
        support = int(cm_counts.loc[cls, :].sum())
        pred_total = int(cm_counts.loc[:, cls].sum())
        prec = tp / pred_total if pred_total > 0 else 0.0
        rec = tp / support if support > 0 else 0.0
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
        class_rows.append(
            {
                "archetype": cls,
                "label": ARCHETYPE_LABELS.get(cls, cls),
                "support": support,
                "predicted_count": pred_total,
                "true_positives": tp,
                "precision": prec,
                "recall": rec,
                "f1_score": f1,
            }
        )
    class_metrics = pd.DataFrame(class_rows)
    present_classes = class_metrics[class_metrics["support"] > 0]
    track_accuracy = float(track_preds["correct"].mean())
    engagement_accuracy = float(eng_joined["correct"].mean())
    macro_f1 = float(present_classes["f1_score"].mean()) if not present_classes.empty else 0.0
    weighted_f1 = (
        float((present_classes["f1_score"] * present_classes["support"]).sum() / present_classes["support"].sum())
        if not present_classes.empty
        else 0.0
    )

    # Classification accuracy by weather regime
    weather_acc = (
        track_preds.groupby("weather_regime", as_index=False)
        .agg(
            tracks=("scoped_track_id", "count"),
            correct_tracks=("correct", "sum"),
            track_accuracy=("correct", "mean"),
            avg_confidence=("prediction_confidence", "mean"),
        )
    )
    weather_order_map = {w: i for i, w in enumerate(WEATHER_ORDER)}
    weather_acc["_ord"] = weather_acc["weather_regime"].map(lambda w: weather_order_map.get(w, 99))
    weather_acc = weather_acc.sort_values("_ord").drop(columns=["_ord"]).reset_index(drop=True)

    # Economic Value Estimation Error (inferred_uas_value_usd vs true_cost_usd)
    y_true = track_preds["true_cost_usd"].astype(float)
    y_pred = track_preds["inferred_uas_value_usd"].astype(float)
    abs_err = (y_pred - y_true).abs()
    pct_err = abs_err / y_true.clip(lower=1.0) * 100.0
    log10_err = (np.log10(y_pred.clip(lower=1.0)) - np.log10(y_true.clip(lower=1.0))).abs()

    track_preds["cost_error_usd"] = y_pred - y_true
    track_preds["cost_abs_error_usd"] = abs_err
    track_preds["cost_abs_pct_error"] = pct_err
    track_preds["cost_log10_abs_error"] = log10_err

    asset_true = track_preds["true_asset_risk_usd"].astype(float)
    asset_pred = track_preds["inferred_asset_risk_usd"].astype(float)
    asset_abs_err = (asset_pred - asset_true).abs()
    asset_pct_err = asset_abs_err / asset_true.clip(lower=1.0) * 100.0

    def _cost_stats(sub: pd.DataFrame, group_name: str) -> Dict[str, Any]:
        yt = sub["true_cost_usd"].astype(float)
        yp = sub["inferred_uas_value_usd"].astype(float)
        ae = (yp - yt).abs()
        pe = ae / yt.clip(lower=1.0) * 100.0
        le = (np.log10(yp.clip(lower=1.0)) - np.log10(yt.clip(lower=1.0))).abs()
        ss_res = float(((yp - yt) ** 2).sum())
        ss_tot = float(((yt - yt.mean()) ** 2).sum())
        r2 = 1.0 - (ss_res / ss_tot) if ss_tot > 0 else float("nan")
        corr = float(yt.corr(yp)) if len(sub) > 1 and yt.std() > 0 and yp.std() > 0 else float("nan")
        return {
            "group": group_name,
            "tracks": int(len(sub)),
            "true_cost_mean_usd": float(yt.mean()),
            "inferred_cost_mean_usd": float(yp.mean()),
            "mae_usd": float(ae.mean()),
            "rmse_usd": float(math.sqrt(((yp - yt) ** 2).mean())),
            "mape_pct": float(pe.mean()),
            "median_ape_pct": float(pe.median()),
            "mean_log10_abs_error": float(le.mean()),
            "pearson_r": safe_float(corr, float("nan")),
            "r2_score": safe_float(r2, float("nan")),
        }

    cost_rows = [_cost_stats(track_preds, "ALL")]
    for cls in ALL_ARCHETYPES:
        sub = track_preds[track_preds["true_drone_class"] == cls]
        if not sub.empty:
            cost_rows.append(_cost_stats(sub, cls))
    cost_errors = pd.DataFrame(cost_rows)

    summary = {
        "total_ground_truth_tracks": int(gt["scoped_track_id"].nunique()),
        "matched_tracks": int(len(track_preds)),
        "track_coverage_pct": (
            float(len(track_preds)) / max(1, int(gt["scoped_track_id"].nunique())) * 100.0
        ),
        "matched_engagements": int(len(eng_joined)),
        "track_classification_accuracy_pct": track_accuracy * 100.0,
        "engagement_classification_accuracy_pct": engagement_accuracy * 100.0,
        "macro_f1": macro_f1,
        "weighted_f1": weighted_f1,
        "cost_mae_usd": float(abs_err.mean()),
        "cost_rmse_usd": float(math.sqrt(((y_pred - y_true) ** 2).mean())),
        "cost_mape_pct": float(pct_err.mean()),
        "cost_median_ape_pct": float(pct_err.median()),
        "cost_mean_log10_abs_error": float(log10_err.mean()),
        "cost_pearson_r": safe_float(float(y_true.corr(y_pred)) if len(track_preds) > 1 else 0.0),
        "cost_r2": safe_float(cost_rows[0]["r2_score"]),
        "asset_risk_mae_usd": float(asset_abs_err.mean()),
        "asset_risk_mape_pct": float(asset_pct_err.mean()),
    }

    return {
        "confusion_matrix": cm_counts.reset_index(),
        "class_metrics": class_metrics,
        "weather_accuracy": weather_acc,
        "cost_errors": cost_errors,
        "track_predictions": track_preds,
        "summary": summary,
    }


def compute_synthetic_and_weather_validation(
    silver_obs: pd.DataFrame,
    gold_sensor_stats: pd.DataFrame,
    gt: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Validate synthetic distributions and weather degradation against docs/statistical_assumptions.md."""
    # 1. Per-archetype synthetic distribution validation (Silver observations joined with ground truth)
    synth_rows: List[Dict[str, Any]] = []
    if not silver_obs.empty and not gt.empty:
        joined = silver_obs.merge(
            gt[["scoped_track_id", "true_drone_class", "true_cost_usd"]],
            on="scoped_track_id",
            how="inner",
        )
        for cls in ALL_ARCHETYPES:
            theo = THEORETICAL_ARCHETYPES[cls]
            sub = joined[joined["true_drone_class"] == cls]
            gt_cls = gt[gt["true_drone_class"] == cls]
            if sub.empty and gt_cls.empty:
                continue

            radar = sub[sub["sensor_type"] == "radar"]
            rf = sub[sub["sensor_type"] == "rf"]
            ac = sub[sub["sensor_type"] == "acoustic"]
            eoir = sub[sub["sensor_type"] == "eoir"]

            radar_valid = radar[radar["detection_available"] == True] if not radar.empty else radar
            eoir_valid = eoir[eoir["detection_available"] == True] if not eoir.empty else eoir
            ac_valid = ac[ac["detection_available"] == True] if not ac.empty else ac

            emp_cost_mean = float(gt_cls["true_cost_usd"].mean()) if not gt_cls.empty else float("nan")
            emp_speed_mean = float(radar_valid["speed_mps"].dropna().mean()) if not radar_valid.empty else float("nan")
            emp_speed_std = float(radar_valid["speed_mps"].dropna().std()) if len(radar_valid["speed_mps"].dropna()) > 1 else float("nan")
            emp_alt_mean = float(radar_valid["altitude_meters"].dropna().mean()) if not radar_valid.empty else float("nan")
            emp_rcs_med = float(radar_valid["rcs_sqm"].dropna().median()) if not radar_valid.empty else float("nan")
            emp_rf_active = float(rf["rf_active"].dropna().mean()) if not rf.empty and "rf_active" in rf else float("nan")
            emp_ac_freq = float(ac_valid["fundamental_freq_hz"].dropna().mean()) if not ac_valid.empty else float("nan")
            emp_ac_spl = float(ac_valid["sound_pressure_level_db"].dropna().mean()) if not ac_valid.empty else float("nan")
            emp_thermal = float(eoir_valid["thermal_signature_kelvin"].dropna().mean()) if not eoir_valid.empty else float("nan")

            synth_rows.append(
                {
                    "archetype": cls,
                    "label": ARCHETYPE_LABELS[cls],
                    "track_count": int(gt_cls["scoped_track_id"].nunique()),
                    "sensor_observations": int(len(sub)),
                    "theo_cost_mean_usd": theo["true_cost_mean_usd"],
                    "emp_cost_mean_usd": emp_cost_mean,
                    "theo_speed_mean_mps": theo["speed_mean_mps"],
                    "emp_speed_mean_mps": emp_speed_mean,
                    "emp_speed_std_mps": emp_speed_std,
                    "theo_altitude_mean_m": theo["altitude_mean_m"],
                    "emp_altitude_mean_m": emp_alt_mean,
                    "theo_rcs_median_sqm": theo["rcs_median_sqm"],
                    "emp_rcs_median_sqm": emp_rcs_med,
                    "theo_rf_active_rate": theo["rf_active_prob"],
                    "emp_rf_active_rate": emp_rf_active,
                    "theo_acoustic_freq_hz": theo["acoustic_freq_hz"],
                    "emp_acoustic_freq_hz": emp_ac_freq,
                    "theo_acoustic_spl_base_db": theo["acoustic_spl_base_db"],
                    "emp_acoustic_spl_mean_db": emp_ac_spl,
                    "theo_thermal_k": theo["thermal_k"],
                    "emp_thermal_mean_k": emp_thermal,
                }
            )
    synth_df = pd.DataFrame(synth_rows)

    # 2. Weather-sensitivity validation across (weather_regime, sensor_type)
    weather_rows: List[Dict[str, Any]] = []
    if not silver_obs.empty:
        obs = silver_obs.copy()
        obs["weather_regime_clean"] = obs["weather_regime"].fillna("UNKNOWN")

        # Baseline CLEAR (or lowest-severity available regime) std devs for empirical ratio calculation
        present_regimes = [
            w for w in WEATHER_ORDER if w in set(obs["weather_regime_clean"].unique())
        ]
        for extra in sorted(set(obs["weather_regime_clean"].unique()) - set(present_regimes)):
            present_regimes.append(extra)

        baseline_regime = "CLEAR" if "CLEAR" in present_regimes else (present_regimes[0] if present_regimes else "CLEAR")
        baseline_stats: Dict[str, Dict[str, float]] = {}
        for st in ("radar", "rf", "acoustic", "eoir"):
            bsub = obs[(obs["weather_regime_clean"] == baseline_regime) & (obs["sensor_type"] == st)]
            if bsub.empty:
                continue
            baseline_stats[st] = {
                "speed_std_mean": float(bsub["speed_std_dev_mps"].dropna().mean()) if "speed_std_dev_mps" in bsub else float("nan"),
                "alt_std_mean": float(bsub["altitude_std_dev_meters"].dropna().mean()) if "altitude_std_dev_meters" in bsub else float("nan"),
                "det_rate": float(bsub["detection_available"].mean()),
                "ambient_noise_db": float(bsub["ambient_noise_db"].dropna().mean()) if "ambient_noise_db" in bsub else float("nan"),
                "optical_conf": float(bsub["optical_confidence"].dropna().mean()) if "optical_confidence" in bsub else float("nan"),
            }

        for regime in present_regimes:
            theo_w = THEORETICAL_WEATHER_MULTIPLIERS.get(regime, {})
            for st in ("radar", "rf", "acoustic", "eoir"):
                sub = obs[(obs["weather_regime_clean"] == regime) & (obs["sensor_type"] == st)]
                if sub.empty:
                    continue
                total = int(len(sub))
                valid = int((sub["detection_available"] == True).sum())
                missing = int((sub["is_missing_observation"] == True).sum())
                det_rate = valid / total if total > 0 else 0.0
                dropout_rate = 1.0 - det_rate

                speed_std_mean = float(sub["speed_std_dev_mps"].dropna().mean()) if not sub["speed_std_dev_mps"].dropna().empty else float("nan")
                alt_std_mean = float(sub["altitude_std_dev_meters"].dropna().mean()) if not sub["altitude_std_dev_meters"].dropna().empty else float("nan")
                speed_precision = float((1.0 / (sub["speed_std_dev_mps"].dropna() ** 2)).mean()) if not sub["speed_std_dev_mps"].dropna().empty else float("nan")
                ambient_db = float(sub["ambient_noise_db"].dropna().mean()) if not sub["ambient_noise_db"].dropna().empty else float("nan")
                opt_conf = float(sub["optical_confidence"].dropna().mean()) if not sub["optical_confidence"].dropna().empty else float("nan")
                los_rate = float(sub["line_of_sight_clear"].dropna().mean()) if not sub["line_of_sight_clear"].dropna().empty else float("nan")

                base = baseline_stats.get(st, {})
                emp_sigma_ratio = (
                    speed_std_mean / base["speed_std_mean"]
                    if not math.isnan(speed_std_mean) and base.get("speed_std_mean", 0) > 0 and not math.isnan(base.get("speed_std_mean", float("nan")))
                    else float("nan")
                )
                emp_det_ratio = (
                    det_rate / base["det_rate"]
                    if base.get("det_rate", 0) > 0
                    else float("nan")
                )
                emp_ambient_shift = (
                    ambient_db - base["ambient_noise_db"]
                    if not math.isnan(ambient_db) and not math.isnan(base.get("ambient_noise_db", float("nan")))
                    else float("nan")
                )

                # Theoretical expectations mapped per sensor
                if st == "radar":
                    theo_sigma = theo_w.get("radar_sigma_mult", float("nan"))
                    theo_det = theo_w.get("radar_det_mult", float("nan"))
                elif st == "rf":
                    theo_sigma = theo_w.get("rf_sigma_mult", float("nan"))
                    theo_det = 1.0
                elif st == "acoustic":
                    theo_sigma = theo_w.get("acoustic_sigma_mult", float("nan"))
                    theo_det = theo_w.get("acoustic_det_mult", float("nan"))
                else:  # eoir
                    theo_sigma = theo_w.get("eoir_sigma_mult", float("nan"))
                    theo_det = theo_w.get("eoir_los_mult", float("nan"))

                weather_rows.append(
                    {
                        "weather_regime": regime,
                        "sensor_type": st,
                        "baseline_regime": baseline_regime,
                        "total_observations": total,
                        "valid_detections": valid,
                        "missing_observations": missing,
                        "detection_rate": det_rate,
                        "dropout_rate": dropout_rate,
                        "emp_det_ratio_vs_baseline": emp_det_ratio,
                        "theo_det_mult": theo_det,
                        "emp_speed_std_mps": speed_std_mean,
                        "emp_alt_std_m": alt_std_mean,
                        "emp_speed_precision": speed_precision,
                        "emp_sigma_ratio_vs_baseline": emp_sigma_ratio,
                        "theo_sigma_mult": theo_sigma,
                        "emp_ambient_noise_db": ambient_db,
                        "emp_ambient_shift_db": emp_ambient_shift,
                        "theo_ambient_shift_db": theo_w.get("ambient_noise_shift_db", float("nan")) if st == "acoustic" else float("nan"),
                        "emp_eoir_los_rate": los_rate,
                        "emp_eoir_optical_conf": opt_conf,
                        "theo_eoir_conf_scale": theo_w.get("eoir_conf_scale", float("nan")) if st == "eoir" else float("nan"),
                    }
                )
    elif not gold_sensor_stats.empty:
        # Fallback if silver_sensor_observations unavailable
        g = gold_sensor_stats.groupby(["weather_regime", "sensor_type"], as_index=False).agg(
            total_observations=("total_observations", "sum"),
            valid_detections=("valid_detections", "sum"),
            missing_observations=("missing_observations", "sum"),
            emp_speed_std_mps=("speed_std_dev_mps", "mean"),
            emp_speed_precision=("avg_speed_precision", "mean"),
        )
        g["detection_rate"] = g["valid_detections"] / g["total_observations"].clip(lower=1)
        g["dropout_rate"] = 1.0 - g["detection_rate"]
        weather_rows = g.to_dict(orient="records")

    weather_df = pd.DataFrame(weather_rows)
    return synth_df, weather_df


def compute_performance_and_dq(
    gold_perf: pd.DataFrame,
    gold_dq: pd.DataFrame,
    gold_events: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """Summarize pipeline throughput, latency percentiles, data quality, and event stats."""
    perf_summary = pd.DataFrame()
    perf_kpis: Dict[str, Any] = {}
    if not gold_perf.empty:
        perf_summary = gold_perf.sort_values(["run_label", "batch_id", "window_start"]).reset_index(drop=True)
        # Aggregate per-batch (distinct batch_id per run) so we report both window-level and batch-level stats
        per_batch = (
            perf_summary.groupby(["run_label", "batch_id"], as_index=False)
            .agg(
                total_events=("event_count", "sum"),
                batch_processing_ms=("batch_processing_ms", "first"),
                p50_latency_ms=("p50_processing_latency_ms", "mean"),
                p95_latency_ms=("p95_processing_latency_ms", "mean"),
                p99_latency_ms=("p99_processing_latency_ms", "mean"),
                max_latency_ms=("max_processing_latency_ms", "max"),
            )
        )
        per_batch["batch_throughput_eps"] = np.where(
            per_batch["batch_processing_ms"] > 0,
            per_batch["total_events"] / (per_batch["batch_processing_ms"] / 1000.0),
            0.0,
        )
        total_events = int(perf_summary["event_count"].sum())
        total_proc_ms = int(per_batch["batch_processing_ms"].sum())
        perf_kpis = {
            "total_processed_events": total_events,
            "num_windows": int(len(perf_summary)),
            "num_batches": int(len(per_batch)),
            "overall_throughput_events_per_sec": (total_events / (total_proc_ms / 1000.0)) if total_proc_ms > 0 else 0.0,
            "mean_window_throughput_eps": float(perf_summary["throughput_events_per_sec"].mean()),
            "peak_window_throughput_eps": float(perf_summary["throughput_events_per_sec"].max()),
            "p50_latency_ms": float(perf_summary["p50_processing_latency_ms"].median()),
            "p95_latency_ms": float(perf_summary["p95_processing_latency_ms"].quantile(0.95)),
            "p99_latency_ms": float(perf_summary["p99_processing_latency_ms"].max()),
            "avg_batch_processing_ms": float(per_batch["batch_processing_ms"].mean()),
        }

    dq_summary = pd.DataFrame()
    dq_kpis: Dict[str, Any] = {}
    if not gold_dq.empty:
        dq_summary = (
            gold_dq.groupby("stream_name", as_index=False)
            .agg(
                total_records=("total_records", "sum"),
                valid_records=("valid_records", "sum"),
                quarantined_records=("quarantined_records", "sum"),
                duplicate_records=("duplicate_records", "sum"),
                missing_observation_count=("missing_observation_count", "sum"),
                late_arrival_count=("late_arrival_count", "sum"),
                avg_ingestion_lag_sec=("avg_ingestion_lag_sec", "mean"),
            )
        )
        denom = dq_summary["total_records"].clip(lower=1)
        dq_summary["valid_rate_pct"] = dq_summary["valid_records"] / denom * 100.0
        dq_summary["quarantine_rate_pct"] = dq_summary["quarantined_records"] / denom * 100.0
        dq_summary["duplicate_rate_pct"] = dq_summary["duplicate_records"] / denom * 100.0
        dq_summary["missing_observation_rate_pct"] = dq_summary["missing_observation_count"] / denom * 100.0
        dq_summary["late_arrival_rate_pct"] = dq_summary["late_arrival_count"] / denom * 100.0

        all_row = dq_summary[dq_summary["stream_name"] == "ALL"]
        if not all_row.empty:
            r = all_row.iloc[0]
            dq_kpis = {
                "total_records": int(r["total_records"]),
                "valid_rate_pct": float(r["valid_rate_pct"]),
                "quarantine_rate_pct": float(r["quarantine_rate_pct"]),
                "duplicate_rate_pct": float(r["duplicate_rate_pct"]),
                "missing_observation_rate_pct": float(r["missing_observation_rate_pct"]),
                "late_arrival_rate_pct": float(r["late_arrival_rate_pct"]),
            }

    event_summary = pd.DataFrame()
    event_kpis: Dict[str, Any] = {}
    if not gold_events.empty:
        event_summary = gold_events.sort_values(["run_label", "window_start"]).reset_index(drop=True)
        event_kpis = {
            "num_event_windows": int(len(event_summary)),
            "peak_active_tracks_in_window": int(event_summary["active_track_count"].max()),
            "total_window_observations": int(event_summary["total_observations"].sum()),
            "total_track_split_detections": int(event_summary["track_split_count"].sum()),
            "total_swarm_clusters_detected": int(event_summary["swarm_cluster_count"].sum()),
        }

    return perf_summary, dq_summary, event_summary, {
        "performance": perf_kpis,
        "data_quality": dq_kpis,
        "event_statistics": event_kpis,
    }


# ---------------------------------------------------------------------------
# Main Orchestrator
# ---------------------------------------------------------------------------

def run_evaluation(runs: Sequence[RunSpec], output_dir: Path, export_raw_gold: bool = True) -> Dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    loaded = load_all_runs(runs)
    tables: Dict[str, pd.DataFrame] = loaded["tables"]

    if export_raw_gold:
        raw_dir = output_dir / "gold_csv"
        raw_dir.mkdir(parents=True, exist_ok=True)
        for tname in GOLD_TABLES:
            if not tables[tname].empty:
                tables[tname].to_csv(raw_dir / f"{tname}.csv", index=False)

    policy_summary, cum_ts, effector_mix, effector_by_true, adaptation_df = compute_policy_summary(
        tables["gold_policy_comparison"],
        tables["gold_economic_metrics"],
        tables["ground_truth"],
    )

    cls_cost = compute_classification_and_cost_validation(
        tables["gold_economic_metrics"],
        tables["ground_truth"],
    )

    synth_df, weather_df = compute_synthetic_and_weather_validation(
        tables["silver_sensor_observations"],
        tables["gold_sensor_statistics"],
        tables["ground_truth"],
    )

    perf_df, dq_df, event_df, ops_kpis = compute_performance_and_dq(
        tables["gold_pipeline_performance"],
        tables["gold_data_quality"],
        tables["gold_event_statistics"],
    )

    # Export clean summary CSVs
    exports: Dict[str, pd.DataFrame] = {
        "policy_comparison_summary.csv": policy_summary,
        "cumulative_economics_timeseries.csv": cum_ts,
        "effector_mix_by_policy.csv": effector_mix,
        "effector_by_true_class.csv": effector_by_true,
        "phase_and_swarm_adaptation.csv": adaptation_df,
        "confusion_matrix.csv": cls_cost["confusion_matrix"],
        "classification_metrics_by_class.csv": cls_cost["class_metrics"],
        "classification_by_weather.csv": cls_cost["weather_accuracy"],
        "cost_estimation_errors.csv": cls_cost["cost_errors"],
        "track_level_predictions.csv": cls_cost["track_predictions"],
        "synthetic_distribution_validation.csv": synth_df,
        "weather_sensitivity_validation.csv": weather_df,
        "pipeline_performance_summary.csv": perf_df,
        "data_quality_summary.csv": dq_df,
        "event_statistics_summary.csv": event_df,
    }

    written_files: List[str] = []
    for fname, df in exports.items():
        out_path = output_dir / fname
        df.to_csv(out_path, index=False)
        written_files.append(str(out_path))

    # Build master evaluation_summary.json
    policy_records = policy_summary.to_dict(orient="records") if not policy_summary.empty else []
    summary_payload: Dict[str, Any] = {
        "runs": [
            {
                "label": r.label,
                "delta_dir": str(r.delta_dir),
                "ground_truth_files": loaded["ground_truth_files"].get(r.label, []),
                "table_sources": loaded["sources"].get(r.label, {}),
            }
            for r in runs
        ],
        "table_row_counts": {k: int(len(v)) for k, v in tables.items()},
        "offline_ground_truth_validation": cls_cost["summary"],
        "policy_comparison": policy_records,
        "operational_metrics": ops_kpis,
        "exported_csvs": written_files,
    }

    json_path = output_dir / "evaluation_summary.json"
    with json_path.open("w", encoding="utf-8") as fh:
        json.dump(summary_payload, fh, indent=2, default=str)

    return summary_payload


def print_console_report(summary: Dict[str, Any]) -> None:
    print("=" * 84)
    print("C-UAS STREAMING ANALYTICS — OFFLINE GROUND-TRUTH EVALUATION SUMMARY")
    print("=" * 84)
    print(f"Runs evaluated: {[r['label'] for r in summary['runs']]}")
    for r in summary["runs"]:
        print(f"  - {r['label']}: delta={r['delta_dir']} | gt={r['ground_truth_files']}")

    gt_val = summary.get("offline_ground_truth_validation", {})
    if gt_val:
        print("\n[1] Latent Threat & Cost Inference (Offline Ground-Truth Join)")
        print(f"  Matched Tracks              : {gt_val.get('matched_tracks', 0)} / {gt_val.get('total_ground_truth_tracks', 0)} ({gt_val.get('track_coverage_pct', 0):.1f}%)")
        print(f"  Track Classification Acc.   : {gt_val.get('track_classification_accuracy_pct', 0):.2f}% (Macro F1: {gt_val.get('macro_f1', 0):.3f}, Weighted F1: {gt_val.get('weighted_f1', 0):.3f})")
        print(f"  Engagement Classification   : {gt_val.get('engagement_classification_accuracy_pct', 0):.2f}% across {gt_val.get('matched_engagements', 0)} engagements")
        print(f"  Cost Estimation Error       : MAE=${gt_val.get('cost_mae_usd', 0):,.0f} | Median APE={gt_val.get('cost_median_ape_pct', 0):.1f}% | log10-MAE={gt_val.get('cost_mean_log10_abs_error', 0):.3f} | r={gt_val.get('cost_pearson_r', 0):.3f}")

    policies = summary.get("policy_comparison", [])
    if policies:
        print("\n[2] Economic Policy Comparison (Cumulative)")
        header = f"  {'Policy':<22} {'Eng':>5} {'Shot Cost ($)':>15} {'Expected Loss ($)':>18} {'Avg Pkill':>10} {'Missiles':>9} {'Burst':>7} {'Laser':>6} {'HPM':>5} {'Jam':>6}"
        print(header)
        print("  " + "-" * (len(header) - 2))
        for p in policies:
            jam = int(p.get("signal_jamming_shots", 0)) + int(p.get("gps_jamming_shots", 0))
            print(
                f"  {p['policy_name']:<22} {int(p['total_engagements']):>5} "
                f"{p['cumulative_shot_cost_usd']:>15,.0f} "
                f"{p['cumulative_expected_loss_usd']:>18,.0f} "
                f"{p['avg_p_kill']:>10.3f} "
                f"{int(p.get('missiles_shots', 0)):>9} "
                f"{int(p.get('burst_shell_shots', 0)):>7} "
                f"{int(p.get('laser_guns_shots', 0)):>6} "
                f"{int(p.get('microwave_attack_shots', 0)):>5} "
                f"{jam:>6}"
            )
        ca = next((p for p in policies if p["policy_name"] == "cost_aware"), None)
        if ca:
            print(
                f"\n  Cost-Aware Savings vs. Always-Highest-Pkill : "
                f"Spend -${ca.get('cost_savings_vs_highest_pkill_usd', 0):,.0f} ({ca.get('cost_savings_vs_highest_pkill_pct', 0):.1f}%) | "
                f"Expected Loss -${ca.get('expected_loss_savings_vs_highest_pkill_usd', 0):,.0f} ({ca.get('expected_loss_savings_vs_highest_pkill_pct', 0):.1f}%)"
            )
            print(
                f"  Cost-Aware Savings vs. Fixed-Priority       : "
                f"Spend -${ca.get('cost_savings_vs_fixed_priority_usd', 0):,.0f} ({ca.get('cost_savings_vs_fixed_priority_pct', 0):.1f}%) | "
                f"Expected Loss -${ca.get('expected_loss_savings_vs_fixed_priority_usd', 0):,.0f} ({ca.get('expected_loss_savings_vs_fixed_priority_pct', 0):.1f}%)"
            )

    ops = summary.get("operational_metrics", {})
    perf = ops.get("performance", {})
    dq = ops.get("data_quality", {})
    if perf:
        print("\n[3] Streaming Performance & Data Quality")
        print(
            f"  Throughput : overall={perf.get('overall_throughput_events_per_sec', 0):,.1f} events/s | "
            f"peak_window={perf.get('peak_window_throughput_eps', 0):,.1f} events/s | "
            f"events={perf.get('total_processed_events', 0):,}"
        )
        print(
            f"  Latency    : p50={perf.get('p50_latency_ms', 0):.1f} ms | "
            f"p95={perf.get('p95_latency_ms', 0):.1f} ms | "
            f"p99={perf.get('p99_latency_ms', 0):.1f} ms"
        )
    if dq:
        print(
            f"  Quality    : valid={dq.get('valid_rate_pct', 0):.2f}% | "
            f"quarantined={dq.get('quarantine_rate_pct', 0):.2f}% | "
            f"duplicates={dq.get('duplicate_rate_pct', 0):.2f}% | "
            f"missing_obs={dq.get('missing_observation_rate_pct', 0):.2f}%"
        )
    print("=" * 84)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Evaluate C-UAS Gold/Silver Delta tables against isolated ground-truth JSONL."
    )
    parser.add_argument("--delta-dir", type=Path, default=Path("data/delta"), help="Primary Delta Lake directory.")
    parser.add_argument("--fallback-dir", type=Path, default=None, help="Optional Parquet/CSV fallback directory.")
    parser.add_argument(
        "--ground-truth",
        type=Path,
        default=Path("data/ground_truth"),
        help="Ground-truth JSONL file or directory.",
    )
    parser.add_argument(
        "--run",
        action="append",
        default=[],
        help="Repeatable multi-run spec: label=delta_dir::ground_truth_jsonl",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("experiments/benchmarks/results"),
        help="Directory to write exported summary CSVs and evaluation_summary.json.",
    )
    parser.add_argument(
        "--no-export-raw-gold",
        action="store_true",
        help="Skip exporting raw Gold table CSV snapshots under output-dir/gold_csv/.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    if args.run:
        runs = [parse_run_spec(raw, args.fallback_dir) for raw in args.run]
    else:
        runs = [
            RunSpec(
                label="default",
                delta_dir=args.delta_dir,
                ground_truth_path=args.ground_truth,
                fallback_dir=args.fallback_dir,
            )
        ]

    summary = run_evaluation(runs, args.output_dir, export_raw_gold=not args.no_export_raw_gold)
    print_console_report(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
