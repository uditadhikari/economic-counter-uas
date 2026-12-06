#!/usr/bin/env python3
"""Publication-Ready Chart Generator for C-UAS Streaming Analytics Benchmarks.

Reads exported CSVs and `evaluation_summary.json` from `experiments/benchmarks/results/`
and writes both 300-DPI static PNGs (Matplotlib/Seaborn) and interactive HTML figures
(Plotly) to `experiments/benchmarks/charts/`:

  1. 01_cumulative_economics.(png|html)
     Cumulative defense spend & expected economic loss across policies.
  2. 02_effector_mix_by_policy.(png|html)
     Effector mix by policy + cost-aware effector allocation by true threat archetype.
  3. 03_pipeline_performance_dq.(png|html)
     Windowed throughput (events/sec), latency percentiles (p50/p95/p99), and stream DQ rates.
  4. 04_ground_truth_validation.(png|html)
     Offline 7-archetype confusion matrix + weather-regime sensor dropout & noise shift.
  5. 05_cost_inference_and_adaptation.(png|html)
     Log-log inferred vs. true threat cost + flight-phase / track-split / swarm adaptation.

Usage:
  python experiments/benchmarks/generate_charts.py \
      --results-dir experiments/benchmarks/results \
      --charts-dir experiments/benchmarks/charts
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

os.environ.setdefault("MPLCONFIGDIR", "/tmp/cuas_matplotlib_cache")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import seaborn as sns


# ---------------------------------------------------------------------------
# Visual Styling & Domain Display Mappings
# ---------------------------------------------------------------------------

sns.set_theme(style="whitegrid", context="paper", font_scale=1.12)
plt.rcParams.update(
    {
        "figure.dpi": 300,
        "savefig.dpi": 300,
        "axes.titlesize": 12.5,
        "axes.titleweight": "bold",
        "axes.labelsize": 10.5,
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.9,
        "grid.color": "#E2E8F0",
        "grid.linestyle": "--",
        "grid.alpha": 0.75,
        "legend.frameon": True,
        "legend.facecolor": "white",
        "legend.edgecolor": "#CBD5E1",
        "font.sans-serif": ["DejaVu Sans", "Helvetica", "Arial"],
    }
)

POLICY_LABELS: Dict[str, str] = {
    "cost_aware": "Cost-Aware ExpectedLoss",
    "always_highest_pkill": "Always Highest P_kill",
    "fixed_priority": "Fixed-Priority Escalation",
}

POLICY_COLORS: Dict[str, str] = {
    "cost_aware": "#0F766E",            # deep teal
    "always_highest_pkill": "#DC2626",  # crimson
    "fixed_priority": "#D97706",        # amber
}

EFFECTOR_ORDER: List[str] = [
    "signal_jamming",
    "gps_jamming",
    "laser_guns",
    "microwave_attack",
    "burst_shell",
    "missiles",
    "unengaged",
]

EFFECTOR_LABELS: Dict[str, str] = {
    "signal_jamming": "RF Jamming ($12)",
    "gps_jamming": "GPS Jamming ($15)",
    "laser_guns": "HEL Laser ($30)",
    "microwave_attack": "HPM Microwave ($120)",
    "burst_shell": "Airburst Shell ($1.8k)",
    "missiles": "SAM Missile ($250k)",
    "unengaged": "Unengaged / Depleted",
}

EFFECTOR_SHORT: Dict[str, str] = {
    "signal_jamming": "RF Jam",
    "gps_jamming": "GPS Jam",
    "laser_guns": "Laser",
    "microwave_attack": "HPM",
    "burst_shell": "Burst Shell",
    "missiles": "Missile",
    "unengaged": "Unengaged",
}

EFFECTOR_COLORS: Dict[str, str] = {
    "signal_jamming": "#0EA5E9",
    "gps_jamming": "#38BDF8",
    "laser_guns": "#10B981",
    "microwave_attack": "#8B5CF6",
    "burst_shell": "#F59E0B",
    "missiles": "#EF4444",
    "unengaged": "#94A3B8",
}

ARCHETYPE_ORDER: List[str] = [
    "commercial_quadcopter",
    "low_rcs_rf_silent_scout",
    "low_altitude_fast_fpv",
    "loitering_munition",
    "coordinated_swarm",
    "standoff_strike_uav",
    "spawned_standoff_missile",
]

ARCHETYPE_SHORT: Dict[str, str] = {
    "commercial_quadcopter": "COTS Quad",
    "low_rcs_rf_silent_scout": "RF-Silent Scout",
    "low_altitude_fast_fpv": "Fast FPV",
    "loitering_munition": "Loitering Mun.",
    "coordinated_swarm": "Swarm Unit",
    "standoff_strike_uav": "Standoff UAV",
    "spawned_standoff_missile": "Spawned Missile",
}

WEATHER_COLORS: Dict[str, str] = {
    "CLEAR": "#0EA5E9",
    "CLOUDY": "#64748B",
    "HIGH_WIND": "#14B8A6",
    "RAIN": "#3B82F6",
    "FOG": "#F59E0B",
    "STORM": "#DC2626",
}


def fmt_usd_axis(x: float, _pos: Any = None) -> str:
    if abs(x) >= 1_000_000:
        return f"${x / 1_000_000:.1f}M"
    if abs(x) >= 1_000:
        return f"${x / 1_000:.0f}k"
    return f"${x:.0f}"


def read_csv_safe(path: Path) -> pd.DataFrame:
    if not path.is_file() or path.stat().st_size == 0:
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


# ---------------------------------------------------------------------------
# Chart 1: Cumulative Defense Spend & Expected Economic Loss
# ---------------------------------------------------------------------------

def generate_chart_1_cumulative_economics(
    results_dir: Path,
    charts_dir: Path,
    summary: Dict[str, Any],
) -> List[Path]:
    ts = read_csv_safe(results_dir / "cumulative_economics_timeseries.csv")
    pol_df = read_csv_safe(results_dir / "policy_comparison_summary.csv")
    if ts.empty:
        return []

    out_png = charts_dir / "01_cumulative_economics.png"
    out_html = charts_dir / "01_cumulative_economics.html"

    # Extract headline savings for subtitle / annotations
    ca_row = pol_df[pol_df["policy_name"] == "cost_aware"].iloc[0] if not pol_df.empty and "cost_aware" in set(pol_df["policy_name"]) else None
    subtitle = ""
    if ca_row is not None:
        subtitle = (
            f"Cost-Aware vs. Highest-Pkill: Spend -${ca_row['cost_savings_vs_highest_pkill_usd']:,.0f} "
            f"(-{ca_row['cost_savings_vs_highest_pkill_pct']:.1f}%), "
            f"Expected Loss -${ca_row['expected_loss_savings_vs_highest_pkill_usd']:,.0f} "
            f"(-{ca_row['expected_loss_savings_vs_highest_pkill_pct']:.1f}%)  |  "
            f"vs. Fixed-Priority: Expected Loss -${ca_row['expected_loss_savings_vs_fixed_priority_usd']:,.0f} "
            f"(-{ca_row['expected_loss_savings_vs_fixed_priority_pct']:.1f}%)"
        )

    # --- Static Matplotlib PNG ---
    fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.4), sharex=True)
    for pol in ("always_highest_pkill", "fixed_priority", "cost_aware"):
        sub = ts[ts["policy_name"] == pol].sort_values("engagement_index")
        if sub.empty:
            continue
        lw = 2.8 if pol == "cost_aware" else 2.0
        ls = "-" if pol == "cost_aware" else ("--" if pol == "fixed_priority" else "-.")
        axes[0].plot(
            sub["engagement_index"],
            sub["cum_shot_cost_usd"],
            label=POLICY_LABELS[pol],
            color=POLICY_COLORS[pol],
            linewidth=lw,
            linestyle=ls,
        )
        axes[1].plot(
            sub["engagement_index"],
            sub["cum_expected_loss_usd"],
            label=POLICY_LABELS[pol],
            color=POLICY_COLORS[pol],
            linewidth=lw,
            linestyle=ls,
        )
        # End-point label
        last = sub.iloc[-1]
        axes[0].scatter([last["engagement_index"]], [last["cum_shot_cost_usd"]], color=POLICY_COLORS[pol], s=42, zorder=5)
        axes[1].scatter([last["engagement_index"]], [last["cum_expected_loss_usd"]], color=POLICY_COLORS[pol], s=42, zorder=5)

    # Shaded savings gap between always_highest_pkill and cost_aware
    ca_ts = ts[ts["policy_name"] == "cost_aware"].sort_values("engagement_index")
    hp_ts = ts[ts["policy_name"] == "always_highest_pkill"].sort_values("engagement_index")
    if len(ca_ts) == len(hp_ts) and not ca_ts.empty:
        axes[0].fill_between(
            ca_ts["engagement_index"],
            ca_ts["cum_shot_cost_usd"],
            hp_ts["cum_shot_cost_usd"],
            color="#0F766E",
            alpha=0.10,
            label="Direct Spend Saved",
        )
        axes[1].fill_between(
            ca_ts["engagement_index"],
            ca_ts["cum_expected_loss_usd"],
            hp_ts["cum_expected_loss_usd"],
            color="#0F766E",
            alpha=0.10,
            label="Expected Loss Reduced",
        )

    axes[0].set_title("Cumulative Defense Expenditure (Shot Cost)")
    axes[0].set_xlabel("Sequential Track Engagements")
    axes[0].set_ylabel("Cumulative Shot Cost (USD)")
    axes[0].yaxis.set_major_formatter(mtick.FuncFormatter(fmt_usd_axis))
    axes[0].legend(loc="upper left", fontsize=9)

    axes[1].set_title("Cumulative Expected Economic Loss (Cost + Residual Risk)")
    axes[1].set_xlabel("Sequential Track Engagements")
    axes[1].set_ylabel("Cumulative Expected Loss (USD)")
    axes[1].yaxis.set_major_formatter(mtick.FuncFormatter(fmt_usd_axis))
    axes[1].legend(loc="upper left", fontsize=9)

    fig.suptitle("Economic Policy Comparison: Cost-Aware Optimization vs. Naive Baselines", fontsize=14, fontweight="bold", y=0.99)
    if subtitle:
        fig.text(0.5, 0.925, subtitle, ha="center", fontsize=10, color="#334155", parse_math=False)
    plt.tight_layout(rect=[0, 0, 1, 0.90])
    fig.savefig(out_png, bbox_inches="tight")
    plt.close(fig)

    # --- Interactive Plotly HTML ---
    pfig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            "Cumulative Defense Expenditure (Shot Cost)",
            "Cumulative Expected Economic Loss (Cost + Residual Risk)",
        ),
        horizontal_spacing=0.10,
    )
    for pol in ("always_highest_pkill", "fixed_priority", "cost_aware"):
        sub = ts[ts["policy_name"] == pol].sort_values("engagement_index")
        if sub.empty:
            continue
        dash = "solid" if pol == "cost_aware" else ("dash" if pol == "fixed_priority" else "dashdot")
        pfig.add_trace(
            go.Scatter(
                x=sub["engagement_index"],
                y=sub["cum_shot_cost_usd"],
                mode="lines",
                name=POLICY_LABELS[pol],
                legendgroup=pol,
                line=dict(color=POLICY_COLORS[pol], width=3 if pol == "cost_aware" else 2.2, dash=dash),
                hovertemplate="Eng #%{x}<br>Cum. Spend: $%{y:,.0f}<extra>" + POLICY_LABELS[pol] + "</extra>",
            ),
            row=1,
            col=1,
        )
        pfig.add_trace(
            go.Scatter(
                x=sub["engagement_index"],
                y=sub["cum_expected_loss_usd"],
                mode="lines",
                name=POLICY_LABELS[pol],
                legendgroup=pol,
                showlegend=False,
                line=dict(color=POLICY_COLORS[pol], width=3 if pol == "cost_aware" else 2.2, dash=dash),
                hovertemplate="Eng #%{x}<br>Cum. Expected Loss: $%{y:,.0f}<extra>" + POLICY_LABELS[pol] + "</extra>",
            ),
            row=1,
            col=2,
        )

    pfig.update_layout(
        title=dict(
            text=f"<b>Economic Policy Comparison</b><br><sup>{subtitle}</sup>",
            x=0.5,
        ),
        template="plotly_white",
        height=520,
        width=1180,
        legend=dict(orientation="h", yanchor="bottom", y=-0.20, xanchor="center", x=0.5),
    )
    pfig.update_xaxes(title_text="Sequential Track Engagements")
    pfig.update_yaxes(title_text="Cumulative Shot Cost (USD)", tickprefix="$", row=1, col=1)
    pfig.update_yaxes(title_text="Cumulative Expected Loss (USD)", tickprefix="$", row=1, col=2)
    pfig.write_html(str(out_html), include_plotlyjs="cdn")

    return [out_png, out_html]


# ---------------------------------------------------------------------------
# Chart 2: Effector Mix by Policy & Cost-Aware Allocation by True Threat Class
# ---------------------------------------------------------------------------

def generate_chart_2_effector_mix(results_dir: Path, charts_dir: Path) -> List[Path]:
    mix_df = read_csv_safe(results_dir / "effector_mix_by_policy.csv")
    by_cls = read_csv_safe(results_dir / "effector_by_true_class.csv")
    if mix_df.empty:
        return []

    out_png = charts_dir / "02_effector_mix_by_policy.png"
    out_html = charts_dir / "02_effector_mix_by_policy.html"

    # Pivot policy x effector share
    policies_present = [p for p in ("cost_aware", "fixed_priority", "always_highest_pkill") if p in set(mix_df["policy_name"])]
    piv_share = (
        mix_df.pivot_table(index="policy_name", columns="countermeasure", values="share_pct", fill_value=0.0)
        .reindex(index=policies_present, columns=EFFECTOR_ORDER, fill_value=0.0)
    )
    piv_count = (
        mix_df.pivot_table(index="policy_name", columns="countermeasure", values="shot_count", fill_value=0)
        .reindex(index=policies_present, columns=EFFECTOR_ORDER, fill_value=0)
    )

    # Heatmap matrix for cost_aware: true_drone_class x effector (% within class)
    ca_cls = by_cls[by_cls["policy_name"] == "cost_aware"] if not by_cls.empty else pd.DataFrame()
    hm = (
        ca_cls.pivot_table(index="true_drone_class", columns="effector_label", values="share_within_class_pct", fill_value=0.0)
        .reindex(index=ARCHETYPE_ORDER, columns=EFFECTOR_ORDER, fill_value=0.0)
        if not ca_cls.empty
        else pd.DataFrame()
    )

    # --- Static Matplotlib PNG ---
    fig, axes = plt.subplots(1, 2, figsize=(14.5, 5.8), gridspec_kw={"width_ratios": [1.05, 1.25]})

    # Panel A: Horizontal stacked bar of effector share by policy
    y_pos = np.arange(len(policies_present))
    left = np.zeros(len(policies_present))
    for eff in EFFECTOR_ORDER:
        vals = piv_share[eff].values
        bars = axes[0].barh(
            y_pos,
            vals,
            left=left,
            color=EFFECTOR_COLORS[eff],
            edgecolor="white",
            linewidth=0.8,
            label=EFFECTOR_LABELS[eff],
            height=0.55,
        )
        for idx, (bar, v) in enumerate(zip(bars, vals)):
            if v >= 7.0:
                cnt = int(piv_count.iloc[idx][eff])
                axes[0].text(
                    left[idx] + v / 2.0,
                    y_pos[idx],
                    f"{v:.0f}%\n({cnt})",
                    ha="center",
                    va="center",
                    fontsize=8.2,
                    fontweight="bold",
                    color="white" if eff in ("missiles", "microwave_attack", "laser_guns", "signal_jamming") else "#0F172A",
                )
        left += vals

    axes[0].set_yticks(y_pos)
    axes[0].set_yticklabels([POLICY_LABELS[p] for p in policies_present], fontweight="bold")
    axes[0].set_xlim(0, 100)
    axes[0].set_xlabel("Share of Engagements (%)")
    axes[0].set_title("Effector Mix Breakdown Across Policies")
    axes[0].legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=2, fontsize=8.5)
    axes[0].invert_yaxis()

    # Panel B: Cost-Aware allocation heatmap by true threat archetype
    if not hm.empty:
        hm_display = hm.copy()
        hm_display.index = [ARCHETYPE_SHORT.get(c, c) for c in hm_display.index]
        hm_display.columns = [EFFECTOR_SHORT.get(c, c) for c in hm_display.columns]
        sns.heatmap(
            hm_display,
            ax=axes[1],
            cmap="YlGnBu",
            annot=True,
            fmt=".0f",
            vmin=0,
            vmax=100,
            linewidths=0.6,
            linecolor="white",
            cbar_kws={"label": "Within-Class Selection (%)"},
            annot_kws={"size": 9},
        )
        axes[1].set_title("Cost-Aware Policy: Effector Selection by True Archetype (%)")
        axes[1].set_xlabel("Selected Countermeasure")
        axes[1].set_ylabel("True Threat Archetype (Offline Ground Truth)")
        axes[1].tick_params(axis="x", rotation=25)
    else:
        axes[1].text(0.5, 0.5, "No ground-truth join data available", ha="center", va="center")

    fig.suptitle("Countermeasure Allocation: Reserving High-Cost Missiles for High-Value Threats", fontsize=14, fontweight="bold", y=0.99)
    plt.tight_layout(rect=[0, 0.04, 1, 0.94])
    fig.savefig(out_png, bbox_inches="tight")
    plt.close(fig)

    # --- Interactive Plotly HTML ---
    pfig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            "Effector Share by Defense Policy (%)",
            "Cost-Aware Policy: Effector Mix by True Threat Archetype (%)",
        ),
        column_widths=[0.46, 0.54],
        horizontal_spacing=0.14,
    )
    for eff in EFFECTOR_ORDER:
        pfig.add_trace(
            go.Bar(
                name=EFFECTOR_LABELS[eff],
                y=[POLICY_LABELS[p] for p in policies_present],
                x=piv_share[eff].values,
                orientation="h",
                marker_color=EFFECTOR_COLORS[eff],
                customdata=piv_count[eff].values,
                hovertemplate="%{y}<br>" + EFFECTOR_LABELS[eff] + ": %{x:.1f}% (%{customdata} shots)<extra></extra>",
            ),
            row=1,
            col=1,
        )

    if not hm.empty:
        pfig.add_trace(
            go.Heatmap(
                z=hm.values,
                x=[EFFECTOR_SHORT.get(c, c) for c in hm.columns],
                y=[ARCHETYPE_SHORT.get(c, c) for c in hm.index],
                colorscale="YlGnBu",
                zmin=0,
                zmax=100,
                text=np.round(hm.values, 1),
                texttemplate="%{text:.0f}%",
                colorbar=dict(title="Share %", x=1.02),
                hovertemplate="True Class: %{y}<br>Effector: %{x}<br>Share: %{z:.1f}%<extra></extra>",
            ),
            row=1,
            col=2,
        )

    pfig.update_layout(
        barmode="stack",
        title=dict(text="<b>Effector Mix Breakdown & Archetype-Targeted Allocation</b>", x=0.5),
        template="plotly_white",
        height=560,
        width=1250,
        legend=dict(orientation="h", yanchor="bottom", y=-0.24, xanchor="center", x=0.5),
    )
    pfig.update_xaxes(title_text="Engagement Share (%)", range=[0, 100], row=1, col=1)
    pfig.update_yaxes(autorange="reversed", row=1, col=2)
    pfig.write_html(str(out_html), include_plotlyjs="cdn")

    return [out_png, out_html]


# ---------------------------------------------------------------------------
# Chart 3: Pipeline Throughput, Latency Percentiles & Data Quality
# ---------------------------------------------------------------------------

def generate_chart_3_performance_dq(results_dir: Path, charts_dir: Path) -> List[Path]:
    perf = read_csv_safe(results_dir / "pipeline_performance_summary.csv")
    dq = read_csv_safe(results_dir / "data_quality_summary.csv")
    if perf.empty and dq.empty:
        return []

    out_png = charts_dir / "03_pipeline_performance_dq.png"
    out_html = charts_dir / "03_pipeline_performance_dq.html"

    # --- Static Matplotlib PNG (3-panel layout) ---
    fig, axes = plt.subplots(1, 3, figsize=(15.5, 5.0))

    # Panel A: Windowed Throughput (events/sec)
    if not perf.empty:
        perf = perf.reset_index(drop=True)
        perf["window_idx"] = np.arange(1, len(perf) + 1)
        x_w = perf["window_idx"].values
        y_thr = perf["throughput_events_per_sec"].values
        mean_thr = float(np.mean(y_thr))
        axes[0].bar(x_w, y_thr, color="#0284C7", alpha=0.82, edgecolor="white", linewidth=0.5)
        axes[0].axhline(mean_thr, color="#DC2626", linestyle="--", linewidth=1.8, label=f"Mean: {mean_thr:,.0f} ev/s")
        axes[0].set_title("Windowed Streaming Throughput")
        axes[0].set_xlabel("30s Event-Time Window Index")
        axes[0].set_ylabel("Throughput (events / sec)")
        axes[0].yaxis.set_major_formatter(mtick.FuncFormatter(lambda v, _: f"{v:,.0f}"))
        axes[0].legend(loc="upper right", fontsize=9)

        # Panel B: Micro-batch Latency Percentiles (p50, p95, p99)
        per_batch = (
            perf.groupby(["run_label", "batch_id"], as_index=False)
            .agg(
                p50=("p50_processing_latency_ms", "mean"),
                p95=("p95_processing_latency_ms", "mean"),
                p99=("p99_processing_latency_ms", "mean"),
                proc_ms=("batch_processing_ms", "first"),
                events=("event_count", "sum"),
            )
            .reset_index(drop=True)
        )
        bx = np.arange(len(per_batch))
        w = 0.24
        axes[1].bar(bx - w, per_batch["p50"], width=w, color="#10B981", label="p50 Latency")
        axes[1].bar(bx, per_batch["p95"], width=w, color="#F59E0B", label="p95 Latency")
        axes[1].bar(bx + w, per_batch["p99"], width=w, color="#EF4444", label="p99 Latency")
        axes[1].set_xticks(bx)
        axes[1].set_xticklabels(
            [f"{r['run_label']}\nB{int(r['batch_id'])}" for _, r in per_batch.iterrows()],
            fontsize=8.5,
        )
        axes[1].set_title("Micro-Batch Latency Percentiles (ms)")
        axes[1].set_xlabel("Run / Micro-Batch")
        axes[1].set_ylabel("Processing Latency (ms)")
        max_lat = float(per_batch["p99"].max()) if not per_batch.empty else 1000.0
        axes[1].set_ylim(0, max_lat * 1.28)
        axes[1].legend(loc="upper right", fontsize=8.5, ncol=3)
    else:
        axes[0].text(0.5, 0.5, "No performance rows", ha="center", va="center")
        axes[1].text(0.5, 0.5, "No latency rows", ha="center", va="center")

    # Panel C: Data Quality & Missing-Observation Rates by Stream
    if not dq.empty:
        streams = dq[dq["stream_name"] != "ALL"].copy()
        if streams.empty:
            streams = dq.copy()
        stream_order = ["radar", "rf", "acoustic", "eoir", "resources", "weather"]
        streams["_ord"] = streams["stream_name"].map(lambda s: stream_order.index(s) if s in stream_order else 99)
        streams = streams.sort_values("_ord").reset_index(drop=True)

        sx = np.arange(len(streams))
        sw = 0.25
        axes[2].bar(sx - sw, streams["missing_observation_rate_pct"], width=sw, color="#F59E0B", label="Missing Obs %")
        axes[2].bar(sx, streams["duplicate_rate_pct"], width=sw, color="#6366F1", label="Duplicate %")
        axes[2].bar(sx + sw, streams["quarantine_rate_pct"], width=sw, color="#EF4444", label="Quarantine %")
        axes[2].set_xticks(sx)
        axes[2].set_xticklabels([s.upper() for s in streams["stream_name"]], fontsize=8.5, rotation=15)
        axes[2].set_title("Silver/Gold Data Quality by Stream")
        axes[2].set_xlabel("Telemetry Stream")
        axes[2].set_ylabel("Rate (% of Stream Records)")
        axes[2].set_ylim(0, max(100.0, float(streams["missing_observation_rate_pct"].max()) * 1.15))
        axes[2].legend(loc="upper right", fontsize=8.5)
    else:
        axes[2].text(0.5, 0.5, "No data-quality rows", ha="center", va="center")

    fig.suptitle("Streaming Pipeline Performance, Latency & Fail-Open Data Quality", fontsize=14, fontweight="bold", y=0.99)
    plt.tight_layout(rect=[0, 0, 1, 0.93])
    fig.savefig(out_png, bbox_inches="tight")
    plt.close(fig)

    # --- Interactive Plotly HTML ---
    pfig = make_subplots(
        rows=1,
        cols=3,
        subplot_titles=(
            "Windowed Throughput (events/sec)",
            "Micro-Batch Latency Percentiles (ms)",
            "Data Quality & Dropout Rates by Stream (%)",
        ),
        horizontal_spacing=0.08,
    )
    if not perf.empty:
        pfig.add_trace(
            go.Bar(
                x=perf["window_idx"],
                y=perf["throughput_events_per_sec"],
                name="Throughput (ev/s)",
                marker_color="#0284C7",
                hovertemplate="Window %{x}<br>Throughput: %{y:,.1f} ev/s<extra></extra>",
            ),
            row=1,
            col=1,
        )
        per_batch = (
            perf.groupby(["run_label", "batch_id"], as_index=False)
            .agg(
                p50=("p50_processing_latency_ms", "mean"),
                p95=("p95_processing_latency_ms", "mean"),
                p99=("p99_processing_latency_ms", "mean"),
            )
        )
        labels_b = [f"{r['run_label']}-B{int(r['batch_id'])}" for _, r in per_batch.iterrows()]
        for col_name, lbl, clr in (("p50", "p50 Latency", "#10B981"), ("p95", "p95 Latency", "#F59E0B"), ("p99", "p99 Latency", "#EF4444")):
            pfig.add_trace(
                go.Bar(x=labels_b, y=per_batch[col_name], name=lbl, marker_color=clr),
                row=1,
                col=2,
            )

    if not dq.empty:
        streams = dq[dq["stream_name"] != "ALL"].copy()
        if streams.empty:
            streams = dq.copy()
        for col_name, lbl, clr in (
            ("missing_observation_rate_pct", "Missing Obs %", "#F59E0B"),
            ("duplicate_rate_pct", "Duplicate %", "#6366F1"),
            ("quarantine_rate_pct", "Quarantine %", "#EF4444"),
        ):
            pfig.add_trace(
                go.Bar(
                    x=[s.upper() for s in streams["stream_name"]],
                    y=streams[col_name],
                    name=lbl,
                    marker_color=clr,
                ),
                row=1,
                col=3,
            )

    pfig.update_layout(
        barmode="group",
        title=dict(text="<b>Streaming Pipeline Throughput, Latency & Data Quality</b>", x=0.5),
        template="plotly_white",
        height=500,
        width=1320,
        legend=dict(orientation="h", yanchor="bottom", y=-0.24, xanchor="center", x=0.5),
    )
    pfig.update_xaxes(title_text="Window Index", row=1, col=1)
    pfig.update_yaxes(title_text="Events / sec", row=1, col=1)
    pfig.update_xaxes(title_text="Batch", row=1, col=2)
    pfig.update_yaxes(title_text="Latency (ms)", row=1, col=2)
    pfig.update_xaxes(title_text="Stream", row=1, col=3)
    pfig.update_yaxes(title_text="Rate (%)", row=1, col=3)
    pfig.write_html(str(out_html), include_plotlyjs="cdn")

    return [out_png, out_html]


# ---------------------------------------------------------------------------
# Chart 4: Offline Ground-Truth Validation — Confusion Matrix & Weather Shift
# ---------------------------------------------------------------------------

def generate_chart_4_ground_truth_validation(
    results_dir: Path,
    charts_dir: Path,
    summary: Dict[str, Any],
) -> List[Path]:
    cm_df = read_csv_safe(results_dir / "confusion_matrix.csv")
    wx_df = read_csv_safe(results_dir / "weather_sensitivity_validation.csv")
    if cm_df.empty and wx_df.empty:
        return []

    out_png = charts_dir / "04_ground_truth_validation.png"
    out_html = charts_dir / "04_ground_truth_validation.html"

    gt_sum = summary.get("offline_ground_truth_validation", {})
    acc_pct = gt_sum.get("track_classification_accuracy_pct", 0.0)
    macro_f1 = gt_sum.get("macro_f1", 0.0)

    # Prepare confusion matrix
    cm_counts = pd.DataFrame()
    cm_norm = pd.DataFrame()
    if not cm_df.empty:
        cm_counts = cm_df.set_index("true_drone_class").reindex(index=ARCHETYPE_ORDER, columns=ARCHETYPE_ORDER, fill_value=0)
        row_sums = cm_counts.sum(axis=1).replace(0, np.nan)
        cm_norm = cm_counts.div(row_sums, axis=0).fillna(0.0) * 100.0

    # --- Static Matplotlib PNG ---
    fig, axes = plt.subplots(1, 2, figsize=(15.2, 6.2), gridspec_kw={"width_ratios": [1.18, 1.05]})

    # Panel A: Normalized Confusion Matrix with count + % annotations
    if not cm_counts.empty:
        annot_labels = np.empty(cm_counts.shape, dtype=object)
        for i in range(cm_counts.shape[0]):
            for j in range(cm_counts.shape[1]):
                cnt = int(cm_counts.iloc[i, j])
                pct = cm_norm.iloc[i, j]
                annot_labels[i, j] = f"{pct:.0f}%\n({cnt})" if cnt > 0 else "0"
        disp_norm = cm_norm.copy()
        disp_norm.index = [ARCHETYPE_SHORT[c] for c in disp_norm.index]
        disp_norm.columns = [ARCHETYPE_SHORT[c] for c in disp_norm.columns]
        sns.heatmap(
            disp_norm,
            ax=axes[0],
            cmap="Blues",
            annot=annot_labels,
            fmt="",
            vmin=0,
            vmax=100,
            linewidths=0.6,
            linecolor="white",
            cbar_kws={"label": "Row-Normalized Recall (%)"},
            annot_kws={"size": 8.2},
        )
        axes[0].set_title(f"Threat Classification Confusion Matrix\n(Track Acc: {acc_pct:.1f}% | Macro F1: {macro_f1:.3f})")
        axes[0].set_xlabel("Bayesian Inferred Threat Archetype")
        axes[0].set_ylabel("True Threat Archetype (Offline Ground Truth)")
        axes[0].tick_params(axis="x", rotation=28)
    else:
        axes[0].text(0.5, 0.5, "No confusion matrix data", ha="center", va="center")

    # Panel B: Weather-Regime Sensor Dropout Rate Shift + Sigma Ratio Annotation
    if not wx_df.empty:
        sensor_order = ["radar", "rf", "acoustic", "eoir"]
        regimes = [w for w in ("CLEAR", "CLOUDY", "HIGH_WIND", "RAIN", "FOG", "STORM") if w in set(wx_df["weather_regime"])]
        if not regimes:
            regimes = sorted(wx_df["weather_regime"].unique())

        x_s = np.arange(len(sensor_order))
        bar_w = 0.72 / max(1, len(regimes))
        for idx, reg in enumerate(regimes):
            sub = wx_df[wx_df["weather_regime"] == reg].set_index("sensor_type")
            dropouts = [float(sub.loc[s, "dropout_rate"] * 100.0) if s in sub.index else 0.0 for s in sensor_order]
            offset = (idx - (len(regimes) - 1) / 2.0) * bar_w
            bars = axes[1].bar(
                x_s + offset,
                dropouts,
                width=bar_w * 0.92,
                color=WEATHER_COLORS.get(reg, "#64748B"),
                label=reg,
                edgecolor="white",
                linewidth=0.6,
            )
            for b, val, sname in zip(bars, dropouts, sensor_order):
                sigma_txt = ""
                if sname in sub.index and pd.notna(sub.loc[sname, "emp_sigma_ratio_vs_baseline"]):
                    ratio = float(sub.loc[sname, "emp_sigma_ratio_vs_baseline"])
                    if ratio > 1.04:
                        sigma_txt = f"\n{ratio:.1f}xσ"
                y_off = 1.5 + (5.5 if (reg == "STORM" and sname == "eoir") else 0.0)
                axes[1].text(
                    b.get_x() + b.get_width() / 2.0,
                    val + y_off,
                    f"{val:.0f}%{sigma_txt}",
                    ha="center",
                    va="bottom",
                    fontsize=7.3,
                    fontweight="bold",
                    color="#1E293B",
                )
        axes[1].set_xticks(x_s)
        axes[1].set_xticklabels([s.upper() for s in sensor_order], fontweight="bold")
        axes[1].set_ylim(0, 118)
        axes[1].set_xlabel("Sensor Modality")
        axes[1].set_ylabel("Empirical Observation Dropout Rate (%)")
        axes[1].set_title("Weather-Regime Sensor Dropout & Noise Shift\n(Empirical vs. Clear Baseline σ Ratio)")
        axes[1].legend(title="Weather Regime", loc="upper left", fontsize=8.8)
    else:
        axes[1].text(0.5, 0.5, "No weather validation data", ha="center", va="center")

    fig.suptitle("Offline Ground-Truth Validation: Threat Inference & Environmental Degradation", fontsize=14, fontweight="bold", y=0.99)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(out_png, bbox_inches="tight")
    plt.close(fig)

    # --- Interactive Plotly HTML ---
    pfig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            f"Confusion Matrix (Track Acc: {acc_pct:.1f}%, Macro F1: {macro_f1:.3f})",
            "Empirical Sensor Dropout Rate by Weather Regime (%)",
        ),
        column_widths=[0.54, 0.46],
        horizontal_spacing=0.14,
    )
    if not cm_counts.empty:
        text_grid = [
            [f"{cm_norm.iloc[i, j]:.0f}%<br>({int(cm_counts.iloc[i, j])})" if cm_counts.iloc[i, j] > 0 else "0"
             for j in range(cm_counts.shape[1])]
            for i in range(cm_counts.shape[0])
        ]
        pfig.add_trace(
            go.Heatmap(
                z=cm_norm.values,
                x=[ARCHETYPE_SHORT[c] for c in cm_norm.columns],
                y=[ARCHETYPE_SHORT[c] for c in cm_norm.index],
                colorscale="Blues",
                zmin=0,
                zmax=100,
                text=text_grid,
                texttemplate="%{text}",
                colorbar=dict(title="Recall %", x=0.47),
                hovertemplate="True: %{y}<br>Predicted: %{x}<br>Recall: %{z:.1f}%<extra></extra>",
            ),
            row=1,
            col=1,
        )

    if not wx_df.empty:
        sensor_order = ["radar", "rf", "acoustic", "eoir"]
        regimes = [w for w in ("CLEAR", "CLOUDY", "HIGH_WIND", "RAIN", "FOG", "STORM") if w in set(wx_df["weather_regime"])]
        for reg in regimes:
            sub = wx_df[wx_df["weather_regime"] == reg].set_index("sensor_type")
            dropouts = [float(sub.loc[s, "dropout_rate"] * 100.0) if s in sub.index else 0.0 for s in sensor_order]
            sigmas = [float(sub.loc[s, "emp_sigma_ratio_vs_baseline"]) if (s in sub.index and pd.notna(sub.loc[s, "emp_sigma_ratio_vs_baseline"])) else np.nan for s in sensor_order]
            pfig.add_trace(
                go.Bar(
                    name=reg,
                    x=[s.upper() for s in sensor_order],
                    y=dropouts,
                    marker_color=WEATHER_COLORS.get(reg, "#64748B"),
                    customdata=sigmas,
                    hovertemplate="Weather: " + reg + "<br>Sensor: %{x}<br>Dropout: %{y:.1f}%<br>σ Ratio: %{customdata:.2f}x<extra></extra>",
                ),
                row=1,
                col=2,
            )

    pfig.update_layout(
        barmode="group",
        title=dict(text="<b>Offline Ground-Truth Validation & Weather-Regime Sensitivity</b>", x=0.5),
        template="plotly_white",
        height=580,
        width=1280,
        legend=dict(orientation="h", yanchor="bottom", y=-0.22, xanchor="center", x=0.78),
    )
    pfig.update_yaxes(autorange="reversed", row=1, col=1)
    pfig.update_yaxes(title_text="Dropout Rate (%)", range=[0, 105], row=1, col=2)
    pfig.write_html(str(out_html), include_plotlyjs="cdn")

    return [out_png, out_html]


# ---------------------------------------------------------------------------
# Chart 5: Inferred vs. True Cost & Multi-Stage Phase/Swarm Adaptation
# ---------------------------------------------------------------------------

def generate_chart_5_cost_and_adaptation(
    results_dir: Path,
    charts_dir: Path,
    summary: Dict[str, Any],
) -> List[Path]:
    preds = read_csv_safe(results_dir / "track_level_predictions.csv")
    adapt = read_csv_safe(results_dir / "phase_and_swarm_adaptation.csv")
    if preds.empty and adapt.empty:
        return []

    out_png = charts_dir / "05_cost_inference_and_adaptation.png"
    out_html = charts_dir / "05_cost_inference_and_adaptation.html"

    gt_sum = summary.get("offline_ground_truth_validation", {})
    pearson_r = gt_sum.get("cost_pearson_r", 0.0)
    med_ape = gt_sum.get("cost_median_ape_pct", 0.0)
    log10_mae = gt_sum.get("cost_mean_log10_abs_error", 0.0)

    palette = dict(zip(ARCHETYPE_ORDER, sns.color_palette("tab10", n_colors=len(ARCHETYPE_ORDER))))

    # --- Static Matplotlib PNG ---
    fig, axes = plt.subplots(1, 2, figsize=(14.8, 5.8), gridspec_kw={"width_ratios": [1.05, 1.15]})

    # Panel A: Log-Log scatter of True Cost vs. Inferred UAS Value
    if not preds.empty:
        lo = max(300.0, float(preds["true_cost_usd"].min()) * 0.6)
        hi = float(max(preds["true_cost_usd"].max(), preds["inferred_uas_value_usd"].max())) * 1.4
        axes[0].plot([lo, hi], [lo, hi], linestyle="--", color="#334155", linewidth=1.4, label="Perfect Inference (y = x)")
        for cls in ARCHETYPE_ORDER:
            sub = preds[preds["true_drone_class"] == cls]
            if sub.empty:
                continue
            axes[0].scatter(
                sub["true_cost_usd"],
                sub["inferred_uas_value_usd"],
                s=36,
                alpha=0.76,
                color=palette[cls],
                edgecolors="white",
                linewidths=0.4,
                label=ARCHETYPE_SHORT[cls],
            )
        axes[0].set_xscale("log")
        axes[0].set_yscale("log")
        axes[0].set_xlim(lo, hi)
        axes[0].set_ylim(lo, hi)
        axes[0].xaxis.set_major_formatter(mtick.FuncFormatter(fmt_usd_axis))
        axes[0].yaxis.set_major_formatter(mtick.FuncFormatter(fmt_usd_axis))
        axes[0].xaxis.set_minor_formatter(mtick.NullFormatter())
        axes[0].yaxis.set_minor_formatter(mtick.NullFormatter())
        axes[0].set_xlabel("True Threat Cost — Ground Truth (USD, log scale)")
        axes[0].set_ylabel("Inferred Threat Value — Telemetry Only (USD, log scale)")
        axes[0].set_title(
            f"Latent Economic Value Inference\n(r = {pearson_r:.3f} | Median APE = {med_ape:.1f}% | log10-MAE = {log10_mae:.3f})"
        )
        axes[0].legend(loc="lower right", fontsize=8.0, ncol=2)

    # Panel B: Flight-phase / track-split / swarm effector adaptation
    if not adapt.empty:
        bucket_order = [
            "SOLO_TRANSIT",
            "SOLO_LOITER",
            "SOLO_TERMINAL_DIVE",
            "SWARM_CLUSTER_TRANSIT",
            "SWARM_CLUSTER_TERMINAL_DIVE",
            "SOLO_STANDOFF_ORBIT",
            "TRACK_SPLIT_INBOUND_MISSILE",
        ]
        present_buckets = [b for b in bucket_order if b in set(adapt["context_bucket"])]
        for extra in sorted(set(adapt["context_bucket"]) - set(present_buckets)):
            present_buckets.append(extra)

        piv_ad = (
            adapt.pivot_table(index="context_bucket", columns="effector_label", values="share_pct", fill_value=0.0)
            .reindex(index=present_buckets, columns=EFFECTOR_ORDER, fill_value=0.0)
        )
        y_b = np.arange(len(present_buckets))
        left = np.zeros(len(present_buckets))
        for eff in EFFECTOR_ORDER:
            vals = piv_ad[eff].values
            axes[1].barh(
                y_b,
                vals,
                left=left,
                color=EFFECTOR_COLORS[eff],
                edgecolor="white",
                linewidth=0.7,
                height=0.58,
                label=EFFECTOR_SHORT[eff],
            )
            for idx, v in enumerate(vals):
                if v >= 10.0:
                    axes[1].text(
                        left[idx] + v / 2.0,
                        y_b[idx],
                        f"{v:.0f}%",
                        ha="center",
                        va="center",
                        fontsize=8.2,
                        fontweight="bold",
                        color="white" if eff in ("missiles", "microwave_attack", "laser_guns", "signal_jamming") else "#0F172A",
                    )
            left += vals

        pretty_buckets = [
            b.replace("SOLO_", "Solo: ")
            .replace("SWARM_CLUSTER_", "Swarm: ")
            .replace("TRACK_SPLIT_INBOUND_MISSILE", "Split: Inbound Missile")
            .replace("_", " ")
            .title()
            for b in present_buckets
        ]
        axes[1].set_yticks(y_b)
        axes[1].set_yticklabels(pretty_buckets, fontsize=9)
        axes[1].set_xlim(0, 100)
        axes[1].set_xlabel("Cost-Aware Effector Selection Share (%)")
        axes[1].set_title("Phase, Track-Split & Swarm Adaptation (Cost-Aware)")
        axes[1].legend(loc="upper center", bbox_to_anchor=(0.5, -0.15), ncol=4, fontsize=8.3)
        axes[1].invert_yaxis()

    fig.suptitle("Latent Cost Estimation Accuracy & Multi-Stage Tactical Adaptation", fontsize=14, fontweight="bold", y=0.99)
    plt.tight_layout(rect=[0, 0.04, 1, 0.94])
    fig.savefig(out_png, bbox_inches="tight")
    plt.close(fig)

    # --- Interactive Plotly HTML ---
    pfig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            f"Inferred vs. True Cost (r={pearson_r:.3f}, Median APE={med_ape:.1f}%)",
            "Cost-Aware Effector Adaptation by Flight Phase & Swarm State (%)",
        ),
        horizontal_spacing=0.14,
    )
    if not preds.empty:
        lo = max(300.0, float(preds["true_cost_usd"].min()) * 0.6)
        hi = float(max(preds["true_cost_usd"].max(), preds["inferred_uas_value_usd"].max())) * 1.4
        pfig.add_trace(
            go.Scatter(
                x=[lo, hi],
                y=[lo, hi],
                mode="lines",
                name="y = x",
                line=dict(color="#334155", dash="dash"),
                showlegend=False,
            ),
            row=1,
            col=1,
        )
        hex_colors = ["#0EA5E9", "#10B981", "#F59E0B", "#8B5CF6", "#EC4899", "#EF4444", "#B91C1C"]
        for cls, clr in zip(ARCHETYPE_ORDER, hex_colors):
            sub = preds[preds["true_drone_class"] == cls]
            if sub.empty:
                continue
            pfig.add_trace(
                go.Scatter(
                    x=sub["true_cost_usd"],
                    y=sub["inferred_uas_value_usd"],
                    mode="markers",
                    name=ARCHETYPE_SHORT[cls],
                    marker=dict(color=clr, size=7, opacity=0.78),
                    hovertemplate=(
                        f"True: {ARCHETYPE_SHORT[cls]}<br>"
                        "True Cost: $%{x:,.0f}<br>Inferred Value: $%{y:,.0f}<extra></extra>"
                    ),
                ),
                row=1,
                col=1,
            )

    if not adapt.empty:
        bucket_order = [
            "SOLO_TRANSIT",
            "SOLO_LOITER",
            "SOLO_TERMINAL_DIVE",
            "SWARM_CLUSTER_TRANSIT",
            "SWARM_CLUSTER_TERMINAL_DIVE",
            "SOLO_STANDOFF_ORBIT",
            "TRACK_SPLIT_INBOUND_MISSILE",
        ]
        present_buckets = [b for b in bucket_order if b in set(adapt["context_bucket"])]
        for extra in sorted(set(adapt["context_bucket"]) - set(present_buckets)):
            present_buckets.append(extra)
        piv_ad = (
            adapt.pivot_table(index="context_bucket", columns="effector_label", values="share_pct", fill_value=0.0)
            .reindex(index=present_buckets, columns=EFFECTOR_ORDER, fill_value=0.0)
        )
        pretty_buckets = [
            b.replace("SOLO_", "Solo: ")
            .replace("SWARM_CLUSTER_", "Swarm: ")
            .replace("TRACK_SPLIT_INBOUND_MISSILE", "Split: Inbound Missile")
            .replace("_", " ")
            .title()
            for b in present_buckets
        ]
        for eff in EFFECTOR_ORDER:
            pfig.add_trace(
                go.Bar(
                    name=EFFECTOR_SHORT[eff],
                    y=pretty_buckets,
                    x=piv_ad[eff].values,
                    orientation="h",
                    marker_color=EFFECTOR_COLORS[eff],
                    hovertemplate="%{y}<br>" + EFFECTOR_LABELS[eff] + ": %{x:.1f}%<extra></extra>",
                ),
                row=1,
                col=2,
            )

    pfig.update_layout(
        barmode="stack",
        title=dict(text="<b>Latent Cost Estimation & Multi-Stage Tactical Adaptation</b>", x=0.5),
        template="plotly_white",
        height=560,
        width=1300,
        legend=dict(orientation="h", yanchor="bottom", y=-0.26, xanchor="center", x=0.5),
    )
    pfig.update_xaxes(type="log", title_text="True Cost (USD, log)", row=1, col=1)
    pfig.update_yaxes(type="log", title_text="Inferred UAS Value (USD, log)", row=1, col=1)
    pfig.update_xaxes(title_text="Effector Selection Share (%)", range=[0, 100], row=1, col=2)
    pfig.update_yaxes(autorange="reversed", row=1, col=2)
    pfig.write_html(str(out_html), include_plotlyjs="cdn")

    return [out_png, out_html]


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def generate_all_charts(results_dir: Path, charts_dir: Path) -> List[Path]:
    charts_dir.mkdir(parents=True, exist_ok=True)
    summary_path = results_dir / "evaluation_summary.json"
    summary: Dict[str, Any] = {}
    if summary_path.is_file():
        with summary_path.open("r", encoding="utf-8") as fh:
            summary = json.load(fh)

    generated: List[Path] = []
    generated.extend(generate_chart_1_cumulative_economics(results_dir, charts_dir, summary))
    generated.extend(generate_chart_2_effector_mix(results_dir, charts_dir))
    generated.extend(generate_chart_3_performance_dq(results_dir, charts_dir))
    generated.extend(generate_chart_4_ground_truth_validation(results_dir, charts_dir, summary))
    generated.extend(generate_chart_5_cost_and_adaptation(results_dir, charts_dir, summary))
    return generated


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate publication-ready PNG and interactive HTML charts.")
    parser.add_argument(
        "--results-dir",
        type=Path,
        default=Path("experiments/benchmarks/results"),
        help="Directory containing evaluate_pipeline.py CSV/JSON outputs.",
    )
    parser.add_argument(
        "--charts-dir",
        type=Path,
        default=Path("experiments/benchmarks/charts"),
        help="Directory to write PNG and HTML charts.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    files = generate_all_charts(args.results_dir, args.charts_dir)
    print(f"[cuas-charts] Generated {len(files)} chart artifacts in {args.charts_dir}:")
    for f in files:
        print(f"  - {f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
