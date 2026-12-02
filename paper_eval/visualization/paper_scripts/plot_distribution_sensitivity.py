#!/usr/bin/env python3
"""Generate compact two-panel Spatial Data Distribution Sensitivity figure (Q6)
for VLDB paper (<= 0.5 page total footprint).
Panel (a): Single-Node SF=10 (SedonaDB, DuckDB, Polaris)
Panel (b): 64-Node Cluster SF=100 (Apache Sedona, Trino)
"""
import json
from pathlib import Path
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
SF10_JSON = ROOT / "results" / "distribution_sensitivity_sf10_single_node.json"
SF100_JSON = ROOT / "results" / "distribution_sensitivity_sf100_cluster.json"
OUT_PDF = ROOT / "figures" / "distribution_sensitivity.pdf"
OUT_PNG = ROOT / "figures" / "distribution_sensitivity.png"
OUT_Q2_PDF = ROOT / "figures" / "distribution_sensitivity_q2.pdf"
OUT_Q2_PNG = ROOT / "figures" / "distribution_sensitivity_q2.png"

DISTS = ["uniform", "normal", "diagonal", "sierpinski", "hierarchicalthomas"]
DIST_LABELS = ["Uniform", "Normal", "Diagonal", "Sierpinski", "H-Thomas"]

# Official brand colors matching all other paper figures
COLORS = {
    "sedonadb": "#FF5722",       # Apache Sedona Orange-Red
    "duckdb": "#F5D000",         # DuckDB Official Yellow
    "spatial_polars": "#0075FF", # Polaris Blue
    "sedona": "#FF5722",         # Apache Sedona Orange-Red
    "trino": "#DD00A1",          # Trino Official Magenta
    "asterixdb": "#C82333",      # Apache AsterixDB Red
}
HATCHES = {
    "sedonadb": "..",
    "duckdb": "xx",
    "spatial_polars": "**",
    "sedona": "..",
    "trino": "xx",
    "asterixdb": "//",
}
LABELS = {
    "sedonadb": "SedonaDB",
    "duckdb": "DuckDB",
    "spatial_polars": "Polaris",
    "sedona": "Sedona",
    "trino": "Trino",
    "asterixdb": "AsterixDB",
}

with open(SF10_JSON) as f:
    sf10 = json.load(f)["distributions"]
with open(SF100_JSON) as f:
    sf100 = json.load(f)["distributions"]

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["DejaVu Sans", "Arial", "Helvetica"],
    "axes.edgecolor": "#444444",
    "axes.linewidth": 0.7,
})

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(4.8, 2.25), gridspec_kw={"width_ratios": [1.0, 1.0]})

x = np.arange(len(DISTS))

# Panel (a): Single-Node SF=10, Q6
engs_1 = ["sedonadb", "duckdb", "spatial_polars"]
w1 = 0.25
for i, e in enumerate(engs_1):
    vals = [sf10[d]["engines"][e]["q6"]["time_seconds"] for d in DISTS]
    errs = [sf10[d]["engines"][e]["q6"].get("std_dev") or 0.0 for d in DISTS]
    lo = [min(er, v * 0.85) for v, er in zip(vals, errs)]
    offset = (i - 1) * w1
    ax1.bar(
        x + offset, vals, w1,
        yerr=[lo, errs], capsize=1.5, error_kw={"elinewidth": 0.55, "capthick": 0.55, "ecolor": "#222222"},
        label=LABELS[e], color=COLORS[e], edgecolor="black", linewidth=0.4,
        hatch=HATCHES[e], zorder=3
    )

ax1.set_yscale("log")
ax1.set_ylim(0.5, 220.0)
ax1.set_ylabel("Q6 Time (s, log)", fontsize=8.0, fontweight="bold")
ax1.set_xticks(x)
ax1.set_xticklabels(DIST_LABELS, fontsize=6.8, fontweight="bold", rotation=22, ha="right")
ax1.tick_params(axis="y", labelsize=7.0)
ax1.set_title("(a) Single-Node (SF=10)", fontsize=8.0, fontweight="bold", pad=4)
ax1.grid(axis="y", linestyle="--", alpha=0.45, linewidth=0.45, zorder=0)
ax1.legend(frameon=False, fontsize=6.5, ncol=3, loc="upper center",
           handlelength=1.1, columnspacing=0.6, handletextpad=0.3, bbox_to_anchor=(0.5, 1.01))

# Panel (b): 64-Node Cluster SF=100, Q6
engs_2 = ["sedona", "trino", "asterixdb"]
w2 = 0.25
for i, e in enumerate(engs_2):
    vals = []
    errs = []
    is_tle = []
    for d in DISTS:
        rec = sf100[d]["engines"][e]["q6"]
        if rec.get("status") == "TIMEOUT" or rec.get("time_seconds") is None:
            vals.append(1800.0)
            errs.append(0.0)
            is_tle.append(True)
        else:
            vals.append(rec["time_seconds"])
            errs.append(rec.get("std_dev") or 0.0)
            is_tle.append(False)
    lo = [min(er, v * 0.85) for v, er in zip(vals, errs)]
    offset = (i - 1) * w2
    bars = ax2.bar(
        x + offset, vals, w2,
        yerr=[lo, errs], capsize=1.5, error_kw={"elinewidth": 0.55, "capthick": 0.55, "ecolor": "#222222"},
        label=LABELS[e], color=COLORS[e], edgecolor="black", linewidth=0.4,
        hatch=HATCHES[e], zorder=3
    )
    for b, tle in zip(bars, is_tle):
        if tle:
            b.set_alpha(0.55)
            b.set_linestyle("--")
            ax2.text(
                b.get_x() + b.get_width() / 2.0, 1950.0, "TLE",
                ha="center", va="bottom", fontsize=6.3, fontweight="bold", color="#B71C1C"
            )

ax2.set_yscale("log")
ax2.set_ylim(10.0, 8000.0)
ax2.set_xticks(x)
ax2.set_xticklabels(DIST_LABELS, fontsize=6.8, fontweight="bold", rotation=22, ha="right")
ax2.tick_params(axis="y", labelsize=7.0)
ax2.set_title("(b) 64-Node Cluster (SF=100)", fontsize=8.0, fontweight="bold", pad=4)
ax2.grid(axis="y", linestyle="--", alpha=0.45, linewidth=0.45, zorder=0)
ax2.legend(frameon=False, fontsize=6.5, ncol=3, loc="upper center",
           handlelength=1.1, columnspacing=0.6, handletextpad=0.3, bbox_to_anchor=(0.5, 1.01))

plt.tight_layout(w_pad=0.8)
plt.savefig(OUT_PDF, bbox_inches="tight")
plt.savefig(OUT_PNG, dpi=300, bbox_inches="tight")
plt.close()
print(f"[OK] Saved {OUT_PDF} and {OUT_PNG}")

# --- Generate matching Q2 two-panel figure ---
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(4.8, 2.25), gridspec_kw={"width_ratios": [1.0, 1.0]})

# Panel (a): Single-Node SF=10, Q2
for i, e in enumerate(engs_1):
    vals = [sf10[d]["engines"][e]["q2"]["time_seconds"] for d in DISTS]
    errs = [sf10[d]["engines"][e]["q2"].get("std_dev") or 0.0 for d in DISTS]
    lo = [min(er, v * 0.85) for v, er in zip(vals, errs)]
    offset = (i - 1) * w1
    ax1.bar(
        x + offset, vals, w1,
        yerr=[lo, errs], capsize=1.5, error_kw={"elinewidth": 0.55, "capthick": 0.55, "ecolor": "#222222"},
        label=LABELS[e], color=COLORS[e], edgecolor="black", linewidth=0.4,
        hatch=HATCHES[e], zorder=3
    )

ax1.set_yscale("log")
ax1.set_ylim(0.3, 140.0)
ax1.set_ylabel("Q2 Time (s, log)", fontsize=8.0, fontweight="bold")
ax1.set_xticks(x)
ax1.set_xticklabels(DIST_LABELS, fontsize=6.8, fontweight="bold", rotation=22, ha="right")
ax1.tick_params(axis="y", labelsize=7.0)
ax1.set_title("(a) Single-Node (SF=10)", fontsize=8.0, fontweight="bold", pad=4)
ax1.grid(axis="y", linestyle="--", alpha=0.45, linewidth=0.45, zorder=0)
ax1.legend(frameon=False, fontsize=6.5, ncol=3, loc="upper center",
           handlelength=1.1, columnspacing=0.6, handletextpad=0.3, bbox_to_anchor=(0.5, 1.01))

# Panel (b): 64-Node Cluster SF=100, Q2
for i, e in enumerate(engs_2):
    vals = [sf100[d]["engines"][e]["q2"]["time_seconds"] for d in DISTS]
    errs = [sf100[d]["engines"][e]["q2"].get("std_dev") or 0.0 for d in DISTS]
    lo = [min(er, v * 0.85) for v, er in zip(vals, errs)]
    offset = (i - 1) * w2
    ax2.bar(
        x + offset, vals, w2,
        yerr=[lo, errs], capsize=1.5, error_kw={"elinewidth": 0.55, "capthick": 0.55, "ecolor": "#222222"},
        label=LABELS[e], color=COLORS[e], edgecolor="black", linewidth=0.4,
        hatch=HATCHES[e], zorder=3
    )

ax2.set_yscale("log")
ax2.set_ylim(2.0, 700.0)
ax2.set_xticks(x)
ax2.set_xticklabels(DIST_LABELS, fontsize=6.8, fontweight="bold", rotation=22, ha="right")
ax2.tick_params(axis="y", labelsize=7.0)
ax2.set_title("(b) 64-Node Cluster (SF=100)", fontsize=8.0, fontweight="bold", pad=4)
ax2.grid(axis="y", linestyle="--", alpha=0.45, linewidth=0.45, zorder=0)
ax2.legend(frameon=False, fontsize=6.5, ncol=3, loc="upper center",
           handlelength=1.1, columnspacing=0.6, handletextpad=0.3, bbox_to_anchor=(0.5, 1.01))

plt.tight_layout(w_pad=0.8)
plt.savefig(OUT_Q2_PDF, bbox_inches="tight")
plt.savefig(OUT_Q2_PNG, dpi=300, bbox_inches="tight")
plt.close()
print(f"[OK] Saved {OUT_Q2_PDF} and {OUT_Q2_PNG}")
