#!/usr/bin/env python3
"""Generate Figure 8: Spatial Partitioning Balance across Synthetic and Real-World Skew Distributions."""
import json
from pathlib import Path
import matplotlib.pyplot as plt
import numpy as np

BASE_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = BASE_DIR / "results"
PLOTS_DIR = BASE_DIR / "plots"
PLOTS_DIR.mkdir(parents=True, exist_ok=True)

with open(RESULTS_DIR / "spatial_skew_results.json") as f:
    data = json.load(f)

distributions = [
    "Uniform (Baseline)",
    "Gaussian Clustered (10 Hotspots)",
    "Zipfian Power-Law (α=1.5)",
    "Empirical Real-World (SF1)"
]
dist_labels = [
    "Uniform\n(Baseline)",
    "Gaussian Clustered\n(10 Hotspots)",
    "Zipfian Power-Law\n(α=1.5)",
    "Empirical Real-World\n(SF1)"
]
partitioners = ["Uniform Grid", "Quadtree", "KDB-Tree", "Morton Z-Curve"]
colors = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"]
hatches = ["//", "\\\\", "xx", ".."]

plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.2, 2.2))

x = np.arange(len(distributions))
n_part = len(partitioners)
bar_width = 0.82 / n_part

for i, part in enumerate(partitioners):
    vals = [data[dist][part]["cv"] for dist in distributions]
    offset = (i - (n_part - 1) / 2) * bar_width
    ax1.bar(x + offset, vals, bar_width, label=part, color=colors[i],
            hatch=hatches[i], edgecolor="black", linewidth=0.4)

ax1.set_xticks(x)
ax1.set_xticklabels(dist_labels, fontsize=7.2, fontweight="bold")
ax1.set_xlabel("(a) Partition Balance (Coefficient of Variation, Lower is Better)", fontsize=8.0, fontweight="bold", labelpad=6)
ax1.set_ylabel("Coefficient of Variation (CV = σ / μ)", fontsize=8.0, fontweight="bold")
ax1.set_ylim(0, 8.5)
ax1.grid(axis="y", linestyle="--", alpha=0.5)
ax1.legend(fontsize=7.0, frameon=True, loc="upper right")

for i, part in enumerate(partitioners):
    vals = [data[dist][part]["straggler_ratio"] for dist in distributions]
    offset = (i - (n_part - 1) / 2) * bar_width
    ax2.bar(x + offset, vals, bar_width, label=part, color=colors[i],
            hatch=hatches[i], edgecolor="black", linewidth=0.4)

ax2.set_xticks(x)
ax2.set_xticklabels(dist_labels, fontsize=7.2, fontweight="bold")
ax2.set_xlabel("(b) Partition Straggler Severity (Max / Mean, Lower is Better)", fontsize=8.0, fontweight="bold", labelpad=6)
ax2.set_ylabel("Straggler Ratio (Max Partition / Mean)", fontsize=8.0, fontweight="bold")
ax2.set_ylim(0, 65)
ax2.grid(axis="y", linestyle="--", alpha=0.5)
ax2.legend(fontsize=7.0, frameon=True, loc="upper right")

plt.tight_layout()
plt.savefig(PLOTS_DIR / "spatial_skew_analysis.pdf", bbox_inches="tight")
plt.savefig(PLOTS_DIR / "spatial_skew_analysis.png", dpi=300, bbox_inches="tight")
plt.close()
print(f"Saved {PLOTS_DIR / 'spatial_skew_analysis.pdf'} successfully!")
