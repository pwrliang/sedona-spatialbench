#!/usr/bin/env python3
"""
Generate Figure 7: Distributed Weak Scalability of Apache Sedona and Trino
across 1 to 64 Worker Nodes (Constant SF = 6.25 / Node, 37.5M to 2.4B Records).
2x3 Multi-panel layout matching Figure 6.
"""
import json
import os
from pathlib import Path
import matplotlib.pyplot as plt

base_dir = Path(__file__).resolve().parent.parent
results_dir = base_dir / "results"
if not results_dir.exists():
    results_dir = base_dir / "paper_eval" / "results"

figures_dir = base_dir / "figures"
if not figures_dir.exists():
    figures_dir = base_dir / "plots"
figures_dir.mkdir(parents=True, exist_ok=True)

with open(results_dir / "weak_scalability_sedona_64n.json") as f:
    sedona_data = json.load(f)["results"]

with open(results_dir / "weak_scalability_trino_64n.json") as f:
    trino_data = json.load(f)["results"]

with open(results_dir / "weak_scalability_asterixdb_64n.json") as f:
    asterix_data = json.load(f)["results"]

nodes = [1, 2, 4, 8, 16, 32, 64]
queries = [
    ("q1", "(a) Q1: Proximity",   (1.0, 60.0),   [2, 10, 40],       ["2", "10", "40"]),
    ("q3", "(b) Q3: BBox Aggr",   (1.5, 65.0),   [3, 10, 30],       ["3", "10", "30"]),
    ("q4", "(c) Q4: High-Value",  (10.0, 150.0), [20, 50, 100],     ["20", "50", "100"]),
    ("q5", "(d) Q5: Convex Hull", (8.0, 220.0),  [15, 50, 150],     ["15", "50", "150"]),
    ("q6", "(e) Q6: Zone Join",   (15.0, 2200.0),[20, 100, 500],    ["20", "100", "500"]),
    ("q7", "(f) Q7: Detour",      (1.5, 65.0),   [3, 10, 30],       ["3", "10", "30"]),
]

plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
fig, axes = plt.subplots(2, 3, figsize=(3.45, 1.90), sharey=False)

all_handles = {}

for ax, (q, title, ylim, yticks, yticklabels) in zip(axes.flatten(), queries):
    sedona_y = [sedona_data[str(n)][q] for n in nodes]
    sedona_det = sedona_data.get("_detailed", {})
    sedona_e = [sedona_det.get(str(n), {}).get(q, {}).get("std_dev", 0.0) or 0.0 for n in nodes]
    trino_y = [
        trino_data[str(n)][q] if isinstance(trino_data[str(n)][q], (int, float))
        else trino_data[str(n)][q]["time_seconds"]
        for n in nodes
    ]
    asterix_y = [asterix_data[str(n)][q] for n in nodes]
    asterix_det = asterix_data.get("_detailed", {})
    asterix_e = [asterix_det.get(str(n), {}).get(q, {}).get("std_dev", 0.0) or 0.0 for n in nodes]

    def _plot_eb(y, e, marker, color, label):
        if any(v > 0 for v in e):
            lo = [min(v, yv * 0.85) for yv, v in zip(y, e)]
            eb = ax.errorbar(range(len(nodes)), y, yerr=[lo, e], marker=marker, color=color,
                             linewidth=1.0, markersize=2.5, elinewidth=0.55, capsize=1.2, capthick=0.55, label=label)
            return eb[0]
        l, = ax.plot(range(len(nodes)), y, marker=marker, color=color, linewidth=1.0, markersize=2.5, label=label)
        return l

    l1 = _plot_eb(sedona_y, sedona_e, "o", "#FF5722", "Apache Sedona")
    l2 = _plot_eb(trino_y, [0.0]*len(nodes), "s", "#DD00A1", "Trino")
    l3 = _plot_eb(asterix_y, asterix_e, "v", "#C82333", "Apache AsterixDB")
    all_handles["Apache Sedona"] = l1
    all_handles["Trino"] = l2
    all_handles["Apache AsterixDB"] = l3

    ax.set_yscale("log")
    ax.set_ylim(*ylim)
    ax.set_yticks(yticks)
    ax.set_yticklabels(yticklabels, fontsize=4.8)
    ax.yaxis.set_minor_locator(plt.NullLocator())
    ax.tick_params(axis="y", pad=1.5)
    ax.set_xticks(range(len(nodes)))
    ax.set_xticklabels([str(n) for n in nodes], fontsize=4.8, fontweight="bold")
    ax.set_title(title, fontsize=5.5, fontweight="bold", pad=1.5)
    ax.grid(axis="x", visible=False)
    ax.grid(axis="y", linestyle="--", alpha=0.5)

for ax in axes[1, :]:
    ax.set_xlabel("Number of Nodes", fontsize=5.4, fontweight="bold", labelpad=1)

axes[0, 0].set_ylabel("Time (s, log)", fontsize=5.4, fontweight="bold", labelpad=1)
axes[1, 0].set_ylabel("Time (s, log)", fontsize=5.4, fontweight="bold", labelpad=1)

fig.legend([all_handles["Apache Sedona"], all_handles["Trino"], all_handles["Apache AsterixDB"]],
           ["Apache Sedona", "Trino", "Apache AsterixDB"],
           loc="upper center", bbox_to_anchor=(0.5, 1.05), ncol=3,
           fontsize=5.6, frameon=True, handletextpad=0.2, columnspacing=0.8)

plt.tight_layout(rect=[0, 0, 1, 0.94], pad=0.18, w_pad=0.35, h_pad=0.35)

pdf_path = figures_dir / "weak_scalability.pdf"
png_path = figures_dir / "weak_scalability.png"

plt.savefig(pdf_path, bbox_inches="tight")
plt.savefig(png_path, dpi=300, bbox_inches="tight")
plt.close()
print(f"Saved {pdf_path} and {png_path} successfully!")
