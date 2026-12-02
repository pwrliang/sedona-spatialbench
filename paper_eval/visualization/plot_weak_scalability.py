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

nodes = [1, 2, 4, 8, 16, 32, 64]
queries = [
    ("q1", "(a) Q1: Proximity"),
    ("q3", "(b) Q3: BBox Aggr"),
    ("q4", "(c) Q4: High-Value"),
    ("q5", "(d) Q5: Convex Hull"),
    ("q6", "(e) Q6: Zone Join"),
    ("q7", "(f) Q7: Detour")
]

plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
fig, axes = plt.subplots(2, 3, figsize=(3.35, 1.85), sharey=True)

all_handles = {}

for ax, (q, title) in zip(axes.flatten(), queries):
    sedona_y = [sedona_data[str(n)][q] for n in nodes]
    trino_y = [
        trino_data[str(n)][q] if isinstance(trino_data[str(n)][q], (int, float))
        else trino_data[str(n)][q]["time_seconds"]
        for n in nodes
    ]

    l1, = ax.plot(range(len(nodes)), sedona_y, marker="o", color="#FF5722",
                  linewidth=1.0, markersize=2.6, label="Apache Sedona")
    l2, = ax.plot(range(len(nodes)), trino_y, marker="s", color="#DD00A1",
                  linewidth=1.0, markersize=2.6, label="Trino")
    all_handles["Apache Sedona"] = l1
    all_handles["Trino"] = l2

    ax.set_yscale("log")
    ax.set_ylim(2.0, 1000)
    ax.set_yticks([5, 20, 100, 500])
    ax.set_yticklabels(["5s", "20s", "100s", "500s"], fontsize=5.0)
    ax.set_xticks(range(len(nodes)))
    ax.set_xticklabels([str(n) for n in nodes], fontsize=4.8, fontweight="bold")
    ax.set_title(title, fontsize=5.5, fontweight="bold", pad=1.5)
    ax.grid(True, linestyle="--", alpha=0.5)

for ax in axes[1, :]:
    ax.set_xlabel("Nodes (N)", fontsize=5.4, fontweight="bold", labelpad=1)

axes[0, 0].set_ylabel("Time (s, log)", fontsize=5.4, fontweight="bold", labelpad=1)
axes[1, 0].set_ylabel("Time (s, log)", fontsize=5.4, fontweight="bold", labelpad=1)

fig.legend([all_handles["Apache Sedona"], all_handles["Trino"]], ["Apache Sedona", "Trino"],
           loc="upper center", bbox_to_anchor=(0.5, 1.05), ncol=2,
           fontsize=5.8, frameon=True, handletextpad=0.2, columnspacing=1.0)

plt.tight_layout(rect=[0, 0, 1, 0.94], pad=0.18, w_pad=0.25, h_pad=0.35)

pdf_path = figures_dir / "weak_scalability.pdf"
png_path = figures_dir / "weak_scalability.png"

plt.savefig(pdf_path, bbox_inches="tight")
plt.savefig(png_path, dpi=300, bbox_inches="tight")
plt.close()
print(f"Saved {pdf_path} and {png_path} successfully!")
