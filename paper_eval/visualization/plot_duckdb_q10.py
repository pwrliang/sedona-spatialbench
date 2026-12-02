#!/usr/bin/env python3
"""Generate Figure 4: DuckDB Q10 Point-in-Polygon Refinement Cost on Complex Polygons."""
from pathlib import Path
import matplotlib.pyplot as plt

BASE_DIR = Path(__file__).resolve().parent.parent
PLOTS_DIR = BASE_DIR / "plots"
PLOTS_DIR.mkdir(parents=True, exist_ok=True)

plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
fig, axes = plt.subplots(1, 2, figsize=(7.4, 3.3))

labels = ["Non-County\n(45 Vertices)", "County\n(2,028 Vertices)"]
colors = ["#5bc0de", "#d9534f"]
spacing = 1.4
x = [0, spacing]

ax1 = axes[0]
counts = [416.7, 38.0]
bars1 = ax1.bar(x, counts, color=colors, width=0.55, edgecolor="black", linewidth=0.6)
ax1.set_ylabel("Zones (Thousands)", fontsize=13.5, fontweight="bold")
ax1.set_ylim(0, 510)
ax1.set_xlim(-0.6, spacing + 0.6)
ax1.set_xticks(x)
ax1.set_xticklabels(labels, fontsize=12.0, fontweight="bold")
ax1.tick_params(axis="y", labelsize=12.0)
ax1.grid(axis="y", linestyle="--", alpha=0.5)
for bar in bars1:
    h = bar.get_height()
    ax1.text(bar.get_x() + bar.get_width()/2, h + 10, f"{h:.1f}k", ha="center", va="bottom", fontsize=13.0, fontweight="bold")
ax1.set_xlabel("(a) Zone Partition Count", fontsize=14.0, fontweight="bold", labelpad=8)

ax2 = axes[1]
times = [0.60, 17.67]
bars2 = ax2.bar(x, times, color=colors, width=0.55, edgecolor="black", linewidth=0.6)
ax2.set_ylabel("Refinement Time (s)", fontsize=13.5, fontweight="bold")
ax2.set_ylim(0, 22.0)
ax2.set_xlim(-0.6, spacing + 0.6)
ax2.set_xticks(x)
ax2.set_xticklabels(labels, fontsize=12.0, fontweight="bold")
ax2.tick_params(axis="y", labelsize=12.0)
ax2.grid(axis="y", linestyle="--", alpha=0.5)
for bar in bars2:
    h = bar.get_height()
    ax2.text(bar.get_x() + bar.get_width()/2, h + 0.4, f"{h:.2f}s", ha="center", va="bottom", fontsize=13.0, fontweight="bold")
ax2.annotate("29.5x Slower\n(O(V) Edge Scan)", xy=(spacing, 17.67), xytext=(0.15, 13.5),
             arrowprops=dict(arrowstyle="->", color="#b30000", lw=1.8),
             fontsize=11.5, fontweight="bold", color="#b30000",
             bbox=dict(boxstyle="round,pad=0.3", fc="#fff5f5", ec="#d9534f", lw=1.0))
ax2.set_xlabel("(b) Refinement Running Time (1M Trips)", fontsize=14.0, fontweight="bold", labelpad=8)

plt.tight_layout(pad=0.6, w_pad=1.4)
plt.savefig(PLOTS_DIR / "duckdb_q10_vertex_complexity.pdf", bbox_inches="tight")
plt.savefig(PLOTS_DIR / "duckdb_q10_vertex_complexity.png", dpi=300, bbox_inches="tight")
plt.close()
print(f"Saved {PLOTS_DIR / 'duckdb_q10_vertex_complexity.pdf'} successfully!")
