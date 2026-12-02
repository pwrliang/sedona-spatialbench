import matplotlib.pyplot as plt
import numpy as np

plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")

queries = ["Q1", "Q3", "Q4", "Q5", "Q7", "Q8", "Q9"]
sedona_raw = [0.0, 19.20, 0.06, 75.10, 0.0, 120.31, 0.0]
trino_raw = [5.69, 5.92, 2.90, 12.83, 6.92, 5.77, 0.09]

# Use a small visual floor of 1.0 GiB so near-zero streaming bars are visually distinct on a 140 GiB scale
sedona_plot = [max(v, 1.0) if v <= 0.5 else v for v in sedona_raw]
trino_plot = [max(v, 1.0) if v <= 0.5 else v for v in trino_raw]

x = np.arange(len(queries))
width = 0.38

fig, ax = plt.subplots(figsize=(3.33, 2.1))

bars1 = ax.bar(x - width/2, sedona_plot, width, label="Apache Sedona", color="#6a3d9a", edgecolor="black", linewidth=0.5, hatch="oo")
bars2 = ax.bar(x + width/2, trino_plot, width, label="Trino", color="#1f77b4", edgecolor="black", linewidth=0.5, hatch="..")

ax.set_ylabel("Peak Cluster RAM (GiB)", fontsize=7.8, fontweight="bold")
ax.set_xticks(x)
ax.set_xticklabels(queries, fontsize=7.5, fontweight="bold")
ax.set_ylim(0, 142)
ax.grid(axis="y", linestyle="--", alpha=0.5)

# Annotate Sedona bars
for bar, val in zip(bars1, sedona_raw):
    if val > 0.5:
        ax.text(bar.get_x() + bar.get_width()/2, val + 2.0, f"{val:.1f}", ha="center", va="bottom", fontsize=5.8, fontweight="bold", color="#4a2770")
    else:
        ax.text(bar.get_x() + bar.get_width()/2, 2.2, "~0", ha="center", va="bottom", fontsize=5.5, fontweight="bold", color="#4a2770")

# Annotate Trino bars
for bar, val in zip(bars2, trino_raw):
    if val > 0.5:
        ax.text(bar.get_x() + bar.get_width()/2, val + 2.0, f"{val:.1f}", ha="center", va="bottom", fontsize=5.8, fontweight="bold", color="#0e4b77")
    else:
        ax.text(bar.get_x() + bar.get_width()/2, 2.2, "<0.1", ha="center", va="bottom", fontsize=5.2, fontweight="bold", color="#0e4b77")

# Highlighting annotations
ax.annotate("120.3 GB\n(128-core join)", xy=(5 - width/2, 120.31), xytext=(4.1, 124.0),
            ha="center", fontsize=6.2, fontweight="bold", color="#6a3d9a",
            arrowprops=dict(arrowstyle="->", color="#6a3d9a", lw=0.9))

ax.annotate("Streaming <16.5 GB", xy=(3 + width/2, 12.83), xytext=(2.2, 50.0),
            ha="center", fontsize=6.4, fontweight="bold", color="#1f77b4",
            arrowprops=dict(arrowstyle="->", color="#1f77b4", lw=0.9))

ax.legend(loc="upper left", fontsize=7.0, frameon=True, framealpha=0.9)
plt.tight_layout()
plt.savefig("/Users/liang/Documents/Projects/VLDB2027-Benchmark/figures/distributed_memory_sf100.pdf", bbox_inches="tight")
plt.savefig("/Users/liang/Documents/Projects/VLDB2027-Benchmark/figures/distributed_memory_sf100.png", dpi=300, bbox_inches="tight")
plt.close()
print("Saved distributed_memory_sf100.pdf and .png successfully!")
