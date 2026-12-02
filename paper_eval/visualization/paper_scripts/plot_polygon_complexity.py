import json
import matplotlib.pyplot as plt
import numpy as np

with open("/Users/liang/Documents/Projects/VLDB2027-Benchmark/results/polygon_complexity_results.json") as f:
    data = json.load(f)

v_counts = data["vertex_counts"]
raycast = data["unindexed_raycast_ms"]
prepared = data["edge_indexed_prepared_ms"]

plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
fig, ax = plt.subplots(figsize=(4.5, 3.0))

ax.plot(v_counts, raycast, marker="o", color="#d9534f", linewidth=1.8, markersize=5,
        label="Unindexed Point-in-Polygon ($O(V)$)")
ax.plot(v_counts, prepared, marker="s", color="#1f77b4", linewidth=1.8, markersize=5,
        label="Hierarchical Edge-Indexed / Prepared ($O(\\log V)$)")

ax.set_xscale("log", base=2)
ax.set_yscale("log")

# X ticks formatted as 2^2, 2^4, ..., 2^16
ax.set_xticks(v_counts)
ax.set_xticklabels([f"$2^{{{int(np.log2(v))}}}$" for v in v_counts], fontsize=8.5, fontweight="bold")

ax.set_xlabel("Polygon Vertex Count ($V$, Log Scale)", fontsize=9.0, fontweight="bold", labelpad=5)
ax.set_ylabel("Containment Query Running Time (ms, Log Scale)", fontsize=9.0, fontweight="bold", labelpad=5)

# Annotation for 18.5x advantage at V=65536
last_v = v_counts[-1]
last_ray = raycast[-1]
last_prep = prepared[-1]
advantage = last_ray / last_prep

ax.annotate(f"{advantage:.1f}x Advantage\nvia Edge Indexing",
            xy=(last_v, last_prep), xytext=(last_v / 4, last_prep * 2.8),
            ha="center", fontsize=8.2, fontweight="bold", color="#1f77b4",
            arrowprops=dict(arrowstyle="->", color="#1f77b4", lw=1.3))

ax.set_title("Point-in-Polygon Scalability vs Vertex Complexity", fontsize=9.5, fontweight="bold", pad=8)
ax.legend(loc="upper left", fontsize=8.0, frameon=True)
ax.grid(True, which="both", linestyle="--", alpha=0.5)

plt.tight_layout()
plt.savefig("/Users/liang/Documents/Projects/VLDB2027-Benchmark/figures/polygon_complexity.pdf", bbox_inches="tight")
plt.savefig("/Users/liang/Documents/Projects/VLDB2027-Benchmark/figures/polygon_complexity.png", dpi=300, bbox_inches="tight")
plt.close()
print("Saved polygon_complexity.pdf successfully!")
