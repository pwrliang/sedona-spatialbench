#!/usr/bin/env python3
import matplotlib.pyplot as plt
import numpy as np

# Publication style for VLDB
plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")

engines = ["SedonaDB", "DuckDB", "ClickHouse", "Polars", "GeoPandas", "PostGIS"]
colors = ["#FF5722", "#F5D000", "#2B2B2B", "#0075FF", "#139C5A", "#336791"]
hatches = ["..", "xx", "++", "**", "--", "//"]

# We report Peak Proportional Set Size (PSS), which is equivalent to RSS for single-process
# multi-threaded engines (DuckDB, SedonaDB, ClickHouse, Polars, GeoPandas) and deduplicates
# shared buffer pools across parallel worker processes for multi-process engines (PostGIS).
# Both Q3 and Q4 completed across all 6/6 single-node engines in Table 3.
q3_pss = [2.67, 2.46, 1.85, 5.32, 53.72, 0.60]
q4_pss = [5.87, 4.09, 19.22, 30.95, 41.19, 19.42]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(3.65, 1.95), sharey=True)
y = np.arange(len(engines))[::-1] # SedonaDB at the top

# Panel (a): Q3 Spatial Aggregation
bars1 = ax1.barh(y, q3_pss, height=0.66, color=colors, edgecolor="black", linewidth=0.45, hatch=hatches)
ax1.set_yticks(y)
ax1.set_yticklabels(engines, fontsize=6.4, fontweight="bold", color="#111111")
ax1.set_xlabel("RAM (PSS, GiB)", fontsize=6.2, fontweight="bold")
ax1.set_title("(a) Q3: Aggregation", fontsize=6.8, fontweight="bold", pad=4)
ax1.set_xlim(0, 72)
ax1.set_xticks([0, 20, 40, 60])
ax1.tick_params(axis="x", labelsize=5.8)
ax1.grid(axis="y", visible=False)
ax1.grid(axis="x", visible=False)
for i, val in enumerate(q3_pss):
    ax1.text(val + 1.2, y[i], f"{val:.1f}", va="center", ha="left", fontsize=5.2, fontweight="bold", color="#222222")

# Panel (b): Q4 Containment Join
bars2 = ax2.barh(y, q4_pss, height=0.66, color=colors, edgecolor="black", linewidth=0.45, hatch=hatches)
ax2.set_xlabel("RAM (PSS, GiB)", fontsize=6.2, fontweight="bold")
ax2.set_title("(b) Q4: Containment", fontsize=6.8, fontweight="bold", pad=4)
ax2.set_xlim(0, 72)
ax2.set_xticks([0, 20, 40, 60])
ax2.tick_params(axis="x", labelsize=5.8)
ax2.grid(axis="y", visible=False)
ax2.grid(axis="x", visible=False)
for i, val in enumerate(q4_pss):
    ax2.text(val + 1.2, y[i], f"{val:.1f}", va="center", ha="left", fontsize=5.2, fontweight="bold", color="#222222")

plt.tight_layout()
plt.subplots_adjust(wspace=0.10)
plt.savefig("figures/peak_memory_sf10.pdf", bbox_inches="tight")
plt.savefig("figures/peak_memory_sf10.png", dpi=300, bbox_inches="tight")
plt.close()
print("Generated figures/peak_memory_sf10.pdf and png successfully!")
