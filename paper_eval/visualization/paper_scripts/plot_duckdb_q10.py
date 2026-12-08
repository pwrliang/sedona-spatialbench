import matplotlib.pyplot as plt

# Publication style
plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
fig, axes = plt.subplots(1, 2, figsize=(7.4, 3.3))

labels = ["Non-County\n(115 Vertices)", "County\n(2,029 Vertices)"]
colors = ["#5bc0de", "#d9534f"]
spacing = 1.4
x = [0, spacing]

# Panel (a): Zone Count
ax1 = axes[0]
counts = [416.0, 38.7]
bars1 = ax1.bar(x, counts, color=colors, width=0.55, edgecolor="black", linewidth=0.6)
ax1.set_ylabel("Zones (Thousands)", fontsize=13.5, fontweight="bold")
ax1.set_ylim(0, 510)
ax1.set_xlim(-0.6, spacing + 0.6)
ax1.set_xticks(x)
ax1.set_xticklabels(labels, fontsize=12.0, fontweight="bold")
ax1.tick_params(axis="y", labelsize=12.0)
ax1.grid(axis="x", visible=False)
ax1.grid(axis="y", linestyle="--", alpha=0.5)
for bar in bars1:
    h = bar.get_height()
    ax1.text(bar.get_x() + bar.get_width()/2, h + 10, f"{h:.1f}k", ha="center", va="bottom", fontsize=13.0, fontweight="bold")
ax1.set_xlabel("(a) Zone Partition Count", fontsize=14.0, fontweight="bold", labelpad=8)

# Panel (b): Point-in-Polygon Refinement Time
ax2 = axes[1]
times = [0.22, 15.91]
bars2 = ax2.bar(x, times, color=colors, width=0.55, edgecolor="black", linewidth=0.6)
ax2.set_ylabel("Refinement Time (s)", fontsize=13.5, fontweight="bold")
ax2.set_ylim(0, 23)
ax2.set_xlim(-0.6, spacing + 0.6)
ax2.set_xticks(x)
ax2.set_xticklabels(labels, fontsize=12.0, fontweight="bold")
ax2.tick_params(axis="y", labelsize=12.0)
ax2.grid(axis="x", visible=False)
ax2.grid(axis="y", linestyle="--", alpha=0.5)
for bar in bars2:
    h = bar.get_height()
    ax2.text(bar.get_x() + bar.get_width()/2, h + 0.5, f"{h:.2f}s", ha="center", va="bottom", fontsize=13.0, fontweight="bold")

# Annotation
ax2.annotate("71x Slower Refinement!",
             xy=(spacing - 0.12, 17.6), xytext=(spacing * 0.45, 20.6),
             ha="center", fontsize=12.5, fontweight="bold", color="#d9534f",
             arrowprops=dict(arrowstyle="->", color="#d9534f", lw=1.5))

ax2.set_xlabel("(b) Runtime on 1M Trips", fontsize=14.0, fontweight="bold", labelpad=8)

plt.tight_layout()
plt.subplots_adjust(wspace=0.34)
plt.savefig("/Users/liang/Documents/Projects/VLDB2027-Benchmark/figures/duckdb_q10_vertex_complexity.pdf", bbox_inches="tight")
plt.savefig("/Users/liang/Documents/Projects/VLDB2027-Benchmark/figures/duckdb_q10_vertex_complexity.png", dpi=300, bbox_inches="tight")
plt.close()
print("Saved duckdb_q10_vertex_complexity successfully!")
