import json
import os
import matplotlib.pyplot as plt

engines = ['sedona', 'trino', 'geomesa', 'clickhouse', 'asterixdb']
engine_names = {
    'sedona': 'Apache Sedona',
    'trino': 'Trino',
    'geomesa': 'GeoMesa',
    'clickhouse': 'ClickHouse',
    'asterixdb': 'Apache AsterixDB'
}
colors = {
    'sedona': '#FF5722',     # Apache Sedona Deep Orange
    'trino': '#DD00A1',      # Trino Magenta
    'geomesa': '#006699',    # LocationTech GeoMesa Blue
    'clickhouse': '#2B2B2B', # ClickHouse Charcoal Black
    'asterixdb': '#C82333'   # Apache AsterixDB Red
}
markers = {
    'sedona': 'o',
    'trino': 's',
    'geomesa': '^',
    'clickhouse': 'D',
    'asterixdb': 'v'
}
nodes = [1, 2, 4, 8, 16, 32, 64]

data = {}
std_data = {}
base_dir = "/Users/liang/Documents/Projects/VLDB2027-Benchmark"
for eng in engines:
    data[eng] = {}
    std_data[eng] = {}
    for n in nodes:
        fname = os.path.join(base_dir, f"results/{eng}_cluster_sf100_nodes_{n}.json")
        if os.path.exists(fname):
            with open(fname) as f:
                content = json.load(f)
                for item in content:
                    q = item['query']
                    if item.get('status') == 'SUCCESS':
                        if q not in data[eng]:
                            data[eng][q] = {}
                            std_data[eng][q] = {}
                        data[eng][q][n] = item['mean']
                        std_data[eng][q][n] = item.get('std_dev') or 0.0

queries = [
    ('q1', '(a) Q1: Proximity Search'),
    ('q3', '(b) Q3: BBox Aggregation'),
    ('q4', '(c) Q4: High-Value Join'),
    ('q5', '(d) Q5: Convex Hull'),
    ('q7', '(e) Q7: Detour Detection')
]

plt.style.use('seaborn-v0_8-whitegrid' if 'seaborn-v0_8-whitegrid' in plt.style.available else 'default')
fig, axes = plt.subplots(1, 5, figsize=(7.2, 1.45), sharey=True)

all_handles, all_labels = {}, {}
for ax, (q, title) in zip(axes, queries):
    for eng in engines:
        if q in data[eng] and len(data[eng][q]) >= 2:
            x_pts = sorted(data[eng][q].keys())
            y_pts = [data[eng][q][x] for x in x_pts]
            y_err = [std_data[eng][q].get(x, 0.0) for x in x_pts]
            x_indices = [nodes.index(x) for x in x_pts]
            if any(e > 0 for e in y_err):
                lo = [min(e, y * 0.85) for y, e in zip(y_pts, y_err)]
                hi = y_err
                y_lo = [y - l for y, l in zip(y_pts, lo)]
                y_hi = [y + h for y, h in zip(y_pts, hi)]
                ax.fill_between(x_indices, y_lo, y_hi, color=colors[eng], alpha=0.22, linewidth=0, zorder=2)
                eb = ax.errorbar(x_indices, y_pts, yerr=[lo, hi], marker=markers[eng], color=colors[eng],
                                 label=engine_names[eng], linewidth=1.0, markersize=2.5,
                                 elinewidth=0.85, capsize=2.0, capthick=0.75, zorder=4)
                line = eb[0]
            else:
                line, = ax.plot(x_indices, y_pts, marker=markers[eng], color=colors[eng],
                                label=engine_names[eng], linewidth=1.0, markersize=2.5, zorder=3)
            all_handles[eng] = line
            all_labels[eng] = engine_names[eng]
        elif q in data[eng] and len(data[eng][q]) == 1:
            x = list(data[eng][q].keys())[0]
            y = data[eng][q][x]
            line, = ax.plot([nodes.index(x)], [y], marker=markers[eng], color=colors[eng],
                            markersize=4.8, linestyle='None', label=engine_names[eng])
            all_handles[eng] = line
            all_labels[eng] = engine_names[eng]

    ax.set_yscale('log')
    ax.set_ylim(0.7, 1300)
    ax.set_yticks([1, 10, 100, 500])
    ax.set_yticklabels(['1', '10', '100', '500'], fontsize=6.2)
    ax.set_xticks(range(len(nodes)))
    ax.set_xticklabels([str(n) for n in nodes], fontsize=6.2, fontweight='bold')
    ax.set_xlabel(f'Number of Nodes\n{title}', fontsize=6.8, fontweight='bold', labelpad=2)
    ax.grid(axis="x", visible=False)
    ax.grid(axis="y", linestyle='--', alpha=0.5)

axes[0].set_ylabel('Running Time (s, log)', fontsize=7.0, fontweight='bold')

h_list = [all_handles[e] for e in ['sedona', 'trino', 'geomesa', 'clickhouse', 'asterixdb'] if e in all_handles]
l_list = [all_labels[e] for e in ['sedona', 'trino', 'geomesa', 'clickhouse', 'asterixdb'] if e in all_labels]

fig.legend(h_list, l_list, loc='upper center', bbox_to_anchor=(0.5, 1.07), ncol=5,
           fontsize=6.8, frameon=True, handletextpad=0.2, columnspacing=0.8)

plt.tight_layout(rect=[0, 0, 1, 0.88], pad=0.25, w_pad=0.35)
pdf_path = os.path.join(base_dir, "figures/scalability_running_time.pdf")
png_path = os.path.join(base_dir, "figures/scalability_running_time.png")
plt.savefig(pdf_path, bbox_inches='tight')
plt.savefig(png_path, dpi=300, bbox_inches='tight')
plt.close()
print(f"Saved {pdf_path} and {png_path} successfully!")
