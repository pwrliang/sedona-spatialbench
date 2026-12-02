#!/usr/bin/env python3
"""
Summarize SpatialBench results and generate publication-quality figures
for Section 5 of the VLDB 2027 paper.
Categorizes query runtimes across the 4 functional categories defined in Section 4.1.
Marks failed and timed-out queries explicitly in place of missing bars.
Supports PostGIS evaluated under both indexed and no-index configurations.
"""

import argparse
import glob
import json
import os
import sys
from pathlib import Path
import numpy as np

try:
    import matplotlib.pyplot as plt
    import matplotlib.ticker as ticker
    HAS_MATPLOTLIB = True
except ImportError:
    HAS_MATPLOTLIB = False


QUERY_NAMES = [f"q{i}" for i in range(1, 13)]

# Four functional categories defined in Section 4.1 of the paper
QUERY_CATEGORIES = [
    ("Spatial Filtering & Range Scans", ["q1", "q2", "q3"]),
    ("Geometric Computation & Analytics", ["q5", "q7", "q9"]),
    ("Spatial Joins", ["q4", "q6", "q10", "q11"]),
    ("Distance-Based Spatial Joins", ["q8", "q12"])
]

SINGLE_NODE_ENGINES = [
    "sedonadb",
    "duckdb",
    "postgis",
    "postgis_noindex",
    "clickhouse",
    "spatial_polars",
    "geopandas"
]

CLUSTER_ENGINES = [
    "sedona_cluster",
    "trino_cluster",
    "geomesa_cluster",
    "clickhouse_cluster",
    "asterixdb_cluster"
]

ENGINE_ORDER = [
    "sedona_cluster",
    "apache_sedona",
    "trino_cluster",
    "geomesa_cluster",
    "clickhouse_cluster",
    "asterixdb_cluster",
    "sedonadb",
    "duckdb",
    "postgis",
    "postgis_noindex",
    "clickhouse",
    "spatial_polars",
    "geopandas",
    "dask_geopandas",
    "spatialite",
    "mysql",
    "trino"
]

ENGINE_COLORS = {
    "sedona_cluster": "#FF5722",     # Apache Sedona Deep Orange
    "trino_cluster": "#DD00A1",      # Trino Magenta
    "geomesa_cluster": "#006699",    # LocationTech GeoMesa Blue
    "clickhouse_cluster": "#2B2B2B", # ClickHouse Charcoal Black
    "asterixdb_cluster": "#C82333",  # Apache AsterixDB Red
    "postgis": "#336791",            # PostGIS / PostgreSQL Blue
    "postgis_noindex": "#7FAFD4",    # PostGIS Light Blue
    "duckdb": "#F5D000",             # DuckDB Yellow
    "sedonadb": "#FF5722",           # Apache SedonaDB Deep Orange
    "clickhouse": "#2B2B2B",         # ClickHouse Charcoal Black
    "spatial_polars": "#0075FF",     # Polars / Polaris Blue
    "geopandas": "#139C5A",          # GeoPandas Green
    "dask_geopandas": "#e377c2",     # Dask Pink
    "spatialite": "#c5b0d5",         # SpatiaLite Light Purple
    "mysql": "#bcbd22",              # MySQL Olive Yellow
    "apache_sedona": "#FF5722",      # Apache Sedona Deep Orange
    "trino": "#DD00A1"               # Trino Magenta
}


ENGINE_HATCHES = {
    "sedona_cluster": "oo",
    "trino_cluster": "..",
    "geomesa_cluster": "//",
    "clickhouse_cluster": "++",
    "asterixdb_cluster": "xx",
    "postgis": "//",
    "postgis_noindex": "\\",
    "duckdb": "xx",
    "sedonadb": "..",
    "clickhouse": "++",
    "spatial_polars": "**",
    "geopandas": "--",
    "dask_geopandas": "||",
    "spatialite": "//",
    "mysql": "\\",
    "apache_sedona": "oo",
    "trino": ".."
}

ENGINE_LABELS = {
    "sedona_cluster": "Apache Sedona (Cluster)",
    "trino_cluster": "Trino (Cluster)",
    "geomesa_cluster": "GeoMesa (Cluster)",
    "clickhouse_cluster": "ClickHouse (Cluster)",
    "asterixdb_cluster": "AsterixDB (Cluster)",
    "postgis": "PostGIS (Indexed)",
    "postgis_noindex": "PostGIS (No Index)",
    "duckdb": "DuckDB",
    "sedonadb": "SedonaDB",
    "clickhouse": "ClickHouse",
    "spatial_polars": "Polaris (Spatial Polars)",
    "geopandas": "GeoPandas",
    "dask_geopandas": "Dask-GeoPandas",
    "spatialite": "SpatiaLite",
    "mysql": "MySQL 8.0",
    "apache_sedona": "Apache Sedona",
    "trino": "Trino"
}


def load_results(results_dir: str, scale_factor: str, mode: str):
    """Load JSON result files matching the scale factor and mode."""
    pattern = os.path.join(results_dir, f"*sf{scale_factor}*.json")
    files = glob.glob(pattern)

    data = {}  # engine -> {query -> {"mean": float, "std": float, "runs": list}}
    for file_path in files:
        fname = os.path.basename(file_path).lower()
        if mode and mode.lower() not in fname:
            continue

        try:
            with open(file_path, "r") as f:
                content = json.load(f)

            if isinstance(content, list):
                # Infer engine name from file name (e.g. clickhouse_cluster_sf100_default.json -> clickhouse_cluster)
                base = fname.split(f"_sf{scale_factor}")[0]
                engine = base
                if engine not in data:
                    data[engine] = {}
                for q_item in content:
                    q = q_item.get("query", "").lower()
                    status = str(q_item.get("status", "")).lower()
                    t = q_item.get("mean")
                    if q:
                        if status == "success" and t is not None:
                            data[engine][q] = {
                                "mean": float(t),
                                "std": 0.0,
                                "runs": [float(t)]
                            }
                        elif status in ("failed", "timeout", "error"):
                            data[engine][q] = "TIMEOUT" if status == "timeout" else "FAILED"
            elif isinstance(content, dict) and "results" in content:
                raw_results = content["results"]
                if raw_results and isinstance(raw_results, list) and isinstance(raw_results[0], dict) and "results" in raw_results[0]:
                    suites = raw_results
                else:
                    top_engine = content.get("engine", "")
                    suites = [{"engine": top_engine, "results": raw_results}]

                for suite in suites:
                    engine = suite.get("engine", "")
                    if not engine:
                        continue
                    if engine not in data:
                        data[engine] = {}

                    for q_item in suite.get("results", []):
                        q = q_item.get("query", "").lower()
                        t = q_item.get("time_seconds")
                        if t is None:
                            t = q_item.get("mean")
                        status = str(q_item.get("status", "")).lower()
                        run_times = q_item.get("run_times")
                        std_dev = q_item.get("std_dev")
                        if q:
                            if status == "success" and t is not None:
                                data[engine][q] = {
                                    "mean": float(t),
                                    "std": float(std_dev) if std_dev is not None else 0.0,
                                    "runs": [float(r) for r in run_times] if run_times else [float(t)]
                                }
                            elif status in ("failed", "timeout", "error"):
                                data[engine][q] = "TIMEOUT" if status == "timeout" else "FAILED"
        except Exception as e:
            print(f"[WARN] Failed to parse {file_path}: {e}")

    return data


def generate_markdown_summary(data, output_file: str, sf: str, mode: str):
    """Generate markdown table with query timings and geometric means."""
    if str(sf) == "10":
        engines = [e for e in SINGLE_NODE_ENGINES if e in data]
    elif str(sf) == "100":
        engines = [e for e in CLUSTER_ENGINES if e in data]
    else:
        engines = [e for e in ENGINE_ORDER if e in data]
    if not engines:
        engines = sorted(data.keys())
    if not engines:
        print("[WARN] No engine results to summarize.")
        return

    lines = []
    lines.append(f"# SpatialBench Performance Summary (SF{sf}, Mode: {mode.capitalize()})\n")
    lines.append("| Query | " + " | ".join(ENGINE_LABELS.get(e, e) for e in engines) + " |")
    lines.append("|:---|" + "|".join([":---:"] * len(engines)) + "|")

    totals = {e: 0.0 for e in engines}
    valid_counts = {e: 0 for e in engines}
    log_sums = {e: 0.0 for e in engines}

    active_queries = [q for q in QUERY_NAMES if any(q in data[e] for e in engines)]

    for q in active_queries:
        row = [q.upper()]
        for e in engines:
            val = data[e].get(q)
            if isinstance(val, dict):
                mean = val["mean"]
                std = val.get("std", 0.0)
                if std > 0:
                    row.append(f"{mean:.2f}s (±{std:.2f})")
                else:
                    row.append(f"{mean:.2f}s")
                totals[e] += mean
                valid_counts[e] += 1
                log_sums[e] += np.log(max(mean, 1e-6))
            elif isinstance(val, (int, float)):
                row.append(f"{val:.2f}s")
                totals[e] += val
                valid_counts[e] += 1
                log_sums[e] += np.log(max(val, 1e-6))
            elif val == "TIMEOUT":
                row.append("TIMEOUT")
            elif val == "FAILED":
                row.append("FAILED")
            else:
                row.append("N/A")
        lines.append("| " + " | ".join(row) + " |")

    lines.append("| **Total Time** | " + " | ".join(f"**{totals[e]:.2f}s**" for e in engines) + " |")

    # Geometric mean
    geom_means = []
    for e in engines:
        if valid_counts[e] > 0:
            gm = np.exp(log_sums[e] / valid_counts[e])
            geom_means.append(f"{gm:.2f}s")
        else:
            geom_means.append("N/A")
    lines.append("| **Geom. Mean** | " + " | ".join(geom_means) + " |")

    summary_content = "\n".join(lines) + "\n"
    with open(output_file, "w") as f:
        f.write(summary_content)
    print(f"[OK] Summary table written to: {output_file}")
    print("\n" + summary_content)


def plot_categorized_execution_times(data, output_pdf: str, output_png: str, sf: str, mode: str):
    """
    Generate publication-quality 4-panel figure categorized according to Section 4.1:
      (a) Filtering & Range Scans (Q1-Q3)
      (b) Selective Join Planning (Q4, Q6)
      (c) Geometric Computation (Q5, Q7, Q9)
      (d) Heavy Spatial Joins (Q8, Q10-Q12)
    Uses subgridspec to preserve equal bar widths across panels with varying query counts.
    Explicitly marks failed and timed out queries with a vertical 'FAIL' label in engine color.
    """
    if not HAS_MATPLOTLIB:
        print("[WARN] Matplotlib not found, skipping figure generation.")
        return

    if str(sf) == "10":
        engines = [e for e in SINGLE_NODE_ENGINES if e in data]
    elif str(sf) == "100":
        engines = [e for e in CLUSTER_ENGINES if e in data]
    else:
        engines = [e for e in ENGINE_ORDER if e in data]
    if not engines:
        engines = sorted(data.keys())
    if not engines:
        return

    plt.style.use("seaborn-v0_8-whitegrid" if "seaborn-v0_8-whitegrid" in plt.style.available else "default")
    plt.rcParams["hatch.linewidth"] = 0.55

    fig = plt.figure(figsize=(7.2, 4.2))
    gs = fig.add_gridspec(2, 1, height_ratios=[1, 1], hspace=0.38)

    # Top row: 3 queries vs 2 queries
    w_top = [len(QUERY_CATEGORIES[0][1]), len(QUERY_CATEGORIES[1][1])]
    # Bottom row: 3 queries vs 4 queries
    w_bot = [len(QUERY_CATEGORIES[2][1]), len(QUERY_CATEGORIES[3][1])]

    gs_top = gs[0].subgridspec(1, 2, width_ratios=w_top, wspace=0.22)
    gs_bot = gs[1].subgridspec(1, 2, width_ratios=w_bot, wspace=0.22)

    axes = [
        fig.add_subplot(gs_top[0]),
        fig.add_subplot(gs_top[1]),
        fig.add_subplot(gs_bot[0]),
        fig.add_subplot(gs_bot[1])
    ]

    n_eng = len(engines)
    bar_width = 0.82 / n_eng

    for ax_idx, (cat_name, queries) in enumerate(QUERY_CATEGORIES):
        ax = axes[ax_idx]
        x = np.arange(len(queries))

        for i, eng in enumerate(engines):
            vals = []
            stds = []
            for q in queries:
                val = data[eng].get(q)
                if isinstance(val, dict):
                    vals.append(val["mean"])
                    stds.append(val.get("std", 0.0))
                elif isinstance(val, (int, float)):
                    vals.append(val)
                    stds.append(0.0)
                else:
                    vals.append(np.nan)
                    stds.append(0.0)

            offset = (i - (n_eng - 1) / 2) * bar_width
            eng_color = ENGINE_COLORS.get(eng, "#555555")

            yerr = None
            if any(s > 0 for s in stds):
                lower_err = [min(s, v * 0.9) if not np.isnan(v) else 0.0 for v, s in zip(vals, stds)]
                upper_err = stds
                yerr = [lower_err, upper_err]

            ax.bar(
                x + offset,
                vals,
                bar_width,
                yerr=yerr,
                capsize=1.5,
                error_kw={'elinewidth': 0.7, 'ecolor': '#222222', 'capthick': 0.7},
                label=ENGINE_LABELS.get(eng, eng),
                color=eng_color,
                edgecolor="black",
                linewidth=0.35,
                hatch=ENGINE_HATCHES.get(eng, "")
            )

            # Explicitly mark failed and timed out queries in place of missing bars
            for q_idx, q in enumerate(queries):
                val = data[eng].get(q)
                if val == "FAILED" or (not isinstance(val, (dict, int, float))):
                    pos_x = x[q_idx] + offset
                    ax.plot([pos_x, pos_x], [0.005, 0.007], color=eng_color, linewidth=1.3)
                    ax.text(
                        pos_x,
                        0.008,
                        "FAIL",
                        rotation=90,
                        ha="center",
                        va="bottom",
                        fontsize=4.6,
                        fontweight="bold",
                        color=eng_color
                    )

        ax.set_xticks(x)
        ax.set_xticklabels([q.upper() for q in queries], fontsize=8.5, fontweight="bold")
        ax.set_title(f"({chr(97+ax_idx)}) {cat_name}", fontsize=9, fontweight="bold", pad=4)
        ax.set_yscale("log")
        ax.set_ylim(0.005, 1200)
        ax.grid(axis="x", visible=False)
        ax.grid(axis="y", linestyle="--", alpha=0.5, linewidth=0.5)

        if ax_idx in (0, 2):
            ax.set_ylabel("Execution Time (s, log)", fontsize=8, fontweight="bold")

    # Shared legend placed cleanly at top without overlapping titles
    handles, labels = axes[0].get_legend_handles_labels()
    ncol = 4 if n_eng > 4 else n_eng
    fig.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, 0.99),
        ncol=ncol,
        fontsize=7.5,
        frameon=True,
        edgecolor="#cccccc"
    )

    fig.subplots_adjust(top=0.86, bottom=0.07, left=0.09, right=0.98)
    plt.savefig(output_pdf, bbox_inches="tight")
    plt.savefig(output_png, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"[OK] Categorized execution time figure saved: {output_pdf} and {output_png}")

    # Generate individual category figures as well
    out_dir = os.path.dirname(output_pdf)
    base_name = os.path.splitext(os.path.basename(output_pdf))[0]
    for ax_idx, (cat_name, queries) in enumerate(QUERY_CATEGORIES):
        fig_cat, ax_cat = plt.subplots(figsize=(max(3.2, len(queries) * 1.2), 3.2))
        x = np.arange(len(queries))
        for i, eng in enumerate(engines):
            vals = []
            stds = []
            for q in queries:
                val = data[eng].get(q)
                if isinstance(val, dict):
                    vals.append(val["mean"])
                    stds.append(val.get("std", 0.0))
                elif isinstance(val, (int, float)):
                    vals.append(val)
                    stds.append(0.0)
                else:
                    vals.append(np.nan)
                    stds.append(0.0)

            offset = (i - (n_eng - 1) / 2) * bar_width
            eng_color = ENGINE_COLORS.get(eng, "#555555")

            yerr = None
            if any(s > 0 for s in stds):
                lower_err = [min(s, v * 0.9) if not np.isnan(v) else 0.0 for v, s in zip(vals, stds)]
                upper_err = stds
                yerr = [lower_err, upper_err]

            ax_cat.bar(
                x + offset,
                vals,
                bar_width,
                yerr=yerr,
                capsize=2,
                error_kw={'elinewidth': 0.8, 'ecolor': '#222222', 'capthick': 0.8},
                label=ENGINE_LABELS.get(eng, eng),
                color=eng_color,
                edgecolor="black",
                linewidth=0.35,
                hatch=ENGINE_HATCHES.get(eng, "")
            )

            # Explicitly mark failed queries in individual category figures
            for q_idx, q in enumerate(queries):
                val = data[eng].get(q)
                if val == "FAILED" or (not isinstance(val, (dict, int, float))):
                    pos_x = x[q_idx] + offset
                    ax_cat.plot([pos_x, pos_x], [0.005, 0.007], color=eng_color, linewidth=1.3)
                    ax_cat.text(
                        pos_x,
                        0.008,
                        "FAIL",
                        rotation=90,
                        ha="center",
                        va="bottom",
                        fontsize=5.5,
                        fontweight="bold",
                        color=eng_color
                    )

        ax_cat.set_xticks(x)
        ax_cat.set_xticklabels([q.upper() for q in queries], fontsize=9, fontweight="bold")
        ax_cat.set_title(f"{cat_name}", fontsize=10, fontweight="bold")
        ax_cat.set_yscale("log")
        ax_cat.set_ylim(0.005, 1200)
        ax_cat.set_ylabel("Execution Time (s, log)", fontsize=9, fontweight="bold")
        ax_cat.grid(axis="y", linestyle="--", alpha=0.5, linewidth=0.5)
        ax_cat.legend(frameon=True, fontsize=7.0, loc="upper right", ncol=2)
        plt.tight_layout()
        cat_pdf = os.path.join(out_dir, f"{base_name}_cat{ax_idx+1}.pdf")
        cat_png = os.path.join(out_dir, f"{base_name}_cat{ax_idx+1}.png")
        plt.savefig(cat_pdf, bbox_inches="tight")
        plt.savefig(cat_png, dpi=300, bbox_inches="tight")
        plt.close()


def plot_category_breakdown(data, output_pdf: str, output_png: str, sf: str):
    """Plot overall performance scores across categories and overall."""
    if not HAS_MATPLOTLIB:
        return

    if str(sf) == "10":
        engines = [e for e in SINGLE_NODE_ENGINES if e in data]
        ref_engine = "sedonadb"
        ref_label = "SedonaDB"
    elif str(sf) == "100":
        engines = [e for e in CLUSTER_ENGINES if e in data]
        ref_engine = "sedona_cluster"
        ref_label = "Apache Sedona"
    else:
        engines = [e for e in ENGINE_ORDER if e in data]
        ref_engine = engines[0] if engines else None
        ref_label = ENGINE_LABELS.get(ref_engine, ref_engine)

    if not engines or not ref_engine or ref_engine not in data:
        return

    # Extract reference query times (defaulting to penalty if uncompleted)
    default_penalty = 1800.0
    ref_times = {}
    for q in QUERY_NAMES:
        val = data[ref_engine].get(q)
        if isinstance(val, dict):
            ref_times[q] = val["mean"] if val.get("mean") is not None else default_penalty
        elif isinstance(val, (int, float)):
            ref_times[q] = float(val)
        else:
            ref_times[q] = default_penalty

    # 4 functional categories + Overall
    score_categories = list(QUERY_CATEGORIES) + [("Overall Score", QUERY_NAMES)]
    categories = [cat_name for cat_name, q_list in score_categories]

    cat_scores = {e: [] for e in engines}

    for cat_name, q_list in score_categories:
        for e in engines:
            ratios = []
            for q in q_list:
                ref_t = ref_times.get(q, default_penalty)
                val = data[e].get(q)
                if isinstance(val, dict):
                    t = val["mean"] if val.get("mean") is not None else default_penalty
                elif isinstance(val, (int, float)):
                    t = float(val)
                else:
                    t = default_penalty  # Penalty for failed/timed out query
                ratios.append(ref_t / max(t, 1e-4))

            # Geometric mean of speedup ratios relative to reference
            score = np.exp(np.mean(np.log(ratios)))
            cat_scores[e].append(score)

    if str(sf) == "100":
        fig, ax = plt.subplots(figsize=(7.4, 3.9))
        x = np.arange(len(categories)) * 1.18
        width = 0.80 / len(engines)
    else:
        fig, ax = plt.subplots(figsize=(max(6.5, len(categories) * 1.55), 3.8))
        x = np.arange(len(categories))
        width = 0.82 / len(engines)

    for i, e in enumerate(engines):
        offset = (i - (len(engines) - 1) / 2) * width
        eng_color = ENGINE_COLORS.get(e, "#555555")

        for cat_idx in range(len(categories)):
            score = cat_scores[e][cat_idx]
            pos_x = x[cat_idx] + offset

            bar_label = ENGINE_LABELS.get(e, e).replace(" (Cluster)", "") if cat_idx == 0 else ""
            ax.bar(
                pos_x,
                score,
                width,
                label=bar_label,
                color=eng_color,
                edgecolor="black",
                linewidth=0.4,
                hatch=ENGINE_HATCHES.get(e, "")
            )

    # Reference line at Score = 1.00
    ax.axhline(1.0, color="#444444", linestyle="--", linewidth=1.1, alpha=0.85, zorder=3)

    ax.set_yscale("log")
    if str(sf) == "10":
        ax.set_ylim(0.002, 85.0)
        ylabel_fs, xtick_fs, ytick_fs, legend_fs = 10.8, 9.8, 10.5, 9.2
    else:
        ax.set_ylim(0.03, 9.5)
        ylabel_fs, xtick_fs, ytick_fs, legend_fs = 13.5, 11.2, 12.5, 11.2
    ax.set_ylabel("Overall Score (log)", fontsize=ylabel_fs, fontweight="bold")
    ax.set_xticks(x)
    if str(sf) == "100":
        wrapped_categories = [
            c.replace("Spatial Filtering & Range Scans", "Spatial Filtering\n& Range Scans")
             .replace("Geometric Computation & Analytics", "Geometric Comp.\n& Analytics")
             .replace("Distance-Based Spatial Joins", "Distance-Based\nSpatial Joins")
             .replace("Overall Score", "Overall\nScore")
            for c in categories
        ]
    else:
        wrapped_categories = [
            c.replace(" & ", "\n& ").replace(" Spatial ", "\nSpatial ").replace(" Score", "\nScore")
            for c in categories
        ]
    ax.set_xticklabels(wrapped_categories, fontsize=xtick_fs, fontweight="bold")
    ax.tick_params(axis="y", labelsize=ytick_fs)
    ncol = 3 if str(sf) == "100" else (4 if len(engines) > 4 else len(engines))
    ax.legend(
        frameon=False,
        fontsize=legend_fs,
        ncol=ncol,
        loc="upper center",
        bbox_to_anchor=(0.5, 0.995),
        columnspacing=0.9,
        handletextpad=0.4,
    )
    ax.grid(axis="x", visible=False)
    ax.grid(axis="y", linestyle="--", alpha=0.5, linewidth=0.5)

    plt.tight_layout()
    plt.savefig(output_pdf, bbox_inches="tight")
    plt.savefig(output_png, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"[OK] Category breakdown figure saved: {output_pdf} and {output_png}")


def main():
    parser = argparse.ArgumentParser(description="Summarize and plot SpatialBench results")
    parser.add_argument("--results-dir", type=str, required=True, help="Directory containing JSON results")
    parser.add_argument("--output-dir", type=str, required=True, help="Directory to save plots and tables")
    parser.add_argument("--sf", type=str, default="10", help="Scale factor (e.g., 1 or 10)")
    parser.add_argument("--mode", type=str, default="default", help="Mode: default or optimized")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    data = load_results(args.results_dir, args.sf, args.mode)

    if not data:
        print(f"[INFO] No results found matching SF{args.sf} and mode '{args.mode}' in {args.results_dir}")
        return

    summary_path = os.path.join(args.output_dir, f"summary_sf{args.sf}_{args.mode}.md")
    generate_markdown_summary(data, summary_path, args.sf, args.mode)

    pdf_bar = os.path.join(args.output_dir, f"runtimes_sf{args.sf}_{args.mode}.pdf")
    png_bar = os.path.join(args.output_dir, f"runtimes_sf{args.sf}_{args.mode}.png")
    plot_categorized_execution_times(data, pdf_bar, png_bar, args.sf, args.mode)

    pdf_cat = os.path.join(args.output_dir, f"categories_sf{args.sf}.pdf")
    png_cat = os.path.join(args.output_dir, f"categories_sf{args.sf}.png")
    plot_category_breakdown(data, pdf_cat, png_cat, args.sf)


if __name__ == "__main__":
    main()
