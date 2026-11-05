# Sedona SpatialBench: Experimental Evaluation Suite (PVLDB 2027)

This directory contains the automated evaluation benchmarks, cluster deployment scripts, failure diagnostics, plotting utilities, and raw results for **Sedona SpatialBench: A Modern Benchmark for Spatial Analytical Engines** (PVLDB 2027).

---

## 1. Directory Structure Overview

The `paper_eval` workspace is organized into modular directories:

```
paper_eval/
├── README.md                      # This comprehensive navigation guide
├── EXPERIMENT_PLAN.md             # 7-thrust experimental enhancement plan (VLDB 2027)
├── CHECKPOINT.md                  # Milestone checkpoints & hardware specifications
├── run_me.sh                      # Unified wrapper script for single-node reproduction
│
├── single_node/                   # Workstation Single-Node Benchmarks (SF1 & SF10)
│   ├── run_benchmarks.sh          # Master driver for single-node baselines
│   ├── run_me.sh                  # One-command full reproduction runner
│   ├── setup_env.sh               # Conda environment initialization & verification
│   ├── download_data.sh           # SF1 & SF10 Parquet data retrieval script
│   ├── config.env                 # Engine paths, timeout, and thread settings
│   ├── run_mysql.py / load_mysql.py           # MySQL Spatial benchmark runner & loader
│   ├── run_spatialite.py / load_spatialite.py # SpatiaLite benchmark runner & loader
│   └── run_dask_geopandas.py                  # Dask + GeoPandas distributed-on-node runner
│
├── cluster/                       # Distributed AWS Cluster Benchmarks (SF100, 1–16 Nodes)
│   ├── setup/                     # Automated cluster deployment scripts
│   │   ├── 01_setup_ssh_and_hosts.py    # Inter-node passwordless SSH & /etc/hosts setup
│   │   ├── 02_install_base_packages.py  # Java 17, build tools, Python packages
│   │   ├── 03_deploy_hadoop_hdfs.py     # Hadoop 3.4.0 HDFS cluster configuration
│   │   ├── 04_deploy_spark_sedona.py    # Apache Spark 3.5.3 + Sedona 1.7.0 deployment
│   │   ├── 05_download_sf100_data.py    # SF100 data download & HDFS ingestion
│   │   ├── 06_deploy_clickhouse.py      # ClickHouse Cluster deployment
│   │   ├── 07_deploy_trino.py           # Trino 468 Cluster deployment
│   │   └── 08_deploy_geomesa.py         # LocationTech GeoMesa 5.4.0 deployment
│   ├── runners/                   # Distributed query & scalability execution scripts
│   │   ├── run_sedona_cluster.py / run_sedona_scalability.py
│   │   ├── run_trino_cluster.py / run_trino_scalability.py
│   │   ├── run_geomesa_cluster.py / run_geomesa_scalability.py
│   │   ├── run_clickhouse_cluster.py / run_clickhouse_scalability.py
│   │   ├── run_citus_cluster.py
│   │   └── run_asterixdb_cluster.py / run_asterixdb_scalability.py
│   ├── orchestrators/             # Cluster-wide scalability pipelines
│   │   ├── orchestrate_scalability.py            # Sedona, Trino, GeoMesa, ClickHouse
│   │   ├── orchestrate_asterixdb_scalability.py  # Apache AsterixDB (16 -> 1 nodes)
│   │   └── monitor_and_finalize_scalability.py   # Background monitor & healthchecker
│   ├── sql/                       # DDL & Table registration scripts
│   │   └── create_tables_asterixdb.sql           # AsterixDB Parquet HDFS external datasets
│   └── utils/                     # Cluster verification & utility scripts
│       ├── test_cluster.py                       # Cluster connectivity & health check
│       └── dist_download_hdfs.py                 # Multi-threaded HDFS downloader
│
├── advanced_thrusts/              # Experimental Thrusts (VLDB 2027 Research Extensions)
│   ├── thrust1_weak_scaling/      # Constant workload per node (37.5M rows/worker)
│   │   ├── orchestrate_weak_scalability.py
│   │   ├── remote_weak_scaling.py
│   │   └── generate_weak_scalability_plots.py
│   ├── thrust2_spatial_skew/      # Spatial clustering & distribution robustness (Zipfian, Hotspots)
│   │   └── profile_spatial_skew.py
│   ├── thrust3_storage_pushdown/  # OGC GeoParquet metadata vs. Z-Ordering pruning
│   │   ├── benchmark_storage_pushdown.py
│   │   └── data/                  # Spatially partitioned & sorted Parquet test datasets
│   ├── thrust4_index_tradeoffs/   # Secondary index build cost, memory footprint & speedup
│   │   └── benchmark_index_build.py
│   ├── thrust5_polygon_complexity/# Performance vs. vertex density (10 to 10,000 vertices)
│   │   └── benchmark_polygon_complexity.py
│   └── thrust6_concurrency/       # Multi-tenant concurrent throughput (1 to 32 clients)
│       └── benchmark_concurrency.py
│
├── failure_analysis/              # In-depth Single-Node Failure & Bottleneck Profiling
│   ├── 01_dataset/ to 08_correctness/ # Per-engine isolated testbeds & plans
│   ├── original_run/              # Raw traces, plans, and profiles
│   ├── plot_failures.py           # Breakdown plots for OOMs, timeouts, and errors
│   ├── REPORT_VLDB.md             # Formal VLDB failure taxonomy report
│   └── reproduce_all.sh           # Automated failure reproduction script
│
├── visualization/                 # Plot Generation & Result Aggregation
│   ├── generate_scalability_plots.py  # Multi-engine strong scalability speedup & latency curves
│   └── summarize_and_plot.py          # Single-node runtime & category breakdown plots
│
├── results/                       # Benchmark JSON Outputs
│   ├── cluster_raw/               # Raw per-query run files from distributed AWS cluster
│   ├── weak_scaling/              # Weak scaling measurement results
│   ├── concurrency/               # Throughput & latency percentile results
│   └── *.json                     # Standardized SF10, SF100, and node scalability runs
│
└── plots/                         # Generated Camera-Ready Figures & Reports
    ├── scalability_speedup.pdf / .png # Scalability speedup vs. linear
    ├── scalability_latency.pdf / .png # Execution time vs. node count
    ├── scalability_summary.md         # Markdown summary table for paper
    └── *.pdf / *.png                  # Single-node & failure analysis figures
```

---

## 2. Single-Node Workstation Benchmarks (`single_node/`)

Evaluates single-node spatial analytical engines (**SedonaDB, DuckDB, Polaris / Spatial Polars, GeoPandas, MySQL, SpatiaLite**) on **Scale Factor 10 (SF10, 60M fact rows)** on the 24-thread DL190 workstation.

```bash
# Quick reproduction via top-level forwarding runner:
./paper_eval/run_me.sh --sf 10 --engines sedonadb,duckdb,spatial_polars,geopandas --mode default

# Direct execution via single_node/:
cd paper_eval/single_node
./run_benchmarks.sh --sf 10 --engines sedonadb,duckdb --mode optimized
```

---

## 3. Distributed AWS Cluster Benchmarks (`cluster/`)

Evaluates distributed engines (**Apache Sedona on Spark, Trino, LocationTech GeoMesa, ClickHouse Cluster, Apache AsterixDB**) on **Scale Factor 100 (SF100, 600M fact rows)** across 1, 2, 4, 8, and 16 worker nodes (128 vCPUs, 477 GB RAM).

```bash
# Run AsterixDB 0.9.9 scalability pipeline across 16 -> 8 -> 4 -> 2 -> 1 nodes:
python3 paper_eval/cluster/orchestrators/orchestrate_asterixdb_scalability.py

# Run standard distributed baselines (Sedona, Trino, GeoMesa, ClickHouse):
python3 paper_eval/cluster/orchestrators/orchestrate_scalability.py
```

---

## 4. Advanced Experimental Thrusts (`advanced_thrusts/`)

Implements the experimental extensions described in `EXPERIMENT_PLAN.md`:

* **Thrust 1 (Weak Scaling)**: `advanced_thrusts/thrust1_weak_scaling/orchestrate_weak_scalability.py`
* **Thrust 2 (Spatial Skew)**: `advanced_thrusts/thrust2_spatial_skew/profile_spatial_skew.py`
* **Thrust 3 (Storage Pushdown)**: `advanced_thrusts/thrust3_storage_pushdown/benchmark_storage_pushdown.py`
* **Thrust 4 (Index Trade-offs)**: `advanced_thrusts/thrust4_index_tradeoffs/benchmark_index_build.py`
* **Thrust 5 (Polygon Complexity)**: `advanced_thrusts/thrust5_polygon_complexity/benchmark_polygon_complexity.py`
* **Thrust 6 (Concurrency)**: `advanced_thrusts/thrust6_concurrency/benchmark_concurrency.py`

---

## 5. Visualizations & Paper Figures (`visualization/`)

To regenerate the multi-engine distributed scalability figures and summary markdown table:

```bash
python3 paper_eval/visualization/generate_scalability_plots.py
```

Outputs generated:
* `paper_eval/plots/scalability_speedup.pdf` & `.png`
* `paper_eval/plots/scalability_latency.pdf` & `.png`
* `paper_eval/plots/scalability_summary.md`
