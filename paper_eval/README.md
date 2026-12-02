# Sedona SpatialBench — Reproducibility & Artifact Verification Guide (PVLDB 2027)

This guide documents the complete directory structure, hardware and software environments, execution protocol, canonical reproduction commands, and result-verification instructions for **Sedona SpatialBench: A Modern Benchmark for Spatial Analytical Engines**.

---

## 1. Execution Protocol (Section 5.4)

All benchmark results reported in Section 6 follow a standardized **1 warmup + 5 timed runs** protocol:
- Each query executes **1 uncached warmup run** (recorded as `warmup_time`, used for Cold-Start vs. Warmed-Up analysis in Sections 6.1.4 and 6.3.4), followed immediately by **5 timed runs** (recorded in `run_times`).
- Tables 3, 4, and 5 and Figures 2–9 report the arithmetic **mean ± sample standard deviation** (`mean`, `std_dev`) across the 5 timed runs.
- Every completed query is row-count verified against the reference engine (`SedonaDB` at $SF=10$, `Apache Sedona` at $SF=100$).
- Query timeout: **1,800s** (30 min) for single-node/HPC, **900s** (15 min) for 64-node distributed queries (1,800s for `diagonal` Q6). Timed-out or failed queries abort early so subsequent runs are not wasted.

---

## 2. Directory Organization (`~/sedona-spatialbench/`)

```text
sedona-spatialbench/
├── REPRODUCIBILITY.md                     # This guide (mirrored at paper_eval/README.md)
├── benchmark/
│   ├── run_benchmark.py                   # Unified single-node & HPC runner (1 warmup + 5 runs, setsid/killpg timeout)
│   └── verify_results.py                  # Row-count & output verification helper
└── paper_eval/
    ├── README.md                          # Mirror of REPRODUCIBILITY.md
    ├── single_node/                       # ENV 1 (Workstation SF=10) & ENV 3 (HPC SF=100) scripts
    │   ├── config.env                     # Environment paths (Conda, PostGIS port 5433, data paths)
    │   ├── setup_env.sh                   # Conda environment & engine setup
    │   ├── download_data.sh               # Generate/download SF=10 Parquet data
    │   ├── run_all_dl190_5run.sh          # Master 5-run launcher for all 7 single-node engines (default + optimized)
    │   ├── run_benchmarks.sh              # Individual single-node engine runner
    │   ├── measure_memory.py              # Peak physical memory (PSS via /proc/PID/smaps) profiler
    │   ├── run_memory_benchmarks.sh       # Launcher for Figure 3 (Q4 & Q12 peak PSS)
    │   └── slurm_sedonadb_sf100_hugemem.sh# Slurm batch job for ENV 3 (OSC Cardinal HPC, Table 5)
    ├── cluster/                           # ENV 2 (AWS EC2 65-Node Cluster, SF=100) scripts
    │   ├── setup/                         # Cluster node inventory & deployment configs
    │   ├── sql/                           # External table DDL (e.g., create_tables_asterixdb.sql)
    │   ├── orchestrators/                 # DL190-side AWS orchestrators (start/run/stop EC2)
    │   │   ├── run_all_aws_5run.py                    # Master 5-run AWS orchestrator (Sedona, ClickHouse, AsterixDB, Trino)
    │   │   ├── run_trino_geomesa_canonical_5run_aws.py# Canonical 5-run 64N Trino (Q1-Q9) & GeoMesa (Q1, Q3, Q7)
    │   │   ├── run_aws_sedona_topoff_5run.py          # 64N Sedona 5-run + distribution sensitivity top-off
    │   │   ├── run_clickhouse_rowcount_aws.py         # Live 64N ClickHouse row-count audit (5/5 exact match)
    │   │   ├── run_asterixdb_def_opt_aws.py           # 64N AsterixDB default vs. optimized (5-run)
    │   │   ├── run_asterixdb_scale_aws.py             # AsterixDB 1..64N strong & weak scalability (5-run)
    │   │   ├── run_asterixdb_dist_aws.py              # 64N AsterixDB distribution sensitivity Q6/Q2 (5-run)
    │   │   └── run_trino_dist_q6_aws.py               # 64N Trino distribution sensitivity Q6/Q2 (5-run)
    │   └── runners/                       # Master-node execution scripts (copied & run on sedona-master)
    │       ├── canonical_queries.py                   # Verified canonical SQL across all distributed engines
    │       ├── remote_trino_geomesa_canonical_5run.py # Canonical 64N Trino/GeoMesa 5-run runner
    │       ├── geomesa_canonical_5run_sub.py          # Spark-submit helper for GeoMesa 5.4.0
    │       ├── run_sedona_cluster.py                  # 64N Apache Sedona 1.9.1 (256 partitions, Table 4)
    │       ├── run_sedona_scalability.py              # 1..64N Apache Sedona strong scaling (16*N partitions, Fig. 6)
    │       ├── run_clickhouse_cluster.py              # 64N ClickHouse 26.10.3 (Table 4)
    │       ├── run_clickhouse_scalability.py          # 1..64N ClickHouse strong scaling (Fig. 6)
    │       ├── remote_asterixdb_def_opt.py            # 64N AsterixDB 0.9.10-SNAPSHOT default/optimized
    │       ├── remote_asterixdb_scale.py              # 1..64N AsterixDB strong & weak scaling
    │       ├── remote_asterixdb_dist_q6_q2.py         # 64N AsterixDB 5-distribution Q6/Q2
    │       ├── remote_sedona_dist_5run.py             # 64N Sedona 5-distribution Q6/Q2 (1,024 partitions)
    │       └── remote_trino_dist_q6.py                # 64N Trino 5-distribution Q6/Q2
    ├── advanced_thrusts/                  # Specialized deep-dive & sensitivity suites
    │   ├── thrust1_weak_scaling/          # Weak scalability (SF=6.25/node, 1..64N up to 2.4B rows, Fig. 7)
    │   ├── thrust5_polygon_complexity/    # DuckDB Q10 vertex-complexity profiling (Fig. 4)
    │   └── thrust6_distribution_sensitivity/ # Single-node (SF=10) & 64N (SF=100) 5-distribution suite (Figs. 8-9)
    ├── results_final/                     # Canonical, paper-exact 5-run JSONs (100% synced with Tables 3-5 & Figs. 2-9)
    ├── results_5run/                      # Raw 5-run outputs directly from DL190, AWS, and OSC Cardinal
    └── visualization/
        └── paper_scripts/                 # Exact matplotlib scripts that generate paper Figures 2-9
            ├── summarize_and_plot.py              # Figs. 2 & 5 (category scores) + Table 3/4 summaries
            ├── plot_peak_memory.py                # Fig. 3 (single-node peak PSS memory, Q4 & Q12)
            ├── plot_duckdb_q10.py                 # Fig. 4 (DuckDB Q10 polygon vertex complexity)
            ├── plot_strong_scalability.py         # Fig. 6 (1..64N strong scaling with ±1σ bands)
            ├── plot_weak_scalability.py           # Fig. 7 (1..64N weak scaling up to 2.4B rows)
            └── plot_distribution_sensitivity.py   # Figs. 8 & 9 (Q6 & Q2 across 5 distributions)
```

---

## 3. Hardware & Software Environments (Section 5.3)

### ENV 1: Workstation (`DL190`)
- **Hardware:** Intel Core i9-12900 (16 cores / 24 threads), 64 GB DDR5 RAM, 2 TB NVMe SSD, Ubuntu Linux.
- **Python:** `/local/storage/liang/.anaconda3/envs/spatialbench/bin/python`
- **Dataset ($SF=10$, 60M trips, 5.6 GB):** `/local/storage/liang/sf10/`
- **Engines:** SedonaDB 0.5.0, DuckDB 1.4.4, PostGIS 3.4 (PostgreSQL 12 on `127.0.0.1:5433`, data dir `/local/scratch/liang/postgis_db`), ClickHouse local, Polaris (Spatial Polars), GeoPandas.

### ENV 2: Distributed Cloud Cluster (`AWS EC2 65-Node Cluster`, `us-east-2`)
- **Hardware:** 1 Master + 64 `m7i.2xlarge` workers (8 vCPUs, 32 GB RAM each; 512 worker vCPUs, 2 TB aggregate RAM).
- **Dataset ($SF=100$, 600M trips, 56 GB):** `hdfs://master:9000/data/sf100/` (plus weak-scaling slices up to $SF=400$, 2.4B rows, and 5 spatial distributions `uniform, normal, diagonal, sierpinski, hierarchicalthomas`).
- **Engines:**
  - **Apache Sedona 1.9.1** / Spark 3.5.9 (`/opt/sedona-venv/bin/python3`, JARs `/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar`)
  - **Trino 484** (`/home/ubuntu/trino/server`, port `8085`)
  - **LocationTech GeoMesa 5.4.0** (`/opt/spark/bin/spark-submit --jars /home/ubuntu/geomesa/geomesa-fs_2.12-5.4.0/dist/spark/geomesa-fs-spark-runtime_2.12-5.4.0.jar`)
  - **ClickHouse Cluster 26.10.3** (`hdfsCluster` / 64-shard distributed views across `worker-01..worker-64`)
  - **Apache AsterixDB 0.9.10-SNAPSHOT** (master `042cb230`, CC/NC on `master:19002`)
- **Billing Safety:** All 65 EC2 instances remain `stopped` when idle; orchestrators automatically start and stop the cluster.

### ENV 3: Scale-Up HPC Node (`OSC Cardinal HugeMem`)
- **Hardware:** Single `hugemem` node (96 CPU cores, 2.1 TB RAM), Slurm account `PAS0350`.
- **Engine:** SedonaDB 0.5.0 on $SF=100$ (600M trips).

---

## 4. Artifact-to-Command Reproduction Matrix

Set `PY=/local/storage/liang/.anaconda3/envs/spatialbench/bin/python` and run from `~/sedona-spatialbench/paper_eval/`:

| Paper Artifact | Experiment | Env | Reproduction Command | Output JSON(s) in `results_final/` |
| :--- | :--- | :--- | :--- | :--- |
| **Table 3 & Fig. 2** (Sec. 6.1) | Single-Node $SF=10$ (7 engines, default + optimized, 1+5 runs) | ENV 1 | `bash single_node/run_all_dl190_5run.sh` | `{sedonadb,duckdb,postgis,postgis_noindex,clickhouse,spatial_polars,geopandas}_sf10_{default,optimized}.json` |
| **Fig. 3** (Sec. 6.1.1) | Peak Physical Memory (PSS) on Q4 & Q12 | ENV 1 | `bash single_node/run_memory_benchmarks.sh` | `*_memory_sf10_optimized.json` |
| **Fig. 4** (Sec. 6.2.2) | DuckDB Q10 Polygon Vertex Complexity | ENV 1 | `$PY advanced_thrusts/thrust5_polygon_complexity/benchmark_polygon_complexity.py` | `duckdb_q10_vertex_complexity.json` |
| **Table 4 & Fig. 5** (Sec. 6.3) | 64-Node Cluster $SF=100$ (5 engines, 1+5 runs) | ENV 2 | `$PY cluster/orchestrators/run_all_aws_5run.py` + `run_trino_geomesa_canonical_5run_aws.py` + `run_aws_sedona_topoff_5run.py` | `{sedona,trino,geomesa,clickhouse,asterixdb}_cluster_sf100_optimized.json` |
| **Fig. 6** (Sec. 6.4.1) | Strong Scalability ($1..64$ nodes, $SF=100$) | ENV 2 | `$PY cluster/orchestrators/run_all_aws_5run.py` + `run_asterixdb_scale_aws.py` | `{sedona,trino,geomesa,clickhouse,asterixdb}_cluster_sf100_nodes_{1..64}.json` |
| **Fig. 7** (Sec. 6.4.2) | Weak Scalability ($SF=6.25$/node, up to 2.4B rows) | ENV 2 | `$PY advanced_thrusts/thrust1_weak_scaling/orchestrate_weak_scalability.py --engine both` + `run_asterixdb_scale_aws.py` | `weak_scalability_{sedona,trino,asterixdb}_64n.json` |
| **Table 5** (Sec. 6.4.3) | Scale-Up HPC (`SedonaDB` 96 cores / 2.1 TB) vs. 64N Scale-Out | ENV 3 | `sbatch single_node/slurm_sedonadb_sf100_hugemem.sh` (on OSC Cardinal) | `sedonadb_sf100_cardinal_hugemem.json` |
| **Figs. 8 & 9** (Sec. 6.5) | 5 Spatial Distributions (Q6 & Q2, $SF=10$ & 64N $SF=100$) | ENV 1 & 2 | `$PY advanced_thrusts/thrust6_distribution_sensitivity/run_phase1_sf10.py` + `run_aws_sedona_topoff_5run.py` + `run_trino_dist_q6_aws.py` + `run_asterixdb_dist_aws.py` | `distribution_sensitivity_sf10_single_node.json`, `distribution_sensitivity_sf100_64n.json` |
| **Sec. 6.1.4 & 6.3.4** | Cold-Start (`warmup_time`) vs. Warmed-Up (`mean`) | ENV 1 & 2 | Stored directly in every `*_sf10_optimized.json` and `*_cluster_sf100_optimized.json` | `warmup_time` & `mean` fields across all 10 engines |

---

## 5. Verifying Results from the ZIP Archive

A self-contained verification archive is packaged at `~/sedona-spatialbench/spatialbench_vldb2027_results.zip`. It contains:
- `REPRODUCIBILITY.md` (this guide)
- `results/` — All canonical, paper-exact 5-run JSON files (including `warmup_time`, `run_times`, `mean`, `std_dev`, and `row_count` for every completed query across all 10 engines)
- `scripts/` — All matplotlib figure-generation scripts (`plot_strong_scalability.py`, `plot_weak_scalability.py`, `plot_distribution_sensitivity.py`, `plot_peak_memory.py`, `plot_duckdb_q10.py`, `summarize_and_plot.py`)

To verify every table number and regenerate figures from the ZIP on any machine with Python 3 and `matplotlib`:

```bash
unzip spatialbench_vldb2027_results.zip -d spatialbench_verify
cd spatialbench_verify
python3 scripts/summarize_and_plot.py
```
