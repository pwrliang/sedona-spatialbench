# Sedona SpatialBench — Full Section 6 Reproducibility Guide (PVLDB 2027)

This guide enables any researcher or coding agent to reproduce **every table (Tables 3–5), every figure (Figures 2–9), and every diagnostic experiment in Section 6** of *Sedona SpatialBench: A Modern Benchmark for Spatial Analytical Engines*.

---

## 1. Exact Engine Versions (Table 2) & Hardware Environments (Section 5.3)

| Engine | Tier | Exact Version | Mode Reported in Paper |
|---|---|---|---|
| **PostGIS** | Single Node (ENV 1) | `3.0 (PG 12)` | `optimized` (No-Index & GiST-Indexed) |
| **SedonaDB** | Single Node (ENV 1) & HPC (ENV 3) | `0.5.0` | `optimized` (24T workstation / 96C HPC) |
| **DuckDB** | Single Node (ENV 1) | `2.0.1` | `optimized` (24T, 48 GB memory limit) |
| **ClickHouse** | Single Node (ENV 1) & Cluster (ENV 2) | `26.12.1` | `default` (single-node) / `optimized` (64N) |
| **GeoPandas** | Single Node (ENV 1) | `1.2.1` | `default` |
| **Spatial Polars** | Single Node (ENV 1) | `0.5.1 (Polars 2.2.0)` | `default` |
| **Apache Sedona** | Distributed Cluster (ENV 2) | `1.9.1 (Spark 3.5)` | `optimized` (256 partitions for 64N; `16*N` for scaling) |
| **Trino** | Distributed Cluster (ENV 2) | `484` | `optimized` |
| **GeoMesa** | Distributed Cluster (ENV 2) | `5.4 (Spark 3.5)` | `optimized` |
| **Apache AsterixDB** | Distributed Cluster (ENV 2) | `0.9.10-dev` | `optimized` |

- **ENV 1 (Workstation / DL190):** Intel i9-12900 (16C/24T), 64 GB RAM, 2 TB NVMe, Conda Python `/local/storage/liang/.anaconda3/envs/spatialbench/bin/python`, `SF=10` data at `/local/storage/liang/sf10`.
- **ENV 2 (AWS EC2 Cluster, `us-east-2`):** 1 coordinator + 64 `m7i.2xlarge` workers (8 vCPU, 32 GB RAM each), `SF=100` Parquet on HDFS.
- **ENV 3 (OSC Cardinal HPC):** Single `hugemem` node (96 cores, 2.1 TiB RAM), `SF=100` Parquet on scratch storage.

---

## 2. Execution Protocol & Hygiene Rules (Section 5.4)

1. **1 warmup + 5 timed runs:** Every query executes 1 uncached warmup run (`warmup_time`, used in Sections 6.1.4 & 6.3.4) followed by 5 timed runs (`mean ± std_dev`).
2. **Timeouts:** `1,800s` (30 min) for single-node/HPC; `900s` (15 min) for 64-node distributed queries (`1,800s` for Sedona `diagonal` Q6).
3. **Critical Single-Node Memory Hygiene:** Keep PostgreSQL 12 **STOPPED** while running `sedonadb`, `duckdb`, `spatial_polars`, `geopandas`, and `clickhouse` (idle PostgreSQL holds ~9.8 GiB `shared_buffers`, which causes OOM on Polars Q11 and GeoPandas Q2/Q3). Start PostgreSQL only for `postgis_noindex` and `postgis`, then stop it afterward. `paper_eval/single_node/run_single_node_table3.py` enforces this automatically alongside an orphan-process cleanup barrier between engines.
4. **AWS Cost Hygiene:** Always verify all 65 AWS EC2 instances are `stopped` after any cluster run.

---

## 3. Section 6 Master Map (Experiment → Script → Result JSON → Paper Artifact)

| Paper Section | Artifact | Reproduction Script | Canonical Result JSON(s) (`paper_eval/results_final/`) | Plot Script (`paper_eval/visualization/paper_scripts/`) |
|---|---|---|---|---|
| **6.1** Single-Node (`SF=10`) | **Table 3**, **Fig. 2** | `paper_eval/single_node/run_single_node_table3.py` | `{sedonadb,duckdb,postgis,postgis_noindex}_sf10_optimized.json`, `{spatial_polars,geopandas,clickhouse}_sf10_default.json` | `summarize_and_plot.py --sf 10 --mode optimized` |
| **6.1.1** Peak Memory (`Q3, Q4`) | **Fig. 3** | `paper_eval/single_node/run_fig3_memory_q3_q4.py` | `q3_memory_sf10_summary.json`, `*_memory_sf10_optimized.json` | `plot_peak_memory.py` |
| **6.2.1** DuckDB Q9 Plan Rewrite | Sec. 6.2.1 prose | `paper_eval/single_node/run_sec62_duckdb_diagnostics.py` | *(prints Q9 `SPATIAL_JOIN` rewrite ~0.19s)* | — |
| **6.2.2** DuckDB Q10 Complexity | **Fig. 4** | `paper_eval/single_node/run_sec62_duckdb_diagnostics.py` | `fig4_duckdb_q10_complexity.json` | `plot_duckdb_q10.py` |
| **6.3** 64-Node Cluster (`SF=100`) | **Table 4**, **Fig. 5** | `paper_eval/cluster/orchestrators/run_all_aws_5run.py`, `run_trino_geomesa_canonical_5run_aws.py`, `run_asterixdb_def_opt_aws.py`, `run_clickhouse_rowcount_aws.py` | `{sedona,trino,geomesa,clickhouse,asterixdb}_cluster_sf100_optimized.json`, `clickhouse_64n_rowcount_audit.json` | `summarize_and_plot.py --sf 100 --mode optimized` |
| **6.4.1** Strong Scaling (`1..64N`) | **Fig. 6** | `paper_eval/cluster/orchestrators/orchestrate_scalability.py`, `run_asterixdb_scale_aws.py`, `run_all_aws_5run.py` | `*_cluster_sf100_nodes_{1,2,4,8,16,32,64}.json` | `plot_strong_scalability.py` |
| **6.4.2** Weak Scaling (`1..64N`, `SF=6.25/N`) | **Fig. 7** | `paper_eval/advanced_thrusts/thrust1_weak_scaling/orchestrate_weak_scalability.py`, `run_asterixdb_scale_aws.py` | `weak_scalability_{sedona,trino,asterixdb}_64n.json` | `plot_weak_scalability.py` |
| **6.4.3** Scale-Up vs. Scale-Out | **Table 5** | `paper_eval/single_node/slurm_sedonadb_sf100_hugemem.sh` | `sedonadb_sf100_cardinal_hugemem.json` + Table 4 JSONs | — |
| **6.5** Distribution Sensitivity (`SF=10` & `SF=100`) | **Figs. 8 & 9** | `paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_phase1_sf10.py`, `run_phase2_sf100_aws.py`, `run_asterixdb_dist_aws.py`, `run_trino_dist_q6_aws.py`, `run_sedona_diagonal_q6_1800s_aws.py` | `distribution_sensitivity_sf10_single_node.json`, `distribution_sensitivity_sf100_cluster.json` | `plot_distribution_sensitivity.py` |

---

## 4. Step-by-Step Reproduction Commands

### A. Single-Node Suite on Workstation (ENV 1, `SF=10`)
```bash
# 1. Table 3 & Fig. 2 (all 7 single-node configs, 1 warmup + 5 runs, ~18h overnight)
#    Automatically isolates PostgreSQL RAM and cleans up orphan workers between engines.
nohup /local/storage/liang/.anaconda3/envs/spatialbench/bin/python -u \
    paper_eval/single_node/run_single_node_table3.py \
    --data-dir /local/storage/liang/sf10 \
    --output-dir /local/storage/liang/repro_table3 \
    < /dev/null > /tmp/repro_table3.log 2>&1 &

# 2. Fig. 3 Peak Physical Memory (Q3 & Q4 PSS across all 6 engines, ~5 min)
/local/storage/liang/.anaconda3/envs/spatialbench/bin/python -u \
    paper_eval/single_node/run_fig3_memory_q3_q4.py \
    --data-dir /local/storage/liang/sf10 \
    --output-dir /tmp/repro_fig3

# 3. Section 6.2 DuckDB 2.0.1 Diagnostics (Q9 SPATIAL_JOIN rewrite + Fig. 4 Q10 vertex complexity, ~1 min)
/local/storage/liang/.anaconda3/envs/spatialbench/bin/python -u \
    paper_eval/single_node/run_sec62_duckdb_diagnostics.py \
    --data-dir /local/storage/liang/sf10 \
    --output /tmp/repro_sec62.json

# 4. Section 6.5 SF=10 Distribution Sensitivity (Figs. 8a & 9a, ~25 min)
/local/storage/liang/.anaconda3/envs/spatialbench/bin/python -u \
    paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_phase1_sf10.py
```

### B. Distributed Cluster Suite on AWS EC2 (ENV 2, `SF=100`, 1–64 Nodes)
Run from the coordinator/controller host with AWS credentials configured (`us-east-2`):
```bash
# Table 4 (64N) & Fig. 6 Strong Scaling (Sedona, ClickHouse, Trino, GeoMesa, AsterixDB)
python3 paper_eval/cluster/orchestrators/run_all_aws_5run.py
python3 paper_eval/cluster/orchestrators/run_trino_geomesa_canonical_5run_aws.py
python3 paper_eval/cluster/orchestrators/run_asterixdb_def_opt_aws.py
python3 paper_eval/cluster/orchestrators/run_asterixdb_scale_aws.py
python3 paper_eval/cluster/orchestrators/run_clickhouse_rowcount_aws.py

# Fig. 7 Weak Scaling (1..64N, SF=6.25/node up to SF=400 / 2.4B rows)
python3 paper_eval/advanced_thrusts/thrust1_weak_scaling/orchestrate_weak_scalability.py

# Figs. 8b & 9b SF=100 Distribution Sensitivity
python3 paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_phase2_sf100_aws.py
python3 paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_asterixdb_dist_aws.py
python3 paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_trino_dist_q6_aws.py
python3 paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_sedona_diagonal_q6_1800s_aws.py
```

### C. Scale-Up HPC Run on OSC Cardinal (ENV 3, `SF=100`, Table 5)
```bash
sbatch paper_eval/single_node/slurm_sedonadb_sf100_hugemem.sh
```

### D. Regenerate All Paper Figures from `paper_eval/results_final/`
```bash
mkdir -p /tmp/repro_figures
python3 paper_eval/visualization/paper_scripts/summarize_and_plot.py \
    --results-dir paper_eval/results_final --output-dir /tmp/repro_figures --sf 10 --mode optimized
python3 paper_eval/visualization/paper_scripts/summarize_and_plot.py \
    --results-dir paper_eval/results_final --output-dir /tmp/repro_figures --sf 100 --mode optimized
python3 paper_eval/visualization/paper_scripts/plot_peak_memory.py
python3 paper_eval/visualization/paper_scripts/plot_duckdb_q10.py
python3 paper_eval/visualization/paper_scripts/plot_strong_scalability.py
python3 paper_eval/visualization/paper_scripts/plot_weak_scalability.py
python3 paper_eval/visualization/paper_scripts/plot_distribution_sensitivity.py
```

---

## 5. Self-Contained Artifact Bundle (`spatialbench_vldb2027_results.zip`)
The repository root includes `spatialbench_vldb2027_results.zip` containing:
- `REPRODUCIBILITY.md` (this guide)
- `results_final/` — All canonical 5-run JSONs behind Tables 3–5 and Figures 2–9
- `paper_scripts/` — All publication plotting scripts
