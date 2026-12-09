# WherobotsDB Evaluation Guide (Additional Distributed Engine)

This repo (`sedona-spatialbench`) contains all SQL queries, data-generation configs, and cluster runners used for our distributed evaluation. Because **WherobotsDB** uses the same Spatial SQL grammar as Apache Sedona, you can reuse the existing Sedona scripts, point them at your WherobotsDB cluster / runtime, and save the JSON outputs to include **WherobotsDB as an additional distributed engine** in the paper.

---

## 0. Quick Setup (Fresh Clone)

```bash
# 1. Clone the evaluation branch
git clone -b vldb2027-eval https://github.com/pwrliang/sedona-spatialbench.git
cd sedona-spatialbench

# 2. Build spatialbench-cli (needed for weak-scaling SF=400 & synthetic distributions)
cargo build --release   # produces target/release/spatialbench-cli

# 3. Standard SF=100 Parquet dataset (or generate via spatialbench-cli --scale-factor 100)
#    https://huggingface.co/datasets/apache-sedona/spatialbench (v0.1.0)
```
Install Python 3 + your WherobotsDB / PySpark client SDK (`pip install pyspark` or WherobotsDB runtime).

---

## 1. Experiments to Run
Run **WherobotsDB** across all 4 distributed experiments (reusing the existing Apache Sedona runner scripts):

| Exp | Paper Artifact | Existing Sedona Script in This Repo | Queries & Scale | Output File(s) to Return |
|---|---|---|---|---|
| **1** | **Table 4, Fig. 5, Table 5, Sec. 6.3.3–6.3.4** | `paper_eval/cluster/runners/run_sedona_cluster.py` | `Q1–Q12`, 64 workers, `SF=100` (`default` + `optimized`) | `wherobotsdb_cluster_sf100_{default,optimized}.json` |
| **2** | **Fig. 6** (Strong Scaling) | `paper_eval/cluster/runners/run_sedona_scalability.py` | `Q1, Q3, Q4, Q5, Q7`, `1,2,4,8,16,32,64` workers, `SF=100` | `wherobotsdb_cluster_sf100_nodes_{1,2,4,8,16,32,64}.json` |
| **3** | **Fig. 7** (Weak Scaling) | `paper_eval/advanced_thrusts/thrust1_weak_scaling/remote_weak_scaling.py` | `Q1, Q3, Q4, Q5, Q6, Q7`, `1..64` workers, `SF=6.25/worker` (`Trip`) + `SF=100` (dims) | `weak_scalability_wherobotsdb_64n.json` |
| **4** | **Figs. 8(b) & 9(b)** (Dist. Sensitivity) | `paper_eval/cluster/runners/remote_sedona_dist_5run.py` | `Q2, Q6`, 64 workers, `SF=100` across 5 distributions (`uniform`, `normal`, `diagonal`, `sierpinski`, `hierarchicalthomas`) | `wherobotsdb_dist_sens_sf100.json` |

---

## 2. How to Adapt the Repo Scripts for WherobotsDB

1. **Swap the Spark/Sedona session & paths:** In each runner above, replace `SedonaContext.create(...)` with your WherobotsDB session/runtime connection (keeping raw Parquet views registered as `trip`, `zone`, `building`, `customer`, `driver`, `vehicle`). Note that `remote_weak_scaling.py` and `remote_sedona_dist_5run.py` contain hardcoded `/home/ubuntu`, `spark://master:7077`, and `hdfs://master:9000/data/...` paths from our AWS setup — replace those with your local repo path and S3/HDFS URI.
2. **Reuse the exact queries verbatim:** All 12 SQL queries (`Q1–Q12`) are already defined in `paper_eval/cluster/runners/run_sedona_cluster.py` (`QUERIES`) and `paper_eval/cluster/runners/canonical_queries.py`. Do not modify query semantics.
3. **Reuse data generation:**
   - Standard `SF=100` Parquet: Hugging Face `apache-sedona/spatialbench` (`v0.1.0`) or `spatialbench-cli --scale-factor 100 --format parquet`.
   - Weak scaling (`SF=400`, 64 parts) & 4 synthetic distribution YAML configs (`uniform`, `normal`, `diagonal`, `sierpinski`): already embedded in `paper_eval/advanced_thrusts/thrust1_weak_scaling/remote_weak_scaling.py` and `paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/remote_dist_sens_sf100.py`.

---

## 3. Example Commands (After Swapping Session to WherobotsDB)

> **Note:** Always pass `--timeout 1800` explicitly (some legacy scripts default to `600` or `900`).

```bash
# Exp 1a & 1b — 64-Node SF=100 (Table 4, Fig. 5, Table 5, Sec. 6.3.3–6.3.4)
python3 paper_eval/cluster/runners/run_sedona_cluster.py \
    --data-dir <s3_or_hdfs>/sf100 --sf 100 --queries all \
    --warmup 1 --runs 5 --timeout 1800 --setting optimized \
    --executor-cores 8 --executor-memory 26g --driver-memory 16g \
    --output ./wherobotsdb_cluster_sf100_optimized.json

python3 paper_eval/cluster/runners/run_sedona_cluster.py \
    --data-dir <s3_or_hdfs>/sf100 --sf 100 --queries all \
    --warmup 1 --runs 5 --timeout 1800 --setting default \
    --output ./wherobotsdb_cluster_sf100_default.json

# Exp 2 — Strong Scaling (Fig. 6, repeat for N in 1 2 4 8 16 32 64)
for N in 1 2 4 8 16 32 64; do
  python3 paper_eval/cluster/runners/run_sedona_scalability.py \
      --nodes $N --data-dir <s3_or_hdfs>/sf100 --queries q1,q3,q4,q5,q7 \
      --warmup 1 --runs 5 --timeout 1800 \
      --executor-cores 8 --executor-memory 26g \
      --output-dir ./wherobotsdb_strong_scaling
done

# Exp 3 — Weak Scaling (Fig. 7, 1..64 workers, SF=6.25/worker up to SF=400)
python3 paper_eval/advanced_thrusts/thrust1_weak_scaling/remote_weak_scaling.py \
    --engine sedona --nodes 1,2,4,8,16,32,64 \
    --warmup 1 --runs 5 --timeout 1800

# Exp 4 — Distribution Sensitivity (Figs. 8b & 9b, 64 workers, Q2 & Q6 across 5 distributions)
# Update DISTS paths and OUT_FILE at the top of remote_sedona_dist_5run.py (TIMEOUT=1800), then:
python3 paper_eval/cluster/runners/remote_sedona_dist_5run.py
```

---

## 4. Protocol & Hardware Parity Checklist

- **Hardware parity:** 1 coordinator + up to 64 workers equivalent to AWS `m7i.2xlarge` (8 vCPUs, 32 GB RAM/worker; 512 vCPUs / 2,048 GB RAM at 64N) over standard Parquet (no pre-built spatial indexes or pre-computed results).
- **Runs & stats:** **1 untimed warmup run** (`warmup_time`) + **5 timed runs** (`run_times`, `mean`, sample `std_dev`). Full result materialization (`collect()`) required.
- **Timeout:** **1,800s (30 min)** per query across all experiments. Abort a query on first timeout/OOM and record `status: "TLE"` or `"FAILED"`.
- **Row-count verification (`SF=100` H-Thomas):** Check completed queries against `paper_eval/results_final/equiv_audit_all.json` (notably `Q2` scalar = `53348`, `Q3` = `84` rows, `Q4` = `614` rows, `Q6` = `19` rows).

---

## 5. What to Return

Keep the exact JSON output formats produced by the Sedona runners above (reference examples are in `paper_eval/results_final/sedona_cluster_sf100_optimized.json`, `weak_scalability_sedona_64n.json`, and `sedona_dist_sens_sf100.json`), plus a short `wherobotsdb_metadata.json` noting:
- WherobotsDB version & Spark version
- Worker instance type / cluster size / storage backend
- Exact `default` vs. `optimized` configuration settings
