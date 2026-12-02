#!/usr/bin/env bash
set -uo pipefail
source /home/geng.161/sedona-spatialbench/paper_eval/single_node/config.env

OUT_DIR="/home/geng.161/sedona-spatialbench/paper_eval/results_5run/dl190"
LOG_DIR="/home/geng.161/sedona-spatialbench/paper_eval/logs/5run"
mkdir -p "$OUT_DIR" "$LOG_DIR"

echo "=== [DL190 5-RUN] Started at $(date) ==="

# Ensure PostgreSQL/PostGIS is running on port 5433 if data dir exists
if [ -d "${POSTGIS_DIR:-/local/scratch/liang/postgis_db}" ]; then
    if ! pg_isready -h 127.0.0.1 -p "${POSTGIS_PORT:-5433}" >/dev/null 2>&1; then
        echo "[PostGIS] Starting PostgreSQL at ${POSTGIS_DIR} on port ${POSTGIS_PORT:-5433}..."
        PG_CTL=$(which pg_ctl 2>/dev/null || echo "/local/storage/liang/.anaconda3/envs/spatialbench/bin/pg_ctl")
        "$PG_CTL" -D "${POSTGIS_DIR}" -l "$LOG_DIR/postgres.log" -o "-p ${POSTGIS_PORT:-5433}" start || true
        sleep 3
    fi
fi

ENGINES=(sedonadb duckdb spatial_polars geopandas clickhouse postgis postgis_noindex)

for mode in default optimized; do
    if [ "$mode" == "optimized" ]; then
        export OMP_NUM_THREADS=24
        export POLARS_MAX_THREADS=24
        export DUCKDB_THREADS=24
        export SEDONA_MAX_THREADS=24
    else
        unset OMP_NUM_THREADS POLARS_MAX_THREADS DUCKDB_THREADS SEDONA_MAX_THREADS || true
    fi

    for eng in "${ENGINES[@]}"; do
        echo ">>> [DL190] Running $eng SF=10 mode=$mode (1 warmup + 5 runs) at $(date) <<<"
        "$PYTHON_EXEC" /home/geng.161/sedona-spatialbench/benchmark/run_benchmark.py \
            --data-dir /local/storage/liang/sf10 \
            --engines "$eng" \
            --queries q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12 \
            --warmup 1 \
            --runs 5 \
            --timeout 1800 \
            --scale-factor 10 \
            --mode "$mode" \
            --output "$OUT_DIR/${eng}_sf10_${mode}.json" \
            > "$LOG_DIR/dl190_${eng}_sf10_${mode}.log" 2>&1 || echo "[WARN] $eng ($mode) exited non-zero"
    done
done

echo ">>> [DL190] Running SF=10 Distribution Sensitivity (1 warmup + 5 runs) at $(date) <<<"
"$PYTHON_EXEC" -u /home/geng.161/sedona-spatialbench/paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_phase1_sf10.py \
    > "$LOG_DIR/dl190_dist_sf10_phase1.log" 2>&1 || echo "[WARN] run_phase1_sf10.py exited non-zero"
"$PYTHON_EXEC" -u /home/geng.161/sedona-spatialbench/paper_eval/advanced_thrusts/thrust6_distribution_sensitivity/run_phase1_sf10_extend.py \
    > "$LOG_DIR/dl190_dist_sf10_extend.log" 2>&1 || echo "[WARN] run_phase1_sf10_extend.py exited non-zero"
cp -f /home/geng.161/sedona-spatialbench/paper_eval/results/distribution_sensitivity_sf10_single_node.json "$OUT_DIR/" 2>/dev/null || true

echo "=== [DL190 5-RUN] ALL DONE at $(date) ==="
