#!/usr/bin/env bash
# Runner script for Memory Consumption and Disk Spilling Profiling on Workstation DL190
# Usage: ./run_memory_benchmarks.sh [--sf 10] [--engines sedonadb,duckdb,polaris,clickhouse,postgis,geopandas] [--queries q1,q2] [--mode optimized]

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCHMARK_DIR="$(cd "$SCRIPT_DIR/../../benchmark" && pwd)"
source "$SCRIPT_DIR/config.env"

SF="10"
ENGINES="${DEFAULT_ENGINES:-sedonadb,duckdb,polaris,clickhouse,postgis,geopandas}"
QUERIES="${DEFAULT_QUERIES:-q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12}"
TIMEOUT="1800"
MODE="optimized"
SCRATCH_DIR="/local/storage/liang/scratch_bench"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --sf)
            SF="$2"
            shift 2
            ;;
        --engines)
            ENGINES="$2"
            shift 2
            ;;
        --queries)
            QUERIES="$2"
            shift 2
            ;;
        --timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        --mode)
            MODE="$2"
            shift 2
            ;;
        --scratch)
            SCRATCH_DIR="$2"
            shift 2
            ;;
        *)
            echo "Unknown argument: $1"
            echo "Usage: $0 [--sf 10] [--engines list] [--queries list] [--timeout sec] [--mode optimized] [--scratch dir]"
            exit 1
            ;;
    esac
done

if [ "$SF" == "10" ]; then
    if [ -d "/local/storage/liang/sf10" ]; then
        DATA_DIR="/local/storage/liang/sf10"
    elif [ -d "$SCRIPT_DIR/$DATA_DIR_SF10" ]; then
        DATA_DIR="$SCRIPT_DIR/$DATA_DIR_SF10"
    else
        DATA_DIR="$SCRIPT_DIR/benchmark-data-sf10"
    fi
else
    DATA_DIR="$SCRIPT_DIR/benchmark-data-sf$SF"
fi

RESULTS_DIR="$SCRIPT_DIR/../results"
LOGS_DIR="$SCRIPT_DIR/../logs"
mkdir -p "$RESULTS_DIR"
mkdir -p "$LOGS_DIR"
mkdir -p "$SCRATCH_DIR"

TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
LOG_FILE="$LOGS_DIR/memory_benchmark_sf${SF}_${MODE}_${TIMESTAMP}.log"

echo "==========================================================" | tee -a "$LOG_FILE"
echo " Starting SpatialBench Memory & Disk Spilling Benchmark"    | tee -a "$LOG_FILE"
echo " Scale Factor : SF$SF"                                      | tee -a "$LOG_FILE"
echo " Engines      : $ENGINES"                                   | tee -a "$LOG_FILE"
echo " Queries      : $QUERIES"                                   | tee -a "$LOG_FILE"
echo " Timeout      : ${TIMEOUT}s"                                | tee -a "$LOG_FILE"
echo " Mode         : $MODE"                                      | tee -a "$LOG_FILE"
echo " Data Dir     : $DATA_DIR"                                  | tee -a "$LOG_FILE"
echo " Scratch Dir  : $SCRATCH_DIR"                               | tee -a "$LOG_FILE"
echo " Log File     : $LOG_FILE"                                  | tee -a "$LOG_FILE"
echo "==========================================================" | tee -a "$LOG_FILE"

$PYTHON_EXEC "$SCRIPT_DIR/measure_memory.py" \
    --engines "$ENGINES" \
    --queries "$QUERIES" \
    --scale-factor "$SF" \
    --data-dir "$DATA_DIR" \
    --mode "$MODE" \
    --timeout "$TIMEOUT" \
    --python-bin "$PYTHON_EXEC" \
    --benchmark-script "$BENCHMARK_DIR/run_benchmark.py" \
    --output-dir "$RESULTS_DIR" \
    --scratch-dir "$SCRATCH_DIR" 2>&1 | tee -a "$LOG_FILE"

echo "" | tee -a "$LOG_FILE"
echo "[INFO] Memory benchmark completed. Output saved in $RESULTS_DIR" | tee -a "$LOG_FILE"
