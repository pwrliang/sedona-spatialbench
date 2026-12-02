#!/bin/bash
#SBATCH --job-name=sedonadb_sf100_hugemem
#SBATCH --account=PAS0350
#SBATCH --partition=hugemem
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=96
#SBATCH --time=06:00:00
#SBATCH --output=/fs/ess/PAS0350/geng/sedona-spatialbench/paper_eval/logs/sedonadb_sf100_hugemem_%j.out

set -eo pipefail

echo "=========================================================="
echo " SedonaDB SF=100 Single-Node HPC Benchmark (Cardinal Hugemem)"
echo " Hostname : $(hostname)"
echo " Date     : $(date)"
echo " CPUs     : $(nproc) (Slurm allocated: ${SLURM_CPUS_PER_TASK:-96})"
echo " Memory   : $(free -h | grep Mem | awk '{print $2}')"
echo "=========================================================="
lscpu | grep -E 'Model name|Socket|Thread|NUMA|CPU\(s\):' || true
free -h

source /users/PAS0350/geng161/miniconda3/etc/profile.d/conda.sh
conda activate sedona-cardinal
export LD_LIBRARY_PATH=/fs/ess/PAS0350/geng/conda_envs/sedona-cardinal/lib:${LD_LIBRARY_PATH:-}
export PYTHONPATH=/fs/ess/PAS0350/geng/sedona-spatialbench/paper_eval/single_node:${PYTHONPATH:-}

export OMP_NUM_THREADS=96
export RAYON_NUM_THREADS=96
export SEDONA_MAX_THREADS=96
export DATAFUSION_EXECUTION_TARGET_PARTITIONS=96

cd /fs/ess/PAS0350/geng/sedona-spatialbench/paper_eval/single_node

python -u run_benchmark.py \
    --data-dir /fs/ess/PAS0350/geng/data/sf100 \
    --engines sedonadb \
    --queries q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12 \
    --warmup 1 \
    --runs 5 \
    --timeout 1800 \
    --scale-factor 100 \
    --mode optimized \
    --output /fs/ess/PAS0350/geng/sedona-spatialbench/paper_eval/results/sedonadb_sf100_cardinal_hugemem.json

echo "=========================================================="
echo " Completed at: $(date)"
echo "=========================================================="
