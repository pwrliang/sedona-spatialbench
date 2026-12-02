#!/usr/bin/env python3
"""Detached AWS top-off pass on DL190 for the 2 remaining Sedona 5-run files:
1. sedona_cluster_sf100_optimized.json (Q1-Q9, Q12 first with incremental save, then Q10, Q11)
2. sedona_dist_sens_sf100.json (Q6 & Q2 across all 5 distributions, 1 warmup + 5 runs)
GUARANTEED AWS SHUTDOWN in try ... finally + SIGTERM/SIGINT handlers.
"""
import signal
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_all_aws_5run as M

VENV_PY = "/opt/sedona-venv/bin/python3"
SEDONA_JARS = "/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar"
SPARK_ENV = (
    "export SPARK_HOME=/opt/spark; "
    "export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64; "
    "export PYSPARK_PYTHON=/opt/sedona-venv/bin/python3; "
    "export PYSPARK_DRIVER_PYTHON=/opt/sedona-venv/bin/python3; "
)


def stage_sedona_topoff():
    subprocess.run(
        ["scp", "-q",
         str(M.RUNNERS_DIR / "run_sedona_cluster.py"),
         str(M.RUNNERS_DIR / "remote_sedona_dist_5run.py"),
         "sedona-master:/home/ubuntu/"],
        check=True,
    )
    M.rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    # 1. Run Q1-Q9 and Q12 first (all 10 passing queries, saved incrementally)
    M.rsh(
        f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_sedona_cluster.py --sf 100 --setting optimized "
        f"--queries q1,q2,q3,q4,q5,q6,q7,q8,q9,q12 --warmup 1 --runs 5 --timeout 1800 --jars {SEDONA_JARS} "
        f"--output /home/ubuntu/results_5run/sedona_cluster_sf100_optimized.json"
    )
    M.sync_results_from_master()
    # 2. Run Q10 and Q11 in separate file so driver OOM cannot touch Q1-Q9/Q12
    M.rsh(
        f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_sedona_cluster.py --sf 100 --setting optimized "
        f"--queries q10,q11 --warmup 1 --runs 5 --timeout 1800 --jars {SEDONA_JARS} "
        f"--output /home/ubuntu/results_5run/sedona_cluster_sf100_optimized_q10_q11.json"
    )
    # 3. Run Sedona SF=100 Distribution Sensitivity (Q6 & Q2 across all 5 distributions)
    M.rsh(f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/remote_sedona_dist_5run.py")
    M.rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def main():
    master_id, all_ids = M.get_all_instance_ids()

    def _sig_handler(signum, frame):
        M.log(f"[SIGNAL] Caught {signum}; shutting down AWS...")
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    try:
        M.start_aws_cluster(master_id, all_ids)
        M.run_stage("hdfs_topoff", M.stage_hdfs)
        M.run_stage("sedona_topoff", stage_sedona_topoff)
    finally:
        M.sync_results_from_master()
        M.stop_and_verify_aws_cluster(all_ids)
        M.log("SEDONA TOP-OFF COMPLETE AND AWS SHUT DOWN.")


if __name__ == "__main__":
    main()
