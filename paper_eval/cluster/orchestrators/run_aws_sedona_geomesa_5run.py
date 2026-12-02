#!/usr/bin/env python3
"""Queued follow-up on DL190: waits for PID 3082374 (Trino/ClickHouse/AsterixDB) to finish,
then runs Sedona & GeoMesa 5-run stages with /opt/sedona-venv/bin/python3, and guarantees AWS shutdown.
"""
import os
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_all_aws_5run as M

WAIT_PID = 3082374
VENV_PY = "/opt/sedona-venv/bin/python3"
SPARK_ENV = "export SPARK_HOME=/opt/spark; export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64; export PYSPARK_PYTHON=/opt/sedona-venv/bin/python3; export PYSPARK_DRIVER_PYTHON=/opt/sedona-venv/bin/python3; "


def pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def stage_sedona_fixed():
    jars = "/opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar"
    M.rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    for setting in ["default", "optimized"]:
        M.rsh(
            f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_sedona_cluster.py --sf 100 --setting {setting} "
            f"--warmup 1 --runs 5 --timeout 1800 --jars {jars} "
            f"--output /home/ubuntu/results_5run/sedona_cluster_sf100_{setting}.json"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        M.rsh(
            f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_sedona_scalability.py --nodes {n} "
            f"--queries q1,q3,q4,q5,q7 --warmup 1 --runs 5 --timeout 900 --jars {jars} "
            f"--output-dir /home/ubuntu/results_5run"
        )
    M.rsh(f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/remote_weak_scaling.py --engine sedona --nodes 1,2,4,8,16,32,64 --warmup 1 --runs 5 --timeout 900")
    M.rsh("cp -f /home/ubuntu/results/weak_scalability_sedona_64n.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    M.rsh(f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/remote_dist_sens_sf100.py")
    M.rsh("cp -f /home/ubuntu/results/distribution_sensitivity_sf100_cluster.json /home/ubuntu/results_5run/sedona_dist_sens_sf100.json 2>/dev/null || true")
    M.rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def stage_geomesa_fixed():
    M.rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    for setting in ["default", "optimized"]:
        M.rsh(
            f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_geomesa_cluster.py --scale-factor 100 --setting {setting} "
            f"--warmup 1 --iterations 5 --timeout 1800 --output-dir /home/ubuntu/results_5run"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        M.rsh(
            f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_geomesa_scalability.py --nodes {n} "
            f"--queries q1,q3,q7 --warmup 1 --runs 5 --timeout 900 --output-dir /home/ubuntu/results_5run"
        )
    M.rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def main():
    M.log(f"[QUEUE] Waiting for primary AWS orchestrator PID {WAIT_PID} to finish...")
    while pid_alive(WAIT_PID):
        time.sleep(60)
    M.log(f"[QUEUE] Primary AWS orchestrator PID {WAIT_PID} finished. Starting Sedona & GeoMesa 5-run pass...")
    time.sleep(15)

    master_id, all_ids = M.get_all_instance_ids()

    def _sig_handler(signum, frame):
        M.log(f"[SIGNAL] Caught {signum}; shutting down AWS...")
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    try:
        M.start_aws_cluster(master_id, all_ids)
        M.upload_updated_scripts()
        M.run_stage("hdfs_sg", M.stage_hdfs)
        M.run_stage("sedona_fixed", stage_sedona_fixed)
        M.run_stage("geomesa_fixed", stage_geomesa_fixed)
    finally:
        M.sync_results_from_master()
        M.stop_and_verify_aws_cluster(all_ids)
        M.log("SEDONA + GEOMESA 5-RUN PASS COMPLETE AND AWS SHUT DOWN.")


if __name__ == "__main__":
    main()
