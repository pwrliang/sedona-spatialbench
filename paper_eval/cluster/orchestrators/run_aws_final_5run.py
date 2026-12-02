#!/usr/bin/env python3
"""Final detached AWS 5-run pass on DL190:
1. Apache Sedona 1.9.1 (64N default/optimized, Strong 64..1N, Weak 1..64N, Dist Sens SF100 Q6 & Q2)
2. GeoMesa 5.4.0 via spark-submit --jars (64N default/optimized, Strong 64..1N Q1,Q3,Q7)
3. AsterixDB 0.9.10-SNAPSHOT 2N retry (Strong 2N Q7 + Weak 2N Q1,Q3,Q4,Q5,Q6,Q7)
GUARANTEED AWS SHUTDOWN in try ... finally + SIGTERM/SIGINT handlers.
"""
import json
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_all_aws_5run as M

VENV_PY = "/opt/sedona-venv/bin/python3"
SEDONA_JARS = "/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar"
GEOMESA_JAR = "/home/ubuntu/geomesa/geomesa-fs_2.12-5.4.0/dist/spark/geomesa-fs-spark-runtime_2.12-5.4.0.jar"
SPARK_ENV = (
    "export SPARK_HOME=/opt/spark; "
    "export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64; "
    "export PYSPARK_PYTHON=/opt/sedona-venv/bin/python3; "
    "export PYSPARK_DRIVER_PYTHON=/opt/sedona-venv/bin/python3; "
)


def stage_sedona():
    M.rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    for setting in ["default", "optimized"]:
        M.rsh(
            f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_sedona_cluster.py --sf 100 --setting {setting} "
            f"--warmup 1 --runs 5 --timeout 1800 --jars {SEDONA_JARS} "
            f"--output /home/ubuntu/results_5run/sedona_cluster_sf100_{setting}.json"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        M.rsh(
            f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/run_sedona_scalability.py --nodes {n} "
            f"--queries q1,q3,q4,q5,q7 --warmup 1 --runs 5 --timeout 900 --jars {SEDONA_JARS} "
            f"--output-dir /home/ubuntu/results_5run"
        )
    M.rsh(
        f"{SPARK_ENV} {VENV_PY} -u /home/ubuntu/remote_weak_scaling.py "
        f"--engine sedona --nodes 1,2,4,8,16,32,64 --warmup 1 --runs 5 --timeout 900"
    )
    M.rsh("cp -f /home/ubuntu/results/weak_scalability_sedona_64n.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    # Run ONLY Sedona distribution sensitivity (Q6 & Q2 across all 5 distributions, 1 warmup + 5 runs)
    M.rsh(
        f"""{SPARK_ENV} {VENV_PY} -u -c "
import json, sys
sys.path.insert(0, '/home/ubuntu')
import remote_dist_sens_sf100 as D
D.QUERIES = {{k: v for k, v in D.QUERIES.items() if k in ('q6', 'q2')}}
D.NEW_DISTRIBUTIONS = ['uniform', 'normal', 'diagonal', 'sierpinski']
summary = {{'distributions': {{d: {{'engines': {{}}}} for d in ['uniform', 'normal', 'diagonal', 'sierpinski', 'hierarchicalthomas']}}}}
D.run_sedona_all(summary)
with open('/home/ubuntu/results_5run/sedona_dist_sens_sf100.json', 'w') as f:
    json.dump(summary, f, indent=2)
print('[OK] Saved sedona_dist_sens_sf100.json')
" """
    )
    M.rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def stage_geomesa():
    M.rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    for setting in ["default", "optimized"]:
        M.rsh(
            f"{SPARK_ENV} /opt/spark/bin/spark-submit --master spark://master:7077 "
            f"--jars {GEOMESA_JAR} --driver-memory 16g --executor-memory 26g --executor-cores 8 "
            f"/home/ubuntu/run_geomesa_cluster.py --scale-factor 100 --setting {setting} "
            f"--warmup 1 --iterations 5 --timeout 1800 --output-dir /home/ubuntu/results_5run"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        M.rsh(
            f"{SPARK_ENV} /opt/spark/bin/spark-submit --master spark://master:7077 "
            f"--jars {GEOMESA_JAR} --driver-memory 16g --executor-memory 26g --executor-cores 8 "
            f"--total-executor-cores {n * 8} "
            f"/home/ubuntu/run_geomesa_scalability.py --nodes {n} "
            f"--queries q1,q3,q7 --warmup 1 --runs 5 --timeout 900 --output-dir /home/ubuntu/results_5run"
        )
    M.rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def stage_asterixdb_2n_retry():
    M.rsh(
        """python3 -u -c "
import json, sys
sys.path.insert(0, '/home/ubuntu')
import remote_asterixdb_scale as A
workers = A.get_workers()
assert A.start_cluster(2, workers), 'Failed to start 2N AsterixDB'
out = {'strong_2n': {}, 'weak_2n': {}}
out['strong_2n']['q7'] = A.exec_q_repeated(A.QUERIES['q7'], timeout_s=600, warmup=1, runs=5)
assert A.register_trip_path('/data/weak_scaling/nodes_2'), 'Failed to register weak 2N'
for q in A.WEAK_Q:
    out['weak_2n'][q] = A.exec_q_repeated(A.QUERIES[q], timeout_s=450, warmup=1, runs=5)
with open('/home/ubuntu/results_5run/asterixdb_2n_retry.json', 'w') as f:
    json.dump(out, f, indent=2)
print('[OK] Saved asterixdb_2n_retry.json')
" && curl -s -X POST http://master:19002/admin/shutdown?all=true >/dev/null 2>&1 || true"""
    )


def main():
    master_id, all_ids = M.get_all_instance_ids()

    def _sig_handler(signum, frame):
        M.log(f"[SIGNAL] Caught {signum}; shutting down AWS...")
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    try:
        M.start_aws_cluster(master_id, all_ids)
        M.upload_updated_scripts()
        M.run_stage("hdfs_final", M.stage_hdfs)
        M.run_stage("sedona_final", stage_sedona)
        M.run_stage("geomesa_final", stage_geomesa)
        M.run_stage("asterixdb_2n_retry", stage_asterixdb_2n_retry)
    finally:
        M.sync_results_from_master()
        M.stop_and_verify_aws_cluster(all_ids)
        M.log("FINAL AWS 5-RUN PASS COMPLETE AND CLUSTER SHUT DOWN.")


if __name__ == "__main__":
    main()
