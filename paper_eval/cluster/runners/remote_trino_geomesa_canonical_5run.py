#!/usr/bin/env python3
"""Remote runner on AWS sedona-master:
1. Trino 484 (64N, canonical Q1, Q3, Q4, Q5, Q7, Q8, Q9, 1 warmup + 5 runs)
2. GeoMesa 5.4.0 (64N, canonical Q1, Q3, Q7, 1 warmup + 5 runs via spark-submit)
"""
import concurrent.futures
import json
import os
import statistics
import subprocess
import sys
import time

sys.path.insert(0, "/home/ubuntu")
from canonical_queries import TRINO_QUERIES

OUT_FILE = "/home/ubuntu/results_5run/trino_geomesa_canonical_5run.json"
os.makedirs("/home/ubuntu/results_5run", exist_ok=True)


def get_workers():
    with open("/opt/spark/conf/workers") as f:
        return [l.strip() for l in f if l.strip() and not l.startswith("#")]


def ensure_hdfs():
    print("[HDFS] Starting HDFS...", flush=True)
    subprocess.run(["/opt/hadoop/sbin/start-dfs.sh"], check=False)
    for _ in range(45):
        p = subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "get"], capture_output=True, text=True)
        if "OFF" in p.stdout:
            print("[HDFS] Safe mode OFF.", flush=True)
            return
        time.sleep(3)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "leave"], check=False)


def start_trino(workers):
    print("[Trino] Starting coordinator + 64 workers...", flush=True)
    subprocess.run("export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart 2>/dev/null || true", shell=True)

    def _st(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_st, workers))

    for _ in range(60):
        p = subprocess.run(
            ["/home/ubuntu/trino/trino", "--server", "http://127.0.0.1:8085", "--output-format", "TSV",
             "--execute", "SELECT count(*) FROM system.runtime.nodes WHERE state='active' AND NOT coordinator"],
            capture_output=True, text=True,
        )
        if p.returncode == 0 and p.stdout.strip().isdigit() and int(p.stdout.strip()) == len(workers):
            print(f"[Trino] Ready with {len(workers)}/{len(workers)} active workers.", flush=True)
            time.sleep(2)
            return
        time.sleep(3)
    print("[Trino] Proceeding after wait.", flush=True)


def stop_trino(workers):
    print("[Trino] Stopping cluster...", flush=True)
    subprocess.run("export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop 2>/dev/null || true", shell=True)

    def _sp(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_sp, workers))
    time.sleep(5)


def exec_trino_once(sql, timeout_s=600):
    prefix = (
        "SET SESSION join_distribution_type = 'AUTOMATIC';\n"
        "SET SESSION max_hash_partition_count = 128;\n"
        "SET SESSION min_hash_partition_count = 16;\n"
        "SET SESSION task_concurrency = 8;\n"
    )
    full_sql = prefix + sql.strip().rstrip(";") + ";"
    t0 = time.perf_counter()
    p = subprocess.run(
        ["/home/ubuntu/trino/trino", "--server", "http://127.0.0.1:8085", "--output-format", "TSV"],
        input=full_sql, capture_output=True, text=True, timeout=timeout_s,
    )
    dt = round(time.perf_counter() - t0, 4)
    if p.returncode != 0:
        return {"status": "FAILED", "time_seconds": None, "error": (p.stderr or p.stdout)[-300:]}
    lines = [l for l in p.stdout.splitlines() if l.strip()]
    return {"status": "SUCCESS", "time_seconds": dt, "row_count": len(lines)}


def main():
    workers = get_workers()
    ensure_hdfs()
    out = {"trino": {}, "geomesa": {}}

    # 1. Trino canonical Q1, Q3, Q4, Q5, Q7, Q8, Q9
    start_trino(workers)
    for q in ["q1", "q3", "q4", "q5", "q7", "q8", "q9"]:
        print(f"[Trino 64N Canonical] Running {q.upper()} (1 warmup + 5 runs)...", flush=True)
        w = exec_trino_once(TRINO_QUERIES[q], timeout_s=600)
        if w["status"] != "SUCCESS":
            out["trino"][q] = w
            print(f"  -> {q.upper()} FAILED: {w}", flush=True)
            continue
        warmup_t = w["time_seconds"]
        run_times = []
        last_rows = w["row_count"]
        for i in range(5):
            r = exec_trino_once(TRINO_QUERIES[q], timeout_s=600)
            if r["status"] != "SUCCESS":
                out["trino"][q] = r
                break
            run_times.append(r["time_seconds"])
            last_rows = r["row_count"]
        if len(run_times) == 5:
            mean_t = round(sum(run_times) / 5.0, 4)
            std_t = round(statistics.stdev(run_times), 4)
            out["trino"][q] = {
                "status": "SUCCESS", "time_seconds": mean_t, "warmup_time": warmup_t,
                "run_times": run_times, "std_dev": std_t, "min": min(run_times),
                "max": max(run_times), "row_count": last_rows,
            }
            print(f"  -> Trino {q.upper()}: {mean_t:.3f}s ± {std_t:.3f}s ({last_rows} rows)", flush=True)
        with open(OUT_FILE, "w") as f:
            json.dump(out, f, indent=2)
    stop_trino(workers)

    # 2. GeoMesa canonical Q1, Q3, Q7 via spark-submit
    print("[GeoMesa] Starting Spark cluster...", flush=True)
    subprocess.run("/opt/spark/sbin/start-all.sh && sleep 8", shell=True, check=False)
    gm_jar = "/home/ubuntu/geomesa/geomesa-fs_2.12-5.4.0/dist/spark/geomesa-fs-spark-runtime_2.12-5.4.0.jar"
    cmd = (
        "export SPARK_HOME=/opt/spark; export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64; "
        "export PYSPARK_PYTHON=/opt/sedona-venv/bin/python3; export PYSPARK_DRIVER_PYTHON=/opt/sedona-venv/bin/python3; "
        f"/opt/spark/bin/spark-submit --master spark://master:7077 --jars {gm_jar} "
        "--driver-memory 16g --executor-memory 26g --executor-cores 8 "
        "/home/ubuntu/geomesa_canonical_5run_sub.py"
    )
    subprocess.run(cmd, shell=True, check=False)
    subprocess.run("/opt/spark/sbin/stop-all.sh && sleep 5", shell=True, check=False)

    if os.path.exists("/home/ubuntu/results_5run/geomesa_canonical_5run.json"):
        with open("/home/ubuntu/results_5run/geomesa_canonical_5run.json") as f:
            out["geomesa"] = json.load(f)
    with open(OUT_FILE, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[DONE] Saved {OUT_FILE}", flush=True)


if __name__ == "__main__":
    main()
