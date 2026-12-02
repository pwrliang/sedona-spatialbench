#!/usr/bin/env python3
"""Remote runner on AWS sedona-master:
Re-evaluate Trino 484 (64N, optimized session settings) on CANONICAL Q6 and Q2
across all 5 SpatialBench distributions (uniform, normal, diagonal, sierpinski, hierarchicalthomas).
"""
import concurrent.futures
import json
import statistics
import logging
import os
import subprocess
import sys
import time

os.makedirs("/home/ubuntu/logs", exist_ok=True)
os.makedirs("/home/ubuntu/results", exist_ok=True)
LOG_FILE = "/home/ubuntu/logs/trino_dist_q6_canonical.log"
OUT_FILE = "/home/ubuntu/results/trino_dist_q6_canonical.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)

sys.path.insert(0, "/home/ubuntu")
from canonical_queries import TRINO_QUERIES

DISTS = [
    ("uniform", "hive.sf100.trip_dist_uniform", "hdfs://master:9000/data/dist_sens_sf100/uniform/trip"),
    ("normal", "hive.sf100.trip_dist_normal", "hdfs://master:9000/data/dist_sens_sf100/normal/trip"),
    ("diagonal", "hive.sf100.trip_dist_diagonal", "hdfs://master:9000/data/dist_sens_sf100/diagonal/trip"),
    ("sierpinski", "hive.sf100.trip_dist_sierpinski", "hdfs://master:9000/data/dist_sens_sf100/sierpinski/trip"),
    ("hierarchicalthomas", "hive.sf100.trip", None),
]


def get_workers():
    with open("/opt/spark/conf/workers") as f:
        return [l.strip() for l in f if l.strip() and not l.startswith("#")]


def ensure_hdfs():
    logging.info("[HDFS] Starting HDFS...")
    subprocess.run(["/opt/hadoop/sbin/start-dfs.sh"], check=False)
    for _ in range(45):
        p = subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "get"], capture_output=True, text=True)
        if "OFF" in p.stdout:
            logging.info("[HDFS] Safe mode OFF.")
            return
        time.sleep(3)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "leave"], check=False)


def start_trino_64(workers):
    logging.info("[Trino] Starting coordinator + 64 workers...")
    subprocess.run("export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart 2>/dev/null || true", shell=True)

    def _start(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_start, workers))

    for _ in range(60):
        p = subprocess.run(
            ["/home/ubuntu/trino/trino", "--server", "http://127.0.0.1:8085", "--output-format", "TSV",
             "--execute", "SELECT count(*) FROM system.runtime.nodes WHERE state='active' AND NOT coordinator"],
            capture_output=True, text=True
        )
        if p.returncode == 0 and p.stdout.strip().isdigit():
            cnt = int(p.stdout.strip())
            if cnt == len(workers):
                logging.info(f"[Trino] Ready with {cnt}/{len(workers)} active workers.")
                time.sleep(2)
                return
        time.sleep(3)
    logging.warning("[Trino] Proceeding after wait timeout.")


def exec_trino(sql, timeout_s=600, use_session=True):
    prefix = ""
    if use_session:
        prefix = (
            "SET SESSION join_distribution_type = 'AUTOMATIC';\n"
            "SET SESSION max_hash_partition_count = 128;\n"
            "SET SESSION min_hash_partition_count = 16;\n"
            "SET SESSION task_concurrency = 8;\n"
        )
    full_sql = prefix + sql.strip().rstrip(";") + ";"
    t0 = time.perf_counter()
    try:
        p = subprocess.run(
            ["/home/ubuntu/trino/trino", "--server", "http://127.0.0.1:8085", "--output-format", "TSV"],
            input=full_sql, capture_output=True, text=True, timeout=timeout_s
        )
        dt = round(time.perf_counter() - t0, 3)
        if p.returncode == 0:
            lines = [l for l in p.stdout.splitlines() if l.strip()]
            return {"status": "SUCCESS", "time_seconds": dt, "row_count": len(lines),
                    "first_val": lines[0].split("\t")[0] if lines else None}
        return {"status": "FAILED", "time_seconds": None, "error": (p.stderr or p.stdout)[-300:]}
    except subprocess.TimeoutExpired:
        return {"status": "TIMEOUT", "time_seconds": None, "error": f"Timeout after {timeout_s}s"}


def exec_trino_repeated(sql, timeout_s=600, warmup=1, runs=5):
    warmup_time = None
    for _ in range(warmup):
        w = exec_trino(sql, timeout_s=timeout_s)
        if w["status"] != "SUCCESS":
            return w
        warmup_time = w["time_seconds"]
    run_times = []
    last_r = None
    for _ in range(runs):
        r = exec_trino(sql, timeout_s=timeout_s)
        if r["status"] != "SUCCESS":
            r["warmup_time"] = warmup_time
            r["run_times"] = run_times
            return r
        run_times.append(r["time_seconds"])
        last_r = r
    return {
        "status": "SUCCESS",
        "time_seconds": round(sum(run_times) / len(run_times), 4),
        "warmup_time": warmup_time,
        "run_times": run_times,
        "std_dev": round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0,
        "min": min(run_times),
        "max": max(run_times),
        "row_count": last_r.get("row_count"),
        "first_val": last_r.get("first_val"),
    }


def main():
    workers = get_workers()
    ensure_hdfs()
    start_trino_64(workers)

    out = {"engine": "trino", "nodes": 64, "distributions": {}}
    for dist_key, tbl, loc in DISTS:
        if loc:
            exec_trino(f"DROP TABLE IF EXISTS {tbl}", timeout_s=60, use_session=False)
            c = exec_trino(
                f"CREATE TABLE {tbl} (LIKE hive.sf100.trip) WITH (external_location = '{loc}', format = 'PARQUET')",
                timeout_s=60, use_session=False
            )
            logging.info(f"[TABLE] {tbl}: {c['status']}")
        out["distributions"][dist_key] = {}
        for q in ["q6", "q2"]:
            sql = TRINO_QUERIES[q].replace("hive.sf100.trip", tbl)
            logging.info(f"[Trino 64N Canonical] dist={dist_key} query={q.upper()}...")
            r = exec_trino_repeated(sql, timeout_s=600, warmup=1, runs=5)
            out["distributions"][dist_key][q] = r
            logging.info(f"  Result: {r}")
            with open(OUT_FILE, "w") as f:
                json.dump(out, f, indent=2)

    logging.info(f"ALL DONE -> {OUT_FILE}")


if __name__ == "__main__":
    main()
