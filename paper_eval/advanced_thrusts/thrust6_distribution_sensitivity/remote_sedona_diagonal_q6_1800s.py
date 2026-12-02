#!/usr/bin/env python3
"""
Remote Runner on sedona-master (AWS 64-Node Cluster):
Runs ONLY Apache Sedona (64N, SF=100, optimized settings) on dist=diagonal, query=Q6
with a hard 1800s (30-minute) watchdog timeout.

Reuses existing HDFS dataset:
  - hdfs://master:9000/data/dist_sens_sf100/diagonal/trip
  - hdfs://master:9000/data/sf100/{building,customer,driver,vehicle,zone}
Does NOT regenerate any data.
"""

import json
import logging
import os
import subprocess
import sys
import threading
import time

os.makedirs("/home/ubuntu/logs", exist_ok=True)
os.makedirs("/home/ubuntu/results", exist_ok=True)
LOG_FILE = "/home/ubuntu/logs/sedona_diagonal_q6_1800s.log"
OUT_FILE = "/home/ubuntu/results/sedona_diagonal_q6_1800s.json"

TIMEOUT = 1800
TRIP_HDFS_DIR = "/data/dist_sens_sf100/diagonal/trip"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)


def write_result(result: dict):
    with open(OUT_FILE, "w") as f:
        json.dump(result, f, indent=2)
    logging.info(f"Wrote result to {OUT_FILE}: {result}")


def main():
    # 1. Ensure HDFS is running and out of safe mode
    logging.info("Ensuring HDFS is running and out of safe mode...")
    subprocess.run(["/opt/hadoop/sbin/start-dfs.sh"], check=False)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "wait"], check=True)

    # 2. Verify existing diagonal trip dataset in HDFS (DO NOT REGENERATE)
    check = subprocess.run(
        ["/opt/hadoop/bin/hdfs", "dfs", "-ls", TRIP_HDFS_DIR],
        capture_output=True,
        text=True,
    )
    if check.returncode != 0:
        raise RuntimeError(f"HDFS dataset {TRIP_HDFS_DIR} not found: {check.stderr}")
    n_files = sum(1 for line in check.stdout.splitlines() if ".parquet" in line)
    logging.info(f"Verified existing HDFS dataset {TRIP_HDFS_DIR}: {n_files} parquet files.")
    if n_files == 0:
        raise RuntimeError(f"No parquet files found in {TRIP_HDFS_DIR}")

    # 3. Start Spark cluster
    logging.info("Starting Spark cluster...")
    subprocess.run(["/opt/spark/sbin/start-all.sh"], check=False)
    time.sleep(10)

    from sedona.spark import SedonaContext
    sys.path.insert(0, "/home/ubuntu")
    from run_sedona_cluster import QUERIES

    builder = (
        SedonaContext.builder()
        .master("spark://master:7077")
        .appName("SedonaDistSens_Diagonal_Q6_1800s")
        .config("spark.executor.cores", "8")
        .config("spark.executor.memory", "26g")
        .config("spark.driver.memory", "16g")
        .config(
            "spark.jars",
            "/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar",
        )
        .config("spark.driver.host", "master")
        .config("spark.local.dir", "/home/ubuntu/spark-local")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "256")
        .config("spark.sedona.join.gridtype", "kdbtree")
        .config("spark.sedona.join.index", "true")
        .config("spark.sedona.join.numpartition", "256")
        .config("spark.sedona.join.spatrans", "true")
        .config("spark.driver.maxResultSize", "16g")
    )
    spark = SedonaContext.create(builder.getOrCreate())

    # Wait up to 60s for all 64 worker executors (512 cores) to register
    for attempt in range(12):
        par = spark.sparkContext.defaultParallelism
        logging.info(f"Spark connected (check {attempt + 1}): defaultParallelism={par}")
        if par >= 512:
            break
        time.sleep(5)

    # 4. Register fixed SF=100 dimension tables + diagonal trip table
    for tbl in ["building", "customer", "driver", "vehicle", "zone"]:
        spark.read.parquet(f"hdfs://master:9000/data/sf100/{tbl}").createOrReplaceTempView(tbl)
    spark.read.parquet(f"hdfs://master:9000{TRIP_HDFS_DIR}").createOrReplaceTempView("trip")

    # 5. Execute ONLY Q6 with hard 1800s watchdog timeout
    logging.info(f"[Sedona 64N] dist=diagonal query=Q6 (hard timeout={TIMEOUT}s)...")
    t0 = time.perf_counter()
    timed_out = {"flag": False}

    def _hard_exit():
        logging.warning("Hard watchdog grace period expired -> stopping Spark and forcing exit(0)!")
        try:
            subprocess.run(["/opt/spark/sbin/stop-all.sh"], check=False, timeout=20)
        except Exception:
            pass
        os._exit(0)

    def _cancel():
        timed_out["flag"] = True
        dt_now = round(time.perf_counter() - t0, 3)
        logging.warning(
            f"WATCHDOG TIMEOUT ({TIMEOUT}s, elapsed={dt_now}s) for Sedona diagonal Q6 -> recording TIMEOUT and cancelling Spark jobs!"
        )
        write_result({
            "status": "TIMEOUT",
            "time_seconds": None,
            "error": f"Exceeded {TIMEOUT}s timeout",
        })
        # Arm hard-exit fallback in case cancelAllJobs() hangs
        hard_timer = threading.Timer(15, _hard_exit)
        hard_timer.daemon = True
        hard_timer.start()
        try:
            spark.sparkContext.cancelAllJobs()
        except Exception as exc:
            logging.warning(f"cancelAllJobs() raised: {exc}")

    timer = threading.Timer(TIMEOUT, _cancel)
    timer.daemon = True
    timer.start()

    try:
        rows = spark.sql(QUERIES["q6"]).collect()
        timer.cancel()
        dt = round(time.perf_counter() - t0, 3)
        if timed_out["flag"] or dt > TIMEOUT:
            logging.warning(f"Query returned after timeout ({dt:.3f}s) -> keeping TIMEOUT.")
            write_result({
                "status": "TIMEOUT",
                "time_seconds": None,
                "error": f"Exceeded {TIMEOUT}s timeout",
            })
        else:
            logging.info(f"SUCCESS: {dt:.3f}s ({len(rows)} rows)")
            write_result({
                "status": "SUCCESS",
                "time_seconds": dt,
                "row_count": len(rows),
            })
    except Exception as e:
        timer.cancel()
        dt = round(time.perf_counter() - t0, 3)
        if timed_out["flag"] or dt >= TIMEOUT:
            logging.warning(f"TIMEOUT after {dt:.1f}s")
            write_result({
                "status": "TIMEOUT",
                "time_seconds": None,
                "error": f"Exceeded {TIMEOUT}s timeout",
            })
        else:
            logging.error(f"FAILED ({dt:.1f}s): {e}")
            write_result({
                "status": "FAILED",
                "time_seconds": None,
                "error": str(e)[:300],
            })
    finally:
        try:
            spark.stop()
        except Exception:
            pass
        subprocess.run(["/opt/spark/sbin/stop-all.sh"], check=False)
        logging.info("Spark stopped. Remote runner finished.")


if __name__ == "__main__":
    main()
