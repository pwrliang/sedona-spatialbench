#!/usr/bin/env python3
"""Standalone 64-node Apache Sedona 1.9.1 Distribution Sensitivity runner (Q6 & Q2, 5 distributions, 1 warmup + 5 runs)."""
import json
import logging
import os
import statistics
import sys
import threading
import time

sys.path.insert(0, "/home/ubuntu")
from run_sedona_cluster import QUERIES
from sedona.spark import SedonaContext

OUT_FILE = "/home/ubuntu/results_5run/sedona_dist_sens_sf100.json"
TIMEOUT = 1800
DISTS = [
    ("uniform", "hdfs://master:9000/data/dist_sens_sf100/uniform/trip"),
    ("normal", "hdfs://master:9000/data/dist_sens_sf100/normal/trip"),
    ("diagonal", "hdfs://master:9000/data/dist_sens_sf100/diagonal/trip"),
    ("sierpinski", "hdfs://master:9000/data/dist_sens_sf100/sierpinski/trip"),
    ("hierarchicalthomas", "hdfs://master:9000/data/sf100/trip"),
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", stream=sys.stdout)


def main():
    os.makedirs("/home/ubuntu/results_5run", exist_ok=True)
    config = (
        SedonaContext.builder()
        .master("spark://master:7077")
        .appName("SedonaDistSensSF100_5Run")
        .config("spark.jars", "/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar")
        .config("spark.executor.cores", "8")
        .config("spark.executor.memory", "26g")
        .config("spark.driver.memory", "16g")
        .config("spark.driver.maxResultSize", "8g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "1024")
        .config("spark.sedona.join.gridtype", "kdbtree")
        .config("spark.sedona.join.index", "true")
        .config("spark.sedona.join.numpartition", "1024")
        .config("spark.sedona.join.spatrans", "true")
        .getOrCreate()
    )
    spark = SedonaContext.create(config)

    for tbl in ["building", "customer", "driver", "vehicle", "zone"]:
        spark.read.parquet(f"hdfs://master:9000/data/sf100/{tbl}").createOrReplaceTempView(tbl)

    out = {"engine": "sedona", "nodes": 64, "protocol": "1 warmup + 5 timed runs", "distributions": {}}
    for dist_key, trip_path in DISTS:
        logging.info(f"=== Sedona 64N Dist={dist_key} ({trip_path}) ===")
        spark.read.parquet(trip_path).createOrReplaceTempView("trip")
        out["distributions"][dist_key] = {}

        for q in ["q6", "q2"]:
            logging.info(f"  Running {dist_key} {q.upper()} (1 warmup + 5 runs)...")
            warmup_time = None
            run_times = []
            last_rows = None
            failed_rec = None
            for r_idx in range(-1, 5):
                timed_out = {"flag": False}

                def _cancel():
                    timed_out["flag"] = True
                    try:
                        spark.sparkContext.cancelAllJobs()
                    except Exception:
                        pass

                timer = threading.Timer(TIMEOUT, _cancel)
                timer.start()
                t0 = time.perf_counter()
                try:
                    rows = spark.sql(QUERIES[q]).collect()
                    timer.cancel()
                    dt = round(time.perf_counter() - t0, 4)
                    last_rows = len(rows)
                    if r_idx < 0:
                        warmup_time = dt
                        logging.info(f"    Warmup: {dt:.3f}s ({last_rows} rows)")
                    else:
                        run_times.append(dt)
                        logging.info(f"    Run {r_idx + 1}/5: {dt:.3f}s ({last_rows} rows)")
                except Exception as e:
                    timer.cancel()
                    dt = round(time.perf_counter() - t0, 4)
                    if timed_out["flag"] or dt >= TIMEOUT:
                        logging.warning(f"    TIMEOUT after {dt:.1f}s")
                        failed_rec = {"status": "TIMEOUT", "time_seconds": None, "warmup_time": warmup_time, "run_times": run_times, "error": f"Exceeded {TIMEOUT}s"}
                    else:
                        logging.error(f"    FAILED ({dt:.1f}s): {e}")
                        failed_rec = {"status": "FAILED", "time_seconds": None, "warmup_time": warmup_time, "run_times": run_times, "error": str(e)[:300]}
                    break

            if failed_rec is not None:
                out["distributions"][dist_key][q] = failed_rec
            else:
                mean_t = round(sum(run_times) / len(run_times), 4)
                std_t = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
                logging.info(f"  -> {dist_key} {q.upper()}: mean={mean_t:.3f}s (±{std_t:.3f}s)")
                out["distributions"][dist_key][q] = {
                    "status": "SUCCESS",
                    "time_seconds": mean_t,
                    "warmup_time": warmup_time,
                    "run_times": run_times,
                    "std_dev": std_t,
                    "min": min(run_times),
                    "max": max(run_times),
                    "row_count": last_rows,
                }
            with open(OUT_FILE, "w") as f:
                json.dump(out, f, indent=2)

    spark.stop()
    logging.info(f"[OK] Saved {OUT_FILE}")


if __name__ == "__main__":
    main()
