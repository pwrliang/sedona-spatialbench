#!/usr/bin/env python3
"""Spark-submit helper for GeoMesa 5.4.0 canonical Q1, Q3, Q7 (1 warmup + 5 timed runs)."""
import json
import statistics
import sys
import time
from pyspark.sql import SparkSession

sys.path.insert(0, "/home/ubuntu")
from canonical_queries import GEOMESA_QUERIES

OUT_PATH = "/home/ubuntu/results_5run/geomesa_canonical_5run.json"


def main():
    spark = (
        SparkSession.builder
        .appName("GeoMesaCanonical5Run")
        .config("spark.sql.shuffle.partitions", "256")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark._jvm.org.locationtech.geomesa.spark.sql.SQLTypes.init(spark._jsparkSession.sqlContext())

    for tbl in ["building", "customer", "driver", "trip", "vehicle", "zone"]:
        spark.read.parquet(f"hdfs://master:9000/data/sf100/{tbl}").createOrReplaceTempView(tbl)

    out = {}
    for q in ["q1", "q3", "q7"]:
        sql = GEOMESA_QUERIES[q]
        print(f"[GeoMesa 64N Canonical] Running {q.upper()} (1 warmup + 5 runs)...", flush=True)
        warmup_time = None
        run_times = []
        last_rows = None
        for r_idx in range(-1, 5):
            t0 = time.perf_counter()
            rows = spark.sql(sql).collect()
            dt = round(time.perf_counter() - t0, 4)
            last_rows = len(rows)
            if r_idx < 0:
                warmup_time = dt
                print(f"  Warmup: {dt:.3f}s ({last_rows} rows)", flush=True)
            else:
                run_times.append(dt)
                print(f"  Run {r_idx + 1}/5: {dt:.3f}s ({last_rows} rows)", flush=True)
        mean_t = round(sum(run_times) / len(run_times), 4)
        std_t = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
        out[q] = {
            "status": "SUCCESS",
            "time_seconds": mean_t,
            "warmup_time": warmup_time,
            "run_times": run_times,
            "std_dev": std_t,
            "min": min(run_times),
            "max": max(run_times),
            "row_count": last_rows,
        }
        print(f"  -> {q.upper()}: {mean_t:.3f}s ± {std_t:.3f}s ({last_rows} rows)", flush=True)

    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    spark.stop()
    print(f"[OK] Saved {OUT_PATH}", flush=True)


if __name__ == "__main__":
    main()
