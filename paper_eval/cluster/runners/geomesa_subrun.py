#!/usr/bin/env python3
"""Standalone spark-submit worker for GeoMesa 5.4 canonical queries."""
import argparse
import json
import sys
import threading
import time
from pyspark.sql import SparkSession

sys.path.insert(0, "/home/ubuntu")
from canonical_queries import GEOMESA_QUERIES


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--nodes", type=int, required=True)
    p.add_argument("--queries", required=True)
    p.add_argument("--timeout", type=int, default=300)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    num_parts = str(max(16, args.nodes * 4))
    spark = (
        SparkSession.builder
        .appName(f"GeoMesaEquivAudit_{args.nodes}N")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.locationtech.geomesa.spark.GeoMesaSparkKryoRegistrator")
        .config("spark.sql.shuffle.partitions", num_parts)
        .config("spark.sql.autoBroadcastJoinThreshold", "104857600")
        .getOrCreate()
    )
    spark._jvm.org.locationtech.geomesa.spark.sql.SQLTypes.init(spark._jsparkSession.sqlContext())
    for tbl in ["building", "customer", "driver", "trip", "vehicle", "zone"]:
        spark.read.parquet(f"hdfs://master:9000/data/sf100/{tbl}").createOrReplaceTempView(tbl)

    results = {}
    for q in [x.strip() for x in args.queries.split(",") if x.strip()]:
        to_s = 180 if q in ("q10", "q11", "q12") else args.timeout
        print(f"[GeoMesa {args.nodes}N] Running {q.upper()} (timeout={to_s}s)...", flush=True)
        t0 = time.perf_counter()
        timed_out = {"flag": False}

        def _cancel():
            timed_out["flag"] = True
            try:
                spark.sparkContext.cancelAllJobs()
            except Exception:
                pass

        timer = threading.Timer(to_s, _cancel)
        timer.start()
        try:
            rows = spark.sql(GEOMESA_QUERIES[q]).collect()
            timer.cancel()
            dt = round(time.perf_counter() - t0, 3)
            rec = {"status": "SUCCESS", "time_seconds": dt, "row_count": len(rows),
                   "first_val": str(rows[0][0]) if rows else None}
        except Exception as e:
            timer.cancel()
            rec = {"status": "TIMEOUT" if timed_out["flag"] else "FAILED",
                   "time_seconds": None, "error": str(e)[:300]}
        results[q] = rec
        print(f"  [GeoMesa {args.nodes}N] {q.upper()}: {rec}", flush=True)
        with open(args.out, "w") as f:
            json.dump(results, f, indent=2)

    spark.stop()


if __name__ == "__main__":
    main()
