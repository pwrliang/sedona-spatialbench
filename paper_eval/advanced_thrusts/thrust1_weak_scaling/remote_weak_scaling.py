#!/usr/bin/env python3
"""
Remote Weak Scalability Runner (Executed on sedona-master).
Evaluates Apache Sedona and Trino across N in {1, 2, 4, 8, 16, 32, 64} worker nodes
under constant workload per worker (SF = 6.25 / node = 37.5M trip records / node).
"""
import argparse
import json
import statistics
import logging
import os
import subprocess
import sys
import time

LOG_FILE = "/home/ubuntu/logs/weak_scalability_64n.log"
os.makedirs("/home/ubuntu/logs", exist_ok=True)
os.makedirs("/home/ubuntu/results", exist_ok=True)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)])

FILES_PER_NODE = {1: 10, 2: 19, 4: 38, 8: 77, 16: 154, 32: 308, 64: 616}
TARGET_QUERIES = ["q1", "q3", "q4", "q5", "q6", "q7"]

def run_sedona_weak(nodes_list, timeout, warmup=1, runs=5):
    from sedona.spark import SedonaContext
    from run_sedona_cluster import QUERIES

    out_file = "/home/ubuntu/results/weak_scalability_sedona_64n.json"
    results = {}
    if os.path.exists(out_file):
        try:
            with open(out_file) as f:
                results = json.load(f).get("results", {})
        except Exception:
            results = {}

    for n in nodes_list:
        slice_dir = f"hdfs://master:9000/data/weak_scaling/nodes_{n}"
        logging.info(f">> Running Sedona Weak Scalability on {n} nodes ({n*8} cores, {slice_dir})...")
        num_partitions = str(max(16, n * 16))
        config = (
            SedonaContext.builder()
            .master("spark://master:7077")
            .appName(f"SedonaWeakScaling_{n}Nodes")
            .config("spark.jars", "/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar")
            .config("spark.cores.max", str(n * 8))
            .config("spark.executor.cores", "8")
            .config("spark.executor.memory", "26g")
            .config("spark.driver.memory", "16g")
            .config("spark.driver.maxResultSize", "8g")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.shuffle.partitions", num_partitions)
            .config("spark.sedona.join.gridtype", "kdbtree")
            .config("spark.sedona.join.index", "true")
            .config("spark.sedona.join.numpartition", num_partitions)
            .config("spark.sedona.join.spatrans", "true")
            .getOrCreate()
        )
        spark = SedonaContext.create(config)
        for tbl in ["building", "customer", "driver", "vehicle", "zone"]:
            spark.read.parquet(f"hdfs://master:9000/data/sf100/{tbl}").createOrReplaceTempView(tbl)
        spark.read.parquet(slice_dir).createOrReplaceTempView("trip")

        results[str(n)] = {}
        detailed = results.setdefault("_detailed", {}).setdefault(str(n), {})
        for q_name in TARGET_QUERIES:
            warmup_time = None
            run_times = []
            try:
                for r_idx in range(-warmup, runs):
                    t0 = time.perf_counter()
                    rows = spark.sql(QUERIES[q_name]).collect()
                    elapsed = round(time.perf_counter() - t0, 4)
                    if r_idx < 0:
                        warmup_time = elapsed
                    else:
                        run_times.append(elapsed)
                mean_t = round(sum(run_times) / len(run_times), 4)
                std_t = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
                logging.info(f"   Sedona {q_name} on {n} nodes: mean={mean_t:.3f}s (±{std_t:.3f}s, runs={run_times})")
                results[str(n)][q_name] = mean_t
                detailed[q_name] = {"warmup_time": warmup_time, "run_times": run_times, "mean": mean_t, "std_dev": std_t, "min": min(run_times), "max": max(run_times)}
            except Exception as e:
                logging.error(f"   Sedona {q_name} on {n} nodes failed: {e}")
                results[str(n)][q_name] = None
                detailed[q_name] = {"warmup_time": warmup_time, "run_times": run_times, "mean": None, "std_dev": None, "error": str(e)}
        spark.stop()

    payload = {
        "engine": "sedona",
        "nodes": nodes_list,
        "workload_per_worker_records": 37500000,
        "results": results,
    }
    with open(out_file, "w") as f:
        json.dump(payload, f, indent=2)
    logging.info(f"Sedona weak scalability complete -> {out_file}")

def run_trino_weak(nodes_list, timeout, warmup=1, runs=5):
    from run_trino_cluster import QUERIES
    from run_trino_scalability import set_trino_cluster_size, run_trino_query

    out_file = "/home/ubuntu/results/weak_scalability_trino_64n.json"
    results = {}
    for n in nodes_list:
        logging.info(f">> Scaling Trino cluster to {n} worker nodes...")
        set_trino_cluster_size(n, "/home/ubuntu/trino_workers.txt", "/home/ubuntu/trino/server", "/home/ubuntu/trino/trino")
        results[str(n)] = {}
        detailed = results.setdefault("_detailed", {}).setdefault(str(n), {})
        for q_name in TARGET_QUERIES:
            sql = QUERIES[q_name].replace("hive.sf100.trip", f"hive.weak_scaling.trip_{n}").replace(" trip ", f" hive.weak_scaling.trip_{n} ")
            warmup_time = None
            run_times = []
            err = None
            for r_idx in range(-warmup, runs):
                res = run_trino_query(sql, timeout=timeout)
                if res["success"]:
                    dur = round(res["duration"], 4)
                    if r_idx < 0:
                        warmup_time = dur
                    else:
                        run_times.append(dur)
                else:
                    err = res["error"]
                    break
            if err is None and run_times:
                mean_t = round(sum(run_times) / len(run_times), 4)
                std_t = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
                logging.info(f"   Trino {q_name} on {n} nodes: mean={mean_t:.3f}s (±{std_t:.3f}s, runs={run_times})")
                results[str(n)][q_name] = mean_t
                detailed[q_name] = {"warmup_time": warmup_time, "run_times": run_times, "mean": mean_t, "std_dev": std_t, "min": min(run_times), "max": max(run_times)}
            else:
                logging.error(f"   Trino {q_name} on {n} nodes failed: {err}")
                results[str(n)][q_name] = None
                detailed[q_name] = {"warmup_time": warmup_time, "run_times": run_times, "mean": None, "std_dev": None, "error": err}

    payload = {
        "engine": "trino",
        "nodes": nodes_list,
        "workload_per_worker_records": 37500000,
        "results": results,
    }
    with open(out_file, "w") as f:
        json.dump(payload, f, indent=2)
    logging.info(f"Trino weak scalability complete -> {out_file}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["sedona", "trino", "both"], default="both")
    parser.add_argument("--nodes", default="1,2,4,8,16,32,64")
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    nodes_list = [int(x) for x in args.nodes.split(",") if x.strip()]
    if args.engine in ("sedona", "both"):
        run_sedona_weak(nodes_list, args.timeout, warmup=args.warmup, runs=args.runs)
    if args.engine in ("trino", "both"):
        run_trino_weak(nodes_list, args.timeout, warmup=args.warmup, runs=args.runs)

if __name__ == "__main__":
    main()
