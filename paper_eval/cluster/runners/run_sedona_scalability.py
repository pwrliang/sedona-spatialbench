#!/usr/bin/env python3
import argparse
import json
import logging
import os
import signal
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession
from sedona.spark import SedonaContext

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_sedona_cluster import QUERIES, QueryTimeoutException, _timeout_handler

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--nodes', type=int, required=True, choices=[1, 2, 4, 8, 16, 32, 64])
    parser.add_argument('--queries', default='q1,q3,q4,q5,q6,q7')
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--warmup', type=int, default=1)
    parser.add_argument('--runs', type=int, default=5)
    parser.add_argument('--output-dir', default=os.environ.get('BENCHMARK_OUTPUT_DIR', '/home/ubuntu/results'))
    parser.add_argument('--data-dir', default=os.environ.get('BENCHMARK_DATA_DIR', 'hdfs://master:9000/data/sf100'))
    parser.add_argument('--master', default=os.environ.get('SPARK_MASTER_URL', 'spark://master:7077'))
    parser.add_argument('--driver-host', default=os.environ.get('SPARK_DRIVER_HOST', None))
    parser.add_argument('--jars', default=os.environ.get('SPARK_JARS', '/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar'))
    parser.add_argument('--executor-cores', type=int, default=int(os.environ.get('SPARK_EXECUTOR_CORES', '8')))
    parser.add_argument('--executor-memory', default=os.environ.get('SPARK_EXECUTOR_MEMORY', '26g'))
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    logs_dir = os.path.join(args.output_dir, 'logs')
    os.makedirs(logs_dir, exist_ok=True)
    log_file = os.path.join(logs_dir, f'sedona_scalability_nodes_{args.nodes}.log')
    result_file = os.path.join(args.output_dir, f'sedona_cluster_sf100_nodes_{args.nodes}.json')

    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s',
                        handlers=[logging.FileHandler(log_file), logging.StreamHandler(sys.stdout)])
    logging.info(f'Starting Sedona Scalability: Nodes={args.nodes}')

    num_partitions = str(max(16, args.nodes * 16))
    builder = (
        SedonaContext.builder()
        .master(args.master)
        .appName(f"SedonaScalability_Nodes{args.nodes}")
        .config("spark.jars", args.jars)
        .config("spark.cores.max", str(args.nodes * args.executor_cores))
        .config("spark.executor.cores", str(args.executor_cores))
        .config("spark.executor.memory", args.executor_memory)
        .config("spark.driver.memory", "16g")
        .config("spark.driver.maxResultSize", "8g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", num_partitions)
        .config("spark.sedona.join.gridtype", "kdbtree")
        .config("spark.sedona.join.index", "true")
        .config("spark.sedona.join.numpartition", num_partitions)
        .config("spark.sedona.join.spatrans", "true")
    )
    if args.driver_host:
        builder = builder.config("spark.driver.host", args.driver_host)

    config = builder.getOrCreate()
    spark = SedonaContext.create(config)
    sc = spark.sparkContext
    logging.info(f'Connected to Spark Master: {sc.master}, Total Cores: {sc.defaultParallelism}')

    tables = ["building", "customer", "driver", "trip", "vehicle", "zone"]
    for tbl in tables:
        if args.data_dir.startswith("hdfs://") or args.data_dir.startswith("s3a://"):
            tbl_path = f"{args.data_dir.rstrip('/')}/{tbl}"
        else:
            tbl_path = str(Path(args.data_dir) / tbl)
        df = spark.read.parquet(tbl_path)
        df.createOrReplaceTempView(tbl)
    logging.info("All tables registered successfully.")

    target_queries = [q.strip().lower() for q in args.queries.split(',') if q.strip()]
    results = []

    for q_name in target_queries:
        if q_name not in QUERIES:
            continue
        q_sql = QUERIES[q_name]
        logging.info(f'--- Running {q_name.upper()} on {args.nodes} nodes ---')
        job_group_id = f'sedona_{q_name}_nodes_{args.nodes}'
        sc.setJobGroup(job_group_id, f'Sedona {q_name} ({args.nodes} nodes)')
        signal.signal(signal.SIGALRM, _timeout_handler)
        signal.alarm(args.timeout)

        entry = {'query': q_name, 'nodes': args.nodes}
        warmup_time = None
        run_times = []
        status = 'SUCCESS'
        err_msg = None
        for r_idx in range(-args.warmup, args.runs):
            is_warmup = r_idx < 0
            signal.signal(signal.SIGALRM, _timeout_handler)
            signal.alarm(args.timeout)
            try:
                t0 = time.perf_counter()
                df_res = spark.sql(q_sql)
                collected = df_res.collect()
                elapsed = round(time.perf_counter() - t0, 4)
                signal.alarm(0)
                if is_warmup:
                    warmup_time = elapsed
                else:
                    run_times.append(elapsed)
                lbl = 'Warmup' if is_warmup else f'Run {r_idx + 1}/{args.runs}'
                logging.info(f'  {lbl}: {elapsed:.3f}s ({len(collected)} rows)')
            except QueryTimeoutException:
                signal.alarm(0)
                sc.cancelJobGroup(job_group_id)
                logging.warning(f'  TIMEOUT after {args.timeout}s')
                status = 'TIMEOUT'
                err_msg = f'Timed out after {args.timeout}s'
                break
            except Exception as e:
                signal.alarm(0)
                sc.cancelJobGroup(job_group_id)
                logging.error(f'  FAILED: {e}')
                status = 'FAILED'
                err_msg = str(e)
                break
        entry['status'] = status
        entry['warmup_time'] = warmup_time
        entry['run_times'] = run_times
        if status == 'SUCCESS' and run_times:
            for idx, t in enumerate(run_times, 1):
                entry[f'run_{idx}'] = t
            entry['mean'] = round(sum(run_times) / len(run_times), 4)
            entry['std_dev'] = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
            entry['min'] = min(run_times)
            entry['max'] = max(run_times)
        else:
            entry['mean'] = None
            entry['std_dev'] = None
            entry['error'] = err_msg

        results.append(entry)

    spark.stop()

    with open(result_file, 'w') as f:
        json.dump(results, f, indent=2)
    logging.info(f'Sedona {args.nodes}-node run complete: {result_file}')

if __name__ == '__main__':
    main()
