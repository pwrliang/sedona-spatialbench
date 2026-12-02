#!/usr/bin/env python3
import argparse
import json
import statistics
import logging
import os
import signal
import sys
import time
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_geomesa_cluster import QUERIES, QueryTimeoutException, _timeout_handler, run_geomesa_query

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--nodes', type=int, required=True, choices=[1, 2, 4, 8, 16, 32, 64])
    parser.add_argument('--queries', default='q1,q3,q5,q7,q12')
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--warmup', type=int, default=1)
    parser.add_argument('--runs', type=int, default=5)
    parser.add_argument('--output-dir', default=os.environ.get('BENCHMARK_OUTPUT_DIR', 'results'))
    parser.add_argument('--log-dir', default=os.environ.get('BENCHMARK_LOG_DIR', 'logs'))
    parser.add_argument('--data-dir', default=os.environ.get('BENCHMARK_DATA_DIR', None))
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    os.makedirs(args.log_dir, exist_ok=True)
    log_file = os.path.join(args.log_dir, f'geomesa_scalability_nodes_{args.nodes}.log')
    result_file = os.path.join(args.output_dir, f'geomesa_cluster_sf100_nodes_{args.nodes}.json')

    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s',
                        handlers=[logging.FileHandler(log_file), logging.StreamHandler(sys.stdout)])
    logging.info(f'Starting GeoMesa Scalability: Nodes={args.nodes}')

    num_partitions = str(max(16, args.nodes * 8))
    builder = SparkSession.builder \
        .appName(f"GeoMesaScalability_Nodes{args.nodes}") \
        .config("spark.cores.max", str(args.nodes * 8)) \
        .config("spark.executor.cores", "8") \
        .config("spark.executor.memory", "20g") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.kryo.registrator", "org.locationtech.geomesa.spark.GeoMesaSparkKryoRegistrator") \
        .config("spark.sql.shuffle.partitions", num_partitions) \
        .config("spark.default.parallelism", num_partitions) \
        .config("spark.sql.autoBroadcastJoinThreshold", "104857600")

    spark = builder.getOrCreate()
    spark._jvm.org.locationtech.geomesa.spark.sql.SQLTypes.init(spark._jsparkSession.sqlContext())
    logging.info("GeoMesa SQL functions registered successfully.")

    tables = ["building", "customer", "driver", "trip", "vehicle", "zone"]
    for t in tables:
        if args.data_dir:
            path = os.path.join(args.data_dir, t)
        else:
            path = f"hdfs://master:9000/data/sf100/{t}"
        df = spark.read.parquet(path)
        df.createOrReplaceTempView(t)
    logging.info("All tables registered successfully.")

    queries = dict(QUERIES)
    target_queries = [q.strip().lower() for q in args.queries.split(',') if q.strip()]
    results = []

    for q_name in target_queries:
        if q_name not in queries:
            continue
        sql = queries[q_name]
        logging.info(f'--- Running {q_name.upper()} on {args.nodes} nodes ---')
        job_group = f'geomesa_{q_name}_nodes_{args.nodes}'
        entry = {'query': q_name, 'nodes': args.nodes}
        warmup_time = None
        run_times = []
        status = 'SUCCESS'
        err_msg = None
        for r_idx in range(-args.warmup, args.runs):
            is_warmup = r_idx < 0
            res = run_geomesa_query(spark, sql, timeout=args.timeout, job_group=f'{job_group}_{r_idx}')
            if res['success']:
                dur = round(res['duration'], 4)
                if is_warmup:
                    warmup_time = dur
                else:
                    run_times.append(dur)
                lbl = 'Warmup' if is_warmup else f'Run {r_idx + 1}/{args.runs}'
                logging.info(f'  {lbl}: {dur:.3f}s (Rows: {res.get("count")})')
            elif res['timeout']:
                logging.warning(f'  TIMEOUT after {args.timeout}s')
                status = 'TIMEOUT'
                err_msg = res['error']
                break
            else:
                logging.error(f'  FAILED: {res["error"]}')
                status = 'FAILED'
                err_msg = res['error']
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
    logging.info(f'GeoMesa {args.nodes}-node run complete: {result_file}')

if __name__ == '__main__':
    main()
