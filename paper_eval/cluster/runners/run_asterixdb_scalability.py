#!/usr/bin/env python3
"""Scalability Benchmark Runner for Apache AsterixDB 0.9.9 Cluster on HDFS.

Evaluates Apache AsterixDB 0.9.9 cluster scalability across 16, 8, 4, 2, 1 worker nodes
on SpatialBench SF100.
"""

import argparse
import json
import statistics
import logging
import os
import subprocess
import sys
import time
import urllib.request
import urllib.error

# Import AsterixDB queries
from run_asterixdb_cluster import QUERIES, run_asterixdb_query

def run_cmd(cmd, timeout=30):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    except Exception as e:
        return None

def set_asterixdb_cluster_size(num_nodes, timeout=90):
    logging.info(f"Configuring AsterixDB cluster to {num_nodes} worker nodes...")

    # 1. Gracefully shutdown cluster
    run_cmd("curl -s -X POST http://master:19002/admin/shutdown?all=true", timeout=10)
    time.sleep(2)
    run_cmd("pkill -9 -f CCDriver", timeout=5)

    # 2. Kill NCService/NCDriver on all 16 workers
    kill_procs = []
    for i in range(1, 17):
        p = subprocess.Popen(
            f"ssh -o StrictHostKeyChecking=no worker-{i:02d} 'pkill -9 -f \"NCService|NCDriver\" || true'",
            shell=True
        )
        kill_procs.append(p)
    for p in kill_procs:
        p.wait()

    time.sleep(2)

    # 3. Generate cc.conf for num_nodes
    conf = [f"# AsterixDB {num_nodes}-node cluster config"]
    for i in range(1, num_nodes + 1):
        conf.append(f"[nc/worker-{i:02d}]")
        conf.append(f"address=worker-{i:02d}")
        conf.append("")

    conf.append("""[nc]
app.class=org.apache.asterix.hyracks.bootstrap.NCApplication
command=asterixnc
jvm.args=-Xmx22g -Dlog4j2.configurationFile=file:/home/ubuntu/asterix/etc/log4j2.xml
txn.log.dir=/home/ubuntu/asterix/data/txnlog
core.dump.dir=/home/ubuntu/asterix/data/coredump
iodevices=/home/ubuntu/asterix/data/io1,/home/ubuntu/asterix/data/io2,/home/ubuntu/asterix/data/io3,/home/ubuntu/asterix/data/io4,/home/ubuntu/asterix/data/io5,/home/ubuntu/asterix/data/io6,/home/ubuntu/asterix/data/io7,/home/ubuntu/asterix/data/io8

[cc]
address=master
app.class=org.apache.asterix.hyracks.bootstrap.CCApplication

[common]
log.level=INFO
log.dir=/home/ubuntu/asterix/logs
compiler.sortmemory=128MB
compiler.joinmemory=128MB
compiler.groupmemory=128MB
compiler.parallelism=0
""")

    os.makedirs("/home/ubuntu/asterix/conf", exist_ok=True)
    conf_path = f"/home/ubuntu/asterix/conf/cc-{num_nodes}.conf"
    with open(conf_path, "w") as f:
        f.write("\n".join(conf))

    # 4. Start NCService on target num_nodes
    start_procs = []
    for i in range(1, num_nodes + 1):
        cmd = f"ssh -o StrictHostKeyChecking=no worker-{i:02d} '(mkdir -p /home/ubuntu/asterix/logs /home/ubuntu/asterix/data && nohup /home/ubuntu/asterix/bin/asterixncservice -logdir /home/ubuntu/asterix/logs > /home/ubuntu/asterix/logs/ncservice.out 2>&1 &) < /dev/null > /dev/null 2>&1'"
        p = subprocess.Popen(cmd, shell=True)
        start_procs.append(p)
    for p in start_procs:
        p.wait()

    time.sleep(2)

    # 5. Start CC on master
    cc_cmd = f"(JAVA_OPTS='-Xmx8g' nohup /home/ubuntu/asterix/bin/asterixcc -config-file {conf_path} > /home/ubuntu/asterix/logs/cc.log 2>&1 &) < /dev/null > /dev/null 2>&1"
    run_cmd(cc_cmd, timeout=10)

    # 6. Poll until cluster is ACTIVE with num_nodes
    start_t = time.time()
    while time.time() - start_t < timeout:
        time.sleep(2)
        try:
            req = urllib.request.urlopen("http://master:19002/admin/cluster", timeout=3)
            data = json.loads(req.read().decode())
            state = data.get("state")
            ncs = data.get("ncs", [])
            active_ncs = [nc for nc in ncs if nc.get("state") == "ACTIVE"]
            logging.info(f"AsterixDB cluster state: {state}, Active NCs: {len(active_ncs)}/{num_nodes}")
            if state == "ACTIVE" and len(active_ncs) == num_nodes:
                logging.info(f"AsterixDB cluster successfully scaled to {num_nodes} workers!")
                time.sleep(2)
                # Register datasets
                run_cmd("curl -s --data-urlencode 'statement@/home/ubuntu/create_tables.sql' http://master:19002/query/service", timeout=30)
                return True
        except Exception:
            pass

    logging.error(f"Timeout waiting for AsterixDB cluster to reach {num_nodes} nodes!")
    return False


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, required=True, choices=[1, 2, 4, 8, 16])
    parser.add_argument("--queries", default="q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12")
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--output-dir", default="/home/ubuntu/results")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    os.makedirs("/home/ubuntu/logs", exist_ok=True)
    log_file = os.path.join("/home/ubuntu/logs", f"asterixdb_scalability_nodes_{args.nodes}.log")
    result_file = os.path.join(args.output_dir, f"asterixdb_cluster_sf100_nodes_{args.nodes}.json")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                        handlers=[logging.FileHandler(log_file), logging.StreamHandler(sys.stdout)])
    logging.info(f"Starting AsterixDB Scalability Benchmark: Nodes={args.nodes}")

    # Scale cluster
    if not set_asterixdb_cluster_size(args.nodes):
        logging.error(f"Failed to scale AsterixDB cluster to {args.nodes} nodes.")
        sys.exit(1)

    target_queries = [q.strip().lower() for q in args.queries.split(",") if q.strip()]

    # Check 16-node results if running on fewer nodes
    failed_at_16 = set()
    if args.nodes < 16:
        res_16_file = os.path.join(args.output_dir, "asterixdb_cluster_sf100_nodes_16.json")
        if os.path.exists(res_16_file):
            try:
                with open(res_16_file) as f:
                    data_16 = json.load(f)
                    for item in data_16:
                        if item.get("status") in ["TIMEOUT", "FAILED"]:
                            failed_at_16.add(item.get("query"))
            except Exception as e:
                logging.warning(f"Could not read 16-node results: {e}")

    results = []
    for q_name in target_queries:
        if q_name not in QUERIES:
            logging.warning(f"Unknown query {q_name}, skipping")
            continue

        if q_name in failed_at_16:
            logging.info(f"Skipping {q_name.upper()} because it failed or timed out at 16 nodes.")
            results.append({
                "query": q_name,
                "nodes": args.nodes,
                "status": "TIMEOUT",
                "mean": None,
                "run_1": None,
                "error": "Skipped: timed out or failed at 16 nodes"
            })
            continue

        sql = QUERIES[q_name]
        logging.info(f"--- Running {q_name.upper()} on {args.nodes} nodes ---")
        warmup_time = None
        run_times = []
        status_str = "SUCCESS"
        err_msg = None
        for r_idx in range(-args.warmup, args.runs):
            is_warmup = r_idx < 0
            res = run_asterixdb_query(sql, timeout=args.timeout, host="master", port=19002)
            if res["success"]:
                dur = round(res["duration"], 4)
                if is_warmup:
                    warmup_time = dur
                else:
                    run_times.append(dur)
            else:
                status_str = "TIMEOUT" if res["timeout"] else "FAILED"
                err_msg = res["error"]
                break

        item = {"query": q_name, "nodes": args.nodes, "status": status_str, "warmup_time": warmup_time, "run_times": run_times, "error": err_msg}
        if status_str == "SUCCESS" and run_times:
            for idx, t in enumerate(run_times, 1):
                item[f"run_{idx}"] = t
            item["mean"] = round(sum(run_times) / len(run_times), 4)
            item["std_dev"] = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
            item["min"] = min(run_times)
            item["max"] = max(run_times)
        else:
            item["mean"] = None
            item["std_dev"] = None
        logging.info(f"Result for {q_name.upper()}: status={status_str}, mean={item['mean']}, std_dev={item['std_dev']}")
        results.append(item)

        # Save incremental progress
        with open(result_file, "w") as f:
            json.dump(results, f, indent=2)

    logging.info(f"Completed AsterixDB scalability run for {args.nodes} nodes. Results saved to {result_file}")


if __name__ == "__main__":
    main()
