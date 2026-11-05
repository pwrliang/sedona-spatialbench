#!/usr/bin/env python3
"""Orchestrator for AsterixDB 0.9.9 Scalability Experiments across [16, 8, 4, 2, 1] nodes.

Rules:
- Vary number of worker nodes from 16 -> 8 -> 4 -> 2 -> 1.
- You don't have to run a query if it fails/times out at 16 nodes already.
- Save each run to paper_eval/results/cluster_raw/asterixdb_cluster_sf100_nodes_{N}.json
- DO NOT power off instances after experiments.
"""

import json
import logging
import os
import subprocess
import sys
import time

def run_cmd(cmd):
    return subprocess.run(cmd, shell=True, text=True, capture_output=True)

def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    logging.info("Starting AsterixDB 0.9.9 Scalability Evaluation Pipeline")

    # Sync runner scripts to sedona-master
    logging.info("Syncing runner scripts to sedona-master...")
    run_cmd("scp paper_eval/cluster/runners/run_asterixdb_cluster.py sedona-master:/home/ubuntu/run_asterixdb_cluster.py")
    run_cmd("scp paper_eval/cluster/runners/run_asterixdb_scalability.py sedona-master:/home/ubuntu/run_asterixdb_scalability.py")

    node_scales = [16, 8, 4, 2, 1]
    queries = "q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12"

    failed_queries = set()

    for nodes in node_scales:
        logging.info(f"==================================================")
        logging.info(f"   STARTING ASTERIXDB BENCHMARK: NODES = {nodes}")
        logging.info(f"==================================================")

        remote_cmd = (
            f"ssh sedona-master 'python3 /home/ubuntu/run_asterixdb_scalability.py "
            f"--nodes {nodes} --queries {queries} --timeout 600 --output-dir /home/ubuntu/results'"
        )

        logging.info(f"Executing: {remote_cmd}")
        p = subprocess.Popen(remote_cmd, shell=True)
        p.wait()

        # Copy results back to workstation
        os.makedirs("paper_eval/results/cluster_raw", exist_ok=True)
        dest_raw = f"paper_eval/results/cluster_raw/asterixdb_cluster_sf100_nodes_{nodes}.json"
        dest_main = f"paper_eval/results/asterixdb_cluster_sf100_nodes_{nodes}.json"

        run_cmd(f"scp sedona-master:/home/ubuntu/results/asterixdb_cluster_sf100_nodes_{nodes}.json {dest_raw}")
        run_cmd(f"cp {dest_raw} {dest_main}")

        # Check for failures if this was the 16-node run
        if nodes == 16 and os.path.exists(dest_raw):
            try:
                with open(dest_raw) as f:
                    data = json.load(f)
                    for item in data:
                        status = item.get("status")
                        q = item.get("query")
                        if status in ["TIMEOUT", "FAILED"]:
                            logging.warning(f"Query {q.upper()} {status} at 16 nodes. Will skip for {node_scales[1:]}.")
                            failed_queries.add(q)
            except Exception as e:
                logging.error(f"Error parsing 16-node results: {e}")

        logging.info(f"Finished evaluation for {nodes} nodes.")

    logging.info("All scalability runs complete! DO NOT poweroff cluster.")

if __name__ == "__main__":
    main()
