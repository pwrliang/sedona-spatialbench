#!/usr/bin/env python3
"""
Orchestrates the 32-node and 64-node scalability benchmark experiments across
all distributed databases (ClickHouse, Apache Sedona, LocationTech GeoMesa, Trino),
synchronizes result artifacts to the local repository, updates scalability plots,
and automatically shuts down all 65 AWS EC2 instances to stop billing.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent.parent
CLUSTER_JSON = BASE_DIR / "paper_eval" / "cluster" / "setup" / "cluster_nodes.json"
RESULTS_DIR = BASE_DIR / "paper_eval" / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

def wait_for_active_clickhouse_32():
    print("Checking if ClickHouse 32-node run is currently active...")
    while True:
        proc = subprocess.run(
            ["ssh", "sedona-master", "ps -ef | grep run_clickhouse_scalability.py | grep -v grep | wc -l"],
            capture_output=True, text=True
        )
        count = int(proc.stdout.strip() or "0")
        if count == 0:
            print("ClickHouse 32-node run has finished.")
            break
        print(f"Waiting for ClickHouse 32-node run to finish (active processes: {count})...")
        time.sleep(15)

def run_remaining_scalability_suite():
    print("Launching full expanded scalability suite on master (32 & 64 nodes)...")
    cmd = ["ssh", "sedona-master", "python3 /home/ubuntu/run_all_expanded_scalability.py"]
    proc = subprocess.run(cmd)
    if proc.returncode != 0:
        print(f"Warning: master runner exited with code {proc.returncode}")
    else:
        print("All expanded scalability benchmark runs completed successfully on master!")

def sync_results_locally():
    print("Downloading all scalability results from master to paper_eval/results/...")
    cmd = [
        "scp", "-q",
        "sedona-master:/home/ubuntu/results/*_nodes_*.json",
        str(RESULTS_DIR) + "/"
    ]
    subprocess.run(cmd, check=True)
    print("Downloaded result files:")
    for f in sorted(RESULTS_DIR.glob("*_nodes_*.json")):
        print(f"  - {f.name} ({f.stat().st_size} bytes)")

def regenerate_plots():
    print("Regenerating scalability plots with 32 and 64 node curves...")
    plot_script = BASE_DIR / "paper_eval" / "visualization" / "generate_scalability_plots.py"
    subprocess.run(["python3", str(plot_script)], check=True)
    print("Scalability plots regenerated successfully!")

def shutdown_all_ec2_instances():
    print("==========================================================================")
    print("=== SHUTTING DOWN ALL 65 AWS EC2 INSTANCES TO ELIMINATE BILLING CHARGES ===")
    print("==========================================================================")
    with open(CLUSTER_JSON) as f:
        cluster = json.load(f)
    all_ids = [cluster["master"]["id"]] + [w["id"] for w in cluster["workers"]]
    print(f"Stopping {len(all_ids)} instances: master ({cluster['master']['id']}) + {len(cluster['workers'])} workers...")
    
    # Run AWS CLI stop-instances in batches of 32
    for i in range(0, len(all_ids), 32):
        batch = all_ids[i:i+32]
        subprocess.check_call(["aws", "ec2", "stop-instances", "--instance-ids"] + batch)
    print("All 65 instances have received stop command successfully!")

def main():
    t0 = time.time()
    wait_for_active_clickhouse_32()
    run_remaining_scalability_suite()
    sync_results_locally()
    regenerate_plots()
    shutdown_all_ec2_instances()
    elapsed = time.time() - t0
    print(f"\nALL ACTIONS COMPLETED IN {elapsed/60:.2f} MINUTES. CLUSTER IS SAFELY STOPPED.")

if __name__ == "__main__":
    main()
