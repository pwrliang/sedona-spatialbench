#!/usr/bin/env python3
"""
Thrust 1: Weak Scalability Sweep Orchestrator (1 to 64 Workers on AWS Cluster).
Deploys remote_weak_scaling.py to sedona-master, runs weak scaling for Apache Sedona
and Trino across N in {1, 2, 4, 8, 16, 32, 64} (constant SF = 6.25 / worker = 37.5M rows/worker),
and downloads results to paper_eval/results/.
"""
import argparse
import subprocess
from pathlib import Path

THIS_DIR = Path(__file__).resolve().parent
RESULTS_DIR = THIS_DIR.parent.parent / "results"

def main():
    parser = argparse.ArgumentParser(description="Orchestrate Weak Scalability Sweep (1 to 64 Nodes)")
    parser.add_argument("--engine", choices=["sedona", "trino", "both"], default="both")
    parser.add_argument("--nodes", default="1,2,4,8,16,32,64")
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--master-host", default="sedona-master")
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    remote_script = THIS_DIR / "remote_weak_scaling.py"
    subprocess.run(["scp", str(remote_script), f"{args.master_host}:/home/ubuntu/run_weak_scalability_64n.py"], check=True)

    cmd = [
        "ssh", args.master_host,
        f"/opt/sedona-venv/bin/python3 -u /home/ubuntu/run_weak_scalability_64n.py --engine {args.engine} --nodes {args.nodes} --timeout {args.timeout}"
    ]
    subprocess.run(cmd, check=True)

    if args.engine in ("sedona", "both"):
        subprocess.run(["scp", f"{args.master_host}:/home/ubuntu/results/weak_scalability_sedona_64n.json", str(RESULTS_DIR / "weak_scalability_sedona_64n.json")], check=True)
    if args.engine in ("trino", "both"):
        subprocess.run(["scp", f"{args.master_host}:/home/ubuntu/results/weak_scalability_trino_64n.json", str(RESULTS_DIR / "weak_scalability_trino_64n.json")], check=True)

if __name__ == "__main__":
    main()
