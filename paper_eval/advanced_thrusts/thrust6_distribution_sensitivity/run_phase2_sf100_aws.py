#!/usr/bin/env python3
"""
Phase 2 Orchestrator (runs on DL190 -> controls 64-Node AWS Cluster):
Distributed Distribution Sensitivity (SF=100, 600M trips).

CRITICAL SAFETY GUARANTEE:
The entire AWS lifecycle is wrapped in `try ... finally:` so that ALL 65 AWS EC2
instances are AUTOMATICALLY stopped and verified stopped via AWS CLI even if any
step fails or raises an exception.
"""

import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
CLUSTER_JSON = REPO_ROOT / "paper_eval" / "cluster" / "setup" / "cluster_nodes.json"
CLI_BIN = REPO_ROOT / "target" / "release" / "spatialbench-cli"
REMOTE_SCRIPT = Path(__file__).resolve().parent / "remote_dist_sens_sf100.py"
RESULTS_DIR = REPO_ROOT / "paper_eval" / "results"
RESULTS_OUT = RESULTS_DIR / "distribution_sensitivity_sf100_cluster.json"
SSH_CONFIG = Path.home() / ".ssh" / "config"

TARGET_QUERIES = ["q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8"]


def get_all_instance_ids() -> tuple[str, list[str]]:
    with open(CLUSTER_JSON) as f:
        d = json.load(f)
    master_id = d["master"]["id"]
    all_ids = [master_id] + [w["id"] for w in d["workers"]]
    return master_id, all_ids


def start_aws_cluster(master_id: str, all_ids: list[str]) -> str:
    print(f"[AWS] Starting all {len(all_ids)} EC2 instances...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "start-instances", "--instance-ids"] + all_ids[i:i+32],
                       check=True, stdout=subprocess.DEVNULL)
    print("[AWS] Waiting for all instances to enter 'running' state...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "wait", "instance-running", "--instance-ids"] + all_ids[i:i+32],
                       check=True)
    master_ip = subprocess.check_output([
        "aws", "ec2", "describe-instances",
        "--instance-ids", master_id,
        "--query", "Reservations[0].Instances[0].PublicIpAddress",
        "--output", "text",
    ], text=True).strip()
    print(f"[AWS] All {len(all_ids)} instances running. Master Public IP = {master_ip}", flush=True)

    # Update ~/.ssh/config sedona-master HostName
    cfg = SSH_CONFIG.read_text()
    new_cfg = re.sub(
        r"(Host sedona-master[^\n]*\n\s+HostName\s+)\S+",
        rf"\g<1>{master_ip}",
        cfg,
        count=1,
    )
    SSH_CONFIG.write_text(new_cfg)

    # Wait until SSH is accepting connections
    for attempt in range(30):
        p = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no", "sedona-master", "echo OK"],
            capture_output=True, text=True,
        )
        if p.returncode == 0 and "OK" in p.stdout:
            print(f"[AWS] SSH to sedona-master ready (attempt {attempt + 1}).", flush=True)
            return master_ip
        time.sleep(5)
    raise RuntimeError("Timed out waiting for SSH on sedona-master")


def stop_and_verify_aws_cluster(all_ids: list[str]):
    print("\n" + "=" * 76, flush=True)
    print(f"[AWS SHUTDOWN] Stopping ALL {len(all_ids)} AWS EC2 instances (try/finally)...", flush=True)
    print("=" * 76, flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "stop-instances", "--instance-ids"] + all_ids[i:i+32],
                       check=False, stdout=subprocess.DEVNULL)
    print("[AWS SHUTDOWN] Waiting for all instances to reach 'stopped' state...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "wait", "instance-stopped", "--instance-ids"] + all_ids[i:i+32],
                       check=False)
    states_raw = subprocess.check_output([
        "aws", "ec2", "describe-instances",
        "--instance-ids"] + all_ids + [
        "--query", "Reservations[].Instances[].State.Name",
        "--output", "text",
    ], text=True)
    counts = {}
    for st in states_raw.split():
        counts[st] = counts.get(st, 0) + 1
    print(f"[AWS SHUTDOWN VERIFIED] Instance states: {counts}", flush=True)
    if counts.get("running", 0) > 0:
        raise RuntimeError(f"CRITICAL: {counts['running']} AWS instances still running!")


def load_existing_hierthomas_64n() -> dict:
    """Reuse existing 64-node Table 4 timings for hierarchicalthomas."""
    out = {}
    for eng in ["sedona", "trino"]:
        fpath = RESULTS_DIR / f"{eng}_cluster_sf100_optimized_nodes_64.json"
        out[eng] = {}
        if fpath.exists():
            with open(fpath) as f:
                arr = json.load(f)
            for item in arr:
                q = item["query"].lower()
                if q in TARGET_QUERIES:
                    out[eng][q] = {
                        "status": item.get("status"),
                        "time_seconds": item.get("mean"),
                        "source": fpath.name,
                    }
    return out


def main():
    master_id, all_ids = get_all_instance_ids()
    remote_tmp = RESULTS_DIR / "_tmp_dist_sens_sf100_new4.json"

    try:
        start_aws_cluster(master_id, all_ids)

        print("[UPLOAD] Copying spatialbench-cli and remote_dist_sens_sf100.py to sedona-master...", flush=True)
        subprocess.run(["scp", "-q", str(CLI_BIN), "sedona-master:/home/ubuntu/spatialbench-cli"], check=True)
        subprocess.run(["scp", "-q", str(REMOTE_SCRIPT), "sedona-master:/home/ubuntu/remote_dist_sens_sf100.py"], check=True)
        subprocess.run(["ssh", "sedona-master", "chmod +x /home/ubuntu/spatialbench-cli /home/ubuntu/remote_dist_sens_sf100.py"], check=True)

        print("[EXEC] Launching remote SF=100 64N distribution sensitivity runner on sedona-master...", flush=True)
        subprocess.run([
            "ssh", "sedona-master",
            "/opt/sedona-venv/bin/python3 -u /home/ubuntu/remote_dist_sens_sf100.py",
        ], check=True)

        print("[DOWNLOAD] Fetching results from sedona-master...", flush=True)
        subprocess.run([
            "scp", "-q",
            "sedona-master:/home/ubuntu/results/distribution_sensitivity_sf100_cluster_new4.json",
            str(remote_tmp),
        ], check=True)

        with open(remote_tmp) as f:
            new4 = json.load(f)
        remote_tmp.unlink(missing_ok=True)

        final_payload = {
            "benchmark": "spatialbench_distribution_sensitivity_sf100_cluster",
            "scale_factor": 100,
            "trips_rows": 600000000,
            "cluster": "AWS EC2 64 Worker Nodes + 1 Master (512 vCPUs, 2 TB RAM)",
            "timeout_seconds": 600,
            "queries": TARGET_QUERIES,
            "engines": ["sedona", "trino"],
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "distributions": {
                **new4.get("distributions", {}),
                "hierarchicalthomas": {
                    "label": "Hierarchical Thomas",
                    "generation_seconds": 0.0,
                    "reused_from": "paper_eval/results/{sedona,trino}_cluster_sf100_optimized_nodes_64.json",
                    "engines": load_existing_hierthomas_64n(),
                },
            },
        }
        with open(RESULTS_OUT, "w") as f:
            json.dump(final_payload, f, indent=2)
        print(f"[PHASE 2 SAVED] {RESULTS_OUT}", flush=True)

    finally:
        stop_and_verify_aws_cluster(all_ids)

    # Print summary table
    if RESULTS_OUT.exists():
        with open(RESULTS_OUT) as f:
            summary = json.load(f)
        print("\n| Distribution | Engine | " + " | ".join(q.upper() for q in TARGET_QUERIES) + " |")
        print("| :--- | :--- | " + " | ".join(":---:" for _ in TARGET_QUERIES) + " |")
        for dist_key in ["uniform", "normal", "diagonal", "sierpinski", "hierarchicalthomas"]:
            d = summary["distributions"].get(dist_key, {})
            for eng, label in [("sedona", "Apache Sedona (64N)"), ("trino", "Trino 484 (64N)")]:
                cells = []
                for q in TARGET_QUERIES:
                    r = d.get("engines", {}).get(eng, {}).get(q, {})
                    if str(r.get("status", "")).upper() == "SUCCESS" and r.get("time_seconds") is not None:
                        cells.append(f"{r['time_seconds']:.2f}s")
                    else:
                        cells.append(str(r.get("status", "FAIL")).upper())
                print(f"| {d.get('label', dist_key)} | {label} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
