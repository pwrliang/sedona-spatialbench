#!/usr/bin/env python3
"""DL190 Orchestrator for Canonical Query Equivalence Audit & Re-Run on AWS 64N Cluster.

GUARANTEED AWS SHUTDOWN: wrapped in try ... finally: stop_and_verify_aws_cluster(all_ids).
"""

import json
import re
import subprocess
import time
from pathlib import Path

REPO_ROOT = Path("/home/geng.161/sedona-spatialbench")
CLUSTER_JSON = REPO_ROOT / "paper_eval/cluster/setup/cluster_nodes.json"
RUNNERS_DIR = REPO_ROOT / "paper_eval/cluster/runners"
SQL_DIR = REPO_ROOT / "paper_eval/cluster/sql"
RESULTS_DIR = REPO_ROOT / "paper_eval/results"
SSH_CONFIG = Path.home() / ".ssh/config"


def get_all_instance_ids():
    with open(CLUSTER_JSON) as f:
        d = json.load(f)
    master_id = d["master"]["id"]
    all_ids = [master_id] + [w["id"] for w in d["workers"]]
    return master_id, all_ids


def start_aws_cluster(master_id, all_ids):
    print(f"[AWS] Starting all {len(all_ids)} EC2 instances...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "start-instances", "--instance-ids"] + all_ids[i:i+32],
                       check=True, stdout=subprocess.DEVNULL)
    print("[AWS] Waiting for all instances to enter 'running' state...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "wait", "instance-running", "--instance-ids"] + all_ids[i:i+32], check=True)
    master_ip = subprocess.check_output([
        "aws", "ec2", "describe-instances", "--instance-ids", master_id,
        "--query", "Reservations[0].Instances[0].PublicIpAddress", "--output", "text",
    ], text=True).strip()
    print(f"[AWS] All {len(all_ids)} instances running. Master Public IP = {master_ip}", flush=True)

    cfg = SSH_CONFIG.read_text()
    new_cfg = re.sub(r"(Host sedona-master[^\n]*\n\s+HostName\s+)\S+", rf"\g<1>{master_ip}", cfg, count=1)
    SSH_CONFIG.write_text(new_cfg)

    for attempt in range(36):
        p = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no", "sedona-master", "echo OK"],
            capture_output=True, text=True,
        )
        if p.returncode == 0 and "OK" in p.stdout:
            print(f"[AWS] SSH to sedona-master ready (attempt {attempt + 1}).", flush=True)
            return master_ip
        time.sleep(5)
    raise RuntimeError("Timed out waiting for SSH on sedona-master")


def stop_and_verify_aws_cluster(all_ids):
    print("\n" + "=" * 76, flush=True)
    print(f"[AWS SHUTDOWN] Stopping ALL {len(all_ids)} AWS EC2 instances...", flush=True)
    print("=" * 76, flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "stop-instances", "--instance-ids"] + all_ids[i:i+32],
                       check=False, stdout=subprocess.DEVNULL)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "wait", "instance-stopped", "--instance-ids"] + all_ids[i:i+32], check=False)
    states_raw = subprocess.check_output([
        "aws", "ec2", "describe-instances", "--instance-ids"] + all_ids + [
        "--query", "Reservations[].Instances[].State.Name", "--output", "text",
    ], text=True)
    counts = {}
    for st in states_raw.split():
        counts[st] = counts.get(st, 0) + 1
    print(f"[AWS SHUTDOWN VERIFIED] Instance states: {counts}", flush=True)
    if counts.get("running", 0) > 0:
        raise RuntimeError(f"CRITICAL: {counts['running']} AWS instances still running!")


def main():
    master_id, all_ids = get_all_instance_ids()
    try:
        start_aws_cluster(master_id, all_ids)
        print("[UPLOAD] Uploading canonical_queries.py, remote_equiv_audit.py, create_tables_asterixdb.sql...", flush=True)
        for src, dst in [
            (RUNNERS_DIR / "canonical_queries.py", "sedona-master:/home/ubuntu/canonical_queries.py"),
            (RUNNERS_DIR / "remote_equiv_audit.py", "sedona-master:/home/ubuntu/remote_equiv_audit.py"),
            (RUNNERS_DIR / "geomesa_subrun.py", "sedona-master:/home/ubuntu/geomesa_subrun.py"),
            (RUNNERS_DIR / "run_sedona_cluster.py", "sedona-master:/home/ubuntu/run_sedona_cluster.py"),
            (SQL_DIR / "create_tables_asterixdb.sql", "sedona-master:/home/ubuntu/create_tables_asterixdb.sql"),
        ]:
            subprocess.run(["scp", "-q", str(src), dst], check=True)

        # Resume from saved Stage 1 checkpoint (equiv_audit_all.json) if present
        print("[EXEC] Running remote_equiv_audit.py on sedona-master...", flush=True)
        subprocess.run(["ssh", "sedona-master", "/opt/sedona-venv/bin/python3 -u /home/ubuntu/remote_equiv_audit.py"], check=True)

        print("[DOWNLOAD] Fetching equiv_audit_all.json...", flush=True)
        subprocess.run([
            "scp", "-q",
            "sedona-master:/home/ubuntu/results/equiv_audit_all.json",
            str(RESULTS_DIR / "equiv_audit_all.json"),
        ], check=True)
        print(f"[DONE] Saved {RESULTS_DIR / 'equiv_audit_all.json'}", flush=True)
    finally:
        # Always attempt to fetch partial results before shutdown
        subprocess.run([
            "scp", "-q",
            "sedona-master:/home/ubuntu/results/equiv_audit_all.json",
            str(RESULTS_DIR / "equiv_audit_all.json"),
        ], check=False)
        stop_and_verify_aws_cluster(all_ids)


if __name__ == "__main__":
    main()
