#!/usr/bin/env python3
"""DL190 Orchestrator to test Apache AsterixDB master (0.9.10-SNAPSHOT) on AWS 64N.
GUARANTEED AWS SHUTDOWN in try ... finally.
"""
import json
import re
import subprocess
import time
from pathlib import Path

REPO_ROOT = Path("/home/geng.161/sedona-spatialbench")
CLUSTER_JSON = REPO_ROOT / "paper_eval/cluster/setup/cluster_nodes.json"
SQL_DIR = REPO_ROOT / "paper_eval/cluster/sql"
RESULTS_DIR = REPO_ROOT / "paper_eval/results"
SSH_CONFIG = Path.home() / ".ssh/config"

ASTERIX_ZIP = Path("/local/scratch/liang/asterixdb-master/asterixdb/asterix-server/target/asterix-server-0.9.10-SNAPSHOT-binary-assembly.zip")
JDK21_TAR = Path("/local/scratch/liang/tools/jdk21_portable.tar.gz")
REMOTE_SCRIPT = Path("/home/geng.161/sedona-spatialbench/paper_eval/cluster/runners/remote_asterixdb_master_test.py")


def get_all_instance_ids():
    with open(CLUSTER_JSON) as f:
        d = json.load(f)
    master_id = d["master"]["id"]
    return master_id, [master_id] + [w["id"] for w in d["workers"]]


def start_aws_cluster(master_id, all_ids):
    print(f"[AWS] Starting all {len(all_ids)} EC2 instances...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "start-instances", "--instance-ids"] + all_ids[i:i+32],
                       check=True, stdout=subprocess.DEVNULL)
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
        p = subprocess.run(["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no", "sedona-master", "echo OK"],
                           capture_output=True, text=True)
        if p.returncode == 0 and "OK" in p.stdout:
            print(f"[AWS] SSH ready (attempt {attempt + 1}).", flush=True)
            return master_ip
        time.sleep(5)
    raise RuntimeError("Timed out waiting for SSH")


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


def main():
    # Ensure portable jdk21 tarball exists on DL190
    if not JDK21_TAR.exists():
        print("[PREP] Packaging portable jdk-21 tarball...", flush=True)
        subprocess.run(["tar", "-czf", str(JDK21_TAR), "-C", "/local/scratch/liang/tools", "jdk-21"], check=True)

    master_id, all_ids = get_all_instance_ids()
    try:
        start_aws_cluster(master_id, all_ids)
        print("[UPLOAD] Uploading updated remote_asterixdb_master_test.py (zip & jdk21 already on master)...", flush=True)
        for src, dst in [
            (REMOTE_SCRIPT, "sedona-master:/home/ubuntu/remote_asterixdb_master_test.py"),
            (SQL_DIR / "create_tables_asterixdb.sql", "sedona-master:/home/ubuntu/create_tables_asterixdb.sql"),
        ]:
            subprocess.run(["scp", "-q", str(src), dst], check=True)

        print("[EXEC] Running remote_asterixdb_master_test.py on sedona-master...", flush=True)
        subprocess.run(["ssh", "sedona-master", "python3 -u /home/ubuntu/remote_asterixdb_master_test.py"], check=True)
    finally:
        subprocess.run(["scp", "-q", "sedona-master:/home/ubuntu/results/asterixdb_master_64n.json",
                        str(RESULTS_DIR / "asterixdb_master_64n.json")], check=False)
        stop_and_verify_aws_cluster(all_ids)


if __name__ == "__main__":
    main()
