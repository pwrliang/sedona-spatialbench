#!/usr/bin/env python3
"""
Single-query AWS 64-Node Cluster Orchestrator (runs on DL190):
Runs ONLY Apache Sedona (64N, SF=100, optimized settings) on dist=diagonal, query=Q6
with a hard 1800s (30-minute) watchdog timeout, reusing HDFS /data/dist_sens_sf100/diagonal/trip.

Updates ONLY:
  - timeout_seconds -> 1800
  - distributions.diagonal.engines.sedona.q6
in paper_eval/results/distribution_sensitivity_sf100_cluster.json.

CRITICAL SAFETY GUARANTEE:
The entire AWS lifecycle is wrapped in `try ... finally:` so that ALL 65 AWS EC2
instances are AUTOMATICALLY stopped and verified stopped via AWS CLI immediately
once this single query finishes, hits 1800s, or encounters any error.
"""

import json
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
CLUSTER_JSON = REPO_ROOT / "paper_eval" / "cluster" / "setup" / "cluster_nodes.json"
REMOTE_SCRIPT = Path(__file__).resolve().parent / "remote_sedona_diagonal_q6_1800s.py"
RESULTS_OUT = REPO_ROOT / "paper_eval" / "results" / "distribution_sensitivity_sf100_cluster.json"
SSH_CONFIG = Path.home() / ".ssh" / "config"

HARD_TIMEOUT_SEC = 1800
LOCAL_SSH_SAFETY_TIMEOUT = HARD_TIMEOUT_SEC + 360  # 1800s query + 6 min overhead


def get_all_instance_ids() -> tuple[str, list[str]]:
    with open(CLUSTER_JSON) as f:
        d = json.load(f)
    master_id = d["master"]["id"]
    all_ids = [master_id] + [w["id"] for w in d["workers"]]
    return master_id, all_ids


def start_aws_cluster(master_id: str, all_ids: list[str]) -> str:
    print(f"[AWS] Starting all {len(all_ids)} EC2 instances...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(
            ["aws", "ec2", "start-instances", "--instance-ids"] + all_ids[i : i + 32],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    print("[AWS] Waiting for all instances to enter 'running' state...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(
            ["aws", "ec2", "wait", "instance-running", "--instance-ids"] + all_ids[i : i + 32],
            check=True,
        )
    master_ip = subprocess.check_output(
        [
            "aws",
            "ec2",
            "describe-instances",
            "--instance-ids",
            master_id,
            "--query",
            "Reservations[0].Instances[0].PublicIpAddress",
            "--output",
            "text",
        ],
        text=True,
    ).strip()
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
            capture_output=True,
            text=True,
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
        subprocess.run(
            ["aws", "ec2", "stop-instances", "--instance-ids"] + all_ids[i : i + 32],
            check=False,
            stdout=subprocess.DEVNULL,
        )
    print("[AWS SHUTDOWN] Waiting for all instances to reach 'stopped' state...", flush=True)
    for i in range(0, len(all_ids), 32):
        subprocess.run(
            ["aws", "ec2", "wait", "instance-stopped", "--instance-ids"] + all_ids[i : i + 32],
            check=False,
        )
    states_raw = subprocess.check_output(
        [
            "aws",
            "ec2",
            "describe-instances",
            "--instance-ids",
        ]
        + all_ids
        + [
            "--query",
            "Reservations[].Instances[].State.Name",
            "--output",
            "text",
        ],
        text=True,
    )
    counts = {}
    for st in states_raw.split():
        counts[st] = counts.get(st, 0) + 1
    print(f"[AWS SHUTDOWN VERIFIED] Instance states: {counts}", flush=True)
    if counts.get("running", 0) > 0 or counts.get("stopped", 0) != len(all_ids):
        raise RuntimeError(f"CRITICAL: Not all {len(all_ids)} AWS instances are stopped! States: {counts}")


def update_results_json(q6_result: dict):
    with open(RESULTS_OUT) as f:
        data = json.load(f)
    data["timeout_seconds"] = HARD_TIMEOUT_SEC
    data["distributions"]["diagonal"]["engines"]["sedona"]["q6"] = q6_result
    with open(RESULTS_OUT, "w") as f:
        json.dump(data, f, indent=2)
    print(f"[UPDATED] {RESULTS_OUT}", flush=True)
    print(f"[UPDATED] timeout_seconds = {data['timeout_seconds']}", flush=True)
    print(f"[UPDATED] diagonal -> sedona -> q6 = {q6_result}", flush=True)


def main():
    master_id, all_ids = get_all_instance_ids()
    tmp_result = REPO_ROOT / "paper_eval" / "results" / "_tmp_sedona_diagonal_q6_1800s.json"

    def _sig_handler(signum, frame):
        raise KeyboardInterrupt(f"Received signal {signum}")

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    q6_result = None
    try:
        start_aws_cluster(master_id, all_ids)

        print("[UPLOAD] Copying remote_sedona_diagonal_q6_1800s.py to sedona-master...", flush=True)
        subprocess.run(
            ["scp", "-q", str(REMOTE_SCRIPT), "sedona-master:/home/ubuntu/remote_sedona_diagonal_q6_1800s.py"],
            check=True,
        )
        subprocess.run(
            ["ssh", "sedona-master", "chmod +x /home/ubuntu/remote_sedona_diagonal_q6_1800s.py && rm -f /home/ubuntu/results/sedona_diagonal_q6_1800s.json"],
            check=True,
        )

        print(f"[EXEC] Launching Sedona 64N dist=diagonal Q6 (hard timeout={HARD_TIMEOUT_SEC}s)...", flush=True)
        try:
            subprocess.run(
                [
                    "ssh",
                    "-o",
                    "ServerAliveInterval=30",
                    "-o",
                    "ServerAliveCountMax=10",
                    "sedona-master",
                    "/opt/sedona-venv/bin/python3 -u /home/ubuntu/remote_sedona_diagonal_q6_1800s.py",
                ],
                check=True,
                timeout=LOCAL_SSH_SAFETY_TIMEOUT,
            )
        except subprocess.TimeoutExpired:
            print(
                f"[LOCAL WATCHDOG] SSH exceeded safety timeout ({LOCAL_SSH_SAFETY_TIMEOUT}s) -> recording TIMEOUT.",
                flush=True,
            )
            q6_result = {
                "status": "TIMEOUT",
                "time_seconds": None,
                "error": f"Exceeded {HARD_TIMEOUT_SEC}s timeout",
            }

        if q6_result is None:
            print("[DOWNLOAD] Fetching result JSON from sedona-master...", flush=True)
            subprocess.run(
                [
                    "scp",
                    "-q",
                    "sedona-master:/home/ubuntu/results/sedona_diagonal_q6_1800s.json",
                    str(tmp_result),
                ],
                check=True,
            )
            with open(tmp_result) as f:
                q6_result = json.load(f)
            tmp_result.unlink(missing_ok=True)

        update_results_json(q6_result)

    finally:
        stop_and_verify_aws_cluster(all_ids)


if __name__ == "__main__":
    main()
