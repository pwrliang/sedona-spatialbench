#!/usr/bin/env python3
"""DL190 24/7 Autonomous AWS Master Orchestrator (1 warmup + 5 timed runs for all Section 6 AWS experiments).

Runs detached on DL190 (survives VPN disconnects).
GUARANTEED AWS SHUTDOWN in try ... finally + SIGTERM/SIGINT handlers.
"""
import json
import os
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path("/home/geng.161/sedona-spatialbench")
CLUSTER_JSON = REPO_ROOT / "paper_eval/cluster/setup/cluster_nodes.json"
RUNNERS_DIR = REPO_ROOT / "paper_eval/cluster/runners"
WEAK_DIR = REPO_ROOT / "paper_eval/advanced_thrusts/thrust1_weak_scaling"
DIST_DIR = REPO_ROOT / "paper_eval/advanced_thrusts/thrust6_distribution_sensitivity"
OUT_LOCAL = REPO_ROOT / "paper_eval/results_5run/aws"
LOG_DIR = REPO_ROOT / "paper_eval/logs/5run"
STATUS_FILE = LOG_DIR / "aws_5run_status.json"
SSH_CONFIG = Path.home() / ".ssh/config"

OUT_LOCAL.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)

STATUS = {"started_at": datetime.now(timezone.utc).isoformat(), "stages": {}, "aws_shutdown": None}


def save_status():
    STATUS["updated_at"] = datetime.now(timezone.utc).isoformat()
    STATUS_FILE.write_text(json.dumps(STATUS, indent=2))


def log(msg):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def get_all_instance_ids():
    d = json.loads(CLUSTER_JSON.read_text())
    master_id = d["master"]["id"]
    return master_id, [master_id] + [w["id"] for w in d["workers"]]


def start_aws_cluster(master_id, all_ids):
    log(f"[AWS] Starting all {len(all_ids)} EC2 instances...")
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "start-instances", "--instance-ids"] + all_ids[i:i+32],
                       check=True, stdout=subprocess.DEVNULL)
    for i in range(0, len(all_ids), 32):
        subprocess.run(["aws", "ec2", "wait", "instance-running", "--instance-ids"] + all_ids[i:i+32], check=True)
    master_ip = subprocess.check_output([
        "aws", "ec2", "describe-instances", "--instance-ids", master_id,
        "--query", "Reservations[0].Instances[0].PublicIpAddress", "--output", "text",
    ], text=True).strip()
    log(f"[AWS] All {len(all_ids)} instances running. Master Public IP = {master_ip}")

    cfg = SSH_CONFIG.read_text()
    new_cfg = re.sub(r"(Host sedona-master[^\n]*\n\s+HostName\s+)\S+", rf"\g<1>{master_ip}", cfg, count=1)
    SSH_CONFIG.write_text(new_cfg)

    for attempt in range(40):
        p = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no", "sedona-master", "echo OK"],
            capture_output=True, text=True,
        )
        if p.returncode == 0 and "OK" in p.stdout:
            log(f"[AWS] SSH ready (attempt {attempt + 1}).")
            return master_ip
        time.sleep(5)
    raise RuntimeError("Timed out waiting for SSH to sedona-master")


def stop_and_verify_aws_cluster(all_ids):
    log("=" * 72)
    log(f"[AWS SHUTDOWN] Stopping ALL {len(all_ids)} AWS EC2 instances...")
    log("=" * 72)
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
    log(f"[AWS SHUTDOWN VERIFIED] Instance states: {counts}")
    STATUS["aws_shutdown"] = counts
    save_status()


def rsh(cmd, check=False):
    log(f"[REMOTE] {cmd[:140]}")
    p = subprocess.run(
        ["ssh", "-o", "ServerAliveInterval=30", "-o", "ServerAliveCountMax=10", "sedona-master", cmd],
        check=check,
    )
    return p.returncode


def sync_results_from_master():
    subprocess.run(
        ["rsync", "-az", "sedona-master:/home/ubuntu/results_5run/", str(OUT_LOCAL) + "/"],
        check=False,
    )
    subprocess.run(
        ["rsync", "-az", "sedona-master:/home/ubuntu/results/", str(OUT_LOCAL / "raw_results") + "/"],
        check=False,
    )


def upload_updated_scripts():
    rsh("mkdir -p /home/ubuntu/results_5run /home/ubuntu/results /home/ubuntu/logs")
    files = [
        RUNNERS_DIR / "canonical_queries.py",
        RUNNERS_DIR / "run_sedona_cluster.py",
        RUNNERS_DIR / "run_trino_cluster.py",
        RUNNERS_DIR / "run_clickhouse_cluster.py",
        RUNNERS_DIR / "run_geomesa_cluster.py",
        RUNNERS_DIR / "run_asterixdb_cluster.py",
        RUNNERS_DIR / "remote_asterixdb_def_opt.py",
        RUNNERS_DIR / "run_sedona_scalability.py",
        RUNNERS_DIR / "run_trino_scalability.py",
        RUNNERS_DIR / "run_clickhouse_scalability.py",
        RUNNERS_DIR / "run_geomesa_scalability.py",
        RUNNERS_DIR / "run_asterixdb_scalability.py",
        RUNNERS_DIR / "remote_asterixdb_scale.py",
        RUNNERS_DIR / "remote_trino_dist_q6.py",
        RUNNERS_DIR / "remote_asterixdb_dist_q6_q2.py",
        WEAK_DIR / "remote_weak_scaling.py",
        DIST_DIR / "remote_dist_sens_sf100.py",
    ]
    subprocess.run(["scp", "-q"] + [str(f) for f in files] + ["sedona-master:/home/ubuntu/"], check=True)
    log(f"[UPLOAD] Uploaded {len(files)} updated 5-run scripts to sedona-master:/home/ubuntu/")


def run_stage(name, fn):
    log(f"================ STAGE START: {name} ================")
    STATUS["stages"][name] = {"status": "running", "started_at": datetime.now(timezone.utc).isoformat()}
    save_status()
    try:
        fn()
        STATUS["stages"][name]["status"] = "completed"
    except Exception as e:
        log(f"[STAGE ERROR] {name}: {e}")
        STATUS["stages"][name]["status"] = f"error: {e}"
    finally:
        STATUS["stages"][name]["finished_at"] = datetime.now(timezone.utc).isoformat()
        sync_results_from_master()
        save_status()
        log(f"================ STAGE END: {name} ================")


def stage_hdfs():
    rsh(
        "bash -lc 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64; export HADOOP_HOME=/opt/hadoop; "
        "export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH; start-dfs.sh; "
        "for i in $(seq 1 45); do hdfs dfsadmin -safemode get | grep -q OFF && break; sleep 3; done; "
        "hdfs dfsadmin -safemode leave || true'"
    )


def stage_sedona():
    jars = "/opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar"
    rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    for setting in ["default", "optimized"]:
        rsh(
            f"python3 -u /home/ubuntu/run_sedona_cluster.py --sf 100 --setting {setting} "
            f"--warmup 1 --runs 5 --timeout 1800 --jars {jars} "
            f"--output /home/ubuntu/results_5run/sedona_cluster_sf100_{setting}.json"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        rsh(
            f"python3 -u /home/ubuntu/run_sedona_scalability.py --nodes {n} "
            f"--queries q1,q3,q4,q5,q7 --warmup 1 --runs 5 --timeout 900 --jars {jars} "
            f"--output-dir /home/ubuntu/results_5run"
        )
    rsh("python3 -u /home/ubuntu/remote_weak_scaling.py --engine sedona --nodes 1,2,4,8,16,32,64 --warmup 1 --runs 5 --timeout 900")
    rsh("cp -f /home/ubuntu/results/weak_scalability_sedona_64n.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    rsh("python3 -u /home/ubuntu/remote_dist_sens_sf100.py")
    rsh("cp -f /home/ubuntu/results/distribution_sensitivity_sf100_cluster.json /home/ubuntu/results_5run/sedona_dist_sens_sf100.json 2>/dev/null || true")
    rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def stage_geomesa():
    rsh("/opt/spark/sbin/start-all.sh && sleep 8")
    for setting in ["default", "optimized"]:
        rsh(
            f"python3 -u /home/ubuntu/run_geomesa_cluster.py --scale-factor 100 --setting {setting} "
            f"--warmup 1 --iterations 5 --timeout 1800 --output-dir /home/ubuntu/results_5run"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        rsh(
            f"python3 -u /home/ubuntu/run_geomesa_scalability.py --nodes {n} "
            f"--queries q1,q3,q7 --warmup 1 --runs 5 --timeout 900 --output-dir /home/ubuntu/results_5run"
        )
    rsh("/opt/spark/sbin/stop-all.sh && sleep 5")


def stage_trino():
    # Start coordinator + all 64 workers
    rsh(
        "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart || true; "
        "for w in $(cat /opt/spark/conf/workers); do ssh -o StrictHostKeyChecking=no $w "
        "'export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart' >/dev/null 2>&1 & done; wait; sleep 15"
    )
    for setting in ["default", "optimized"]:
        rsh(
            f"python3 -u /home/ubuntu/run_trino_cluster.py --scale-factor 100 --setting {setting} "
            f"--warmup 1 --iterations 5 --timeout 1800 --trino-cli /home/ubuntu/trino/trino "
            f"--output-dir /home/ubuntu/results_5run"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        rsh(
            f"python3 -u /home/ubuntu/run_trino_scalability.py --nodes {n} "
            f"--queries q1,q3,q4,q5,q7 --warmup 1 --runs 5 --timeout 900 "
            f"--output-dir /home/ubuntu/results_5run"
        )
    rsh("cp /opt/spark/conf/workers /home/ubuntu/trino_workers.txt && python3 -u /home/ubuntu/remote_weak_scaling.py --engine trino --nodes 1,2,4,8,16,32,64 --warmup 1 --runs 5 --timeout 900")
    rsh("cp -f /home/ubuntu/results/weak_scalability_trino_64n.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    rsh("python3 -u /home/ubuntu/remote_trino_dist_q6.py")
    rsh("cp -f /home/ubuntu/results/trino_dist_q6_canonical.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    # Stop Trino on master + workers
    rsh(
        "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop || true; "
        "for w in $(cat /opt/spark/conf/workers); do ssh -o StrictHostKeyChecking=no $w "
        "'export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop' >/dev/null 2>&1 & done; wait; sleep 5"
    )


def stage_clickhouse():
    rsh(
        "sudo clickhouse start || sudo clickhouse restart || true; "
        "for i in $(seq -w 1 64); do ssh -o StrictHostKeyChecking=no worker-$i 'sudo clickhouse start || sudo clickhouse restart' >/dev/null 2>&1 & done; wait; sleep 10"
    )
    for setting in ["default", "optimized"]:
        rsh(
            f"python3 -u /home/ubuntu/run_clickhouse_cluster.py --scale-factor 100 --setting {setting} "
            f"--warmup 1 --iterations 5 --timeout 1800 --output-dir /home/ubuntu/results_5run"
        )
    for n in [64, 32, 16, 8, 4, 2, 1]:
        rsh(
            f"python3 -u /home/ubuntu/run_clickhouse_scalability.py --nodes {n} "
            f"--queries q1,q3,q5,q7 --warmup 1 --runs 5 --timeout 900 --output-dir /home/ubuntu/results_5run"
        )
    rsh(
        "sudo clickhouse stop || true; "
        "for i in $(seq -w 1 64); do ssh -o StrictHostKeyChecking=no worker-$i 'sudo clickhouse stop' >/dev/null 2>&1 & done; wait; sleep 5"
    )


def stage_asterixdb():
    rsh("python3 -u /home/ubuntu/remote_asterixdb_def_opt.py")
    rsh("cp -f /home/ubuntu/results/asterixdb_master_def_opt.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    rsh("python3 -u /home/ubuntu/remote_asterixdb_scale.py")
    rsh("cp -f /home/ubuntu/results/asterixdb_master_scale.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    rsh("python3 -u /home/ubuntu/remote_asterixdb_dist_q6_q2.py")
    rsh("cp -f /home/ubuntu/results/asterixdb_dist_q6_q2.json /home/ubuntu/results_5run/ 2>/dev/null || true")
    rsh("curl -s -X POST http://master:19002/admin/shutdown?all=true >/dev/null 2>&1 || true")


def main():
    master_id, all_ids = get_all_instance_ids()

    def _sig_handler(signum, frame):
        log(f"[SIGNAL] Caught signal {signum}; initiating clean AWS shutdown...")
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    save_status()
    try:
        start_aws_cluster(master_id, all_ids)
        upload_updated_scripts()
        run_stage("hdfs", stage_hdfs)
        run_stage("sedona", stage_sedona)
        run_stage("geomesa", stage_geomesa)
        run_stage("trino", stage_trino)
        run_stage("clickhouse", stage_clickhouse)
        run_stage("asterixdb", stage_asterixdb)
    finally:
        sync_results_from_master()
        stop_and_verify_aws_cluster(all_ids)
        log("ALL AWS 5-RUN STAGES FINISHED AND CLUSTER SHUT DOWN.")


if __name__ == "__main__":
    main()
