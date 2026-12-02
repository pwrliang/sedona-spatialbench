#!/usr/bin/env python3
"""Run ClickHouse Cluster (64N, SF100, optimized) on Q1, Q2, Q3, Q5, Q7 and log exact row counts."""
import concurrent.futures
import json
import os
import subprocess
import sys
import time
from pathlib import Path

for p in [
    Path("/home/ubuntu/spatialbench-queries"),
    Path(__file__).resolve().parent / "spatialbench-queries",
]:
    if p.exists():
        sys.path.insert(0, str(p))
        break
from print_queries import ClickHouseSpatialBenchBenchmark

TABLES = ["building", "customer", "driver", "trip", "vehicle", "zone"]
SEDONA_GT = {
    "q1": {"row_count": 100},
    "q2": {"row_count": 1, "scalar": 53348},
    "q3": {"row_count": 84},
    "q5": {"row_count": 100},
    "q7": {"row_count": 100},
}

OPT_SETTINGS = {
    "max_threads": 16,
    "max_execution_time": 600,
    "join_algorithm": "'grace_hash,hash'",
    "max_bytes_before_external_join": 10000000000,
    "max_bytes_before_external_group_by": 10000000000,
    "distributed_product_mode": "'local'",
}


def start_hdfs():
    print("[HDFS] Starting HDFS and waiting for safemode off...", flush=True)
    env_prefix = "export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64; export HADOOP_HOME=/opt/hadoop; export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH;"
    subprocess.run(["bash", "-lc", f"{env_prefix} start-dfs.sh"], check=False)
    for _ in range(45):
        p = subprocess.run(
            ["bash", "-lc", f"{env_prefix} hdfs dfsadmin -safemode get"],
            capture_output=True, text=True,
        )
        if "OFF" in p.stdout:
            r = subprocess.run(
                ["bash", "-lc", f"{env_prefix} hdfs dfsadmin -report -live"],
                capture_output=True, text=True,
            )
            live = sum(1 for ln in r.stdout.splitlines() if ln.startswith("Name:"))
            print(f"[HDFS] Safemode OFF, live DataNodes = {live}", flush=True)
            if live >= 64:
                return
        time.sleep(3)
    print("[HDFS] Proceeding after wait.", flush=True)


def ensure_clickhouse_node(host):
    cmd = (
        'clickhouse-client --port 9010 -q "SELECT 1" >/dev/null 2>&1 || '
        "(sudo clickhouse start || sudo clickhouse restart)"
    )
    if host == "master":
        p = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=60)
    else:
        p = subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "ConnectTimeout=10", host, cmd],
            capture_output=True, text=True, timeout=60,
        )
    return host, p.returncode == 0, (p.stderr or p.stdout).strip()[:200]


def start_clickhouse_cluster():
    hosts = ["master"] + [f"worker-{i:02d}" for i in range(1, 65)]
    print(f"[CH] Ensuring clickhouse-server is running on all {len(hosts)} nodes...", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        results = list(ex.map(ensure_clickhouse_node, hosts))
    failed = [r for r in results if not r[1]]
    if failed:
        print(f"[CH] WARNING: {len(failed)} nodes reported issues: {failed[:5]}", flush=True)
    for _ in range(15):
        p = subprocess.run(
            ["clickhouse-client", "--port", "9010", "-q", "SELECT count() FROM cluster('spatial_cluster', system.one)"],
            capture_output=True, text=True, timeout=30,
        )
        if p.returncode == 0 and p.stdout.strip().isdigit():
            cnt = int(p.stdout.strip())
            print(f"[CH] spatial_cluster active shards = {cnt}", flush=True)
            if cnt == 64:
                return
        time.sleep(3)
    raise RuntimeError(f"ClickHouse cluster failed to reach 64 active shards: {p.stdout} {p.stderr}")


def init_views():
    sql = "\n".join(
        f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM hdfsCluster('spatial_cluster', 'hdfs://master:9000/data/sf100/{t}/{t}.*.parquet', 'Parquet');"
        for t in TABLES
    )
    p = subprocess.run(
        ["clickhouse-client", "--port", "9010", "--multiquery"],
        input=sql, capture_output=True, text=True, timeout=60,
    )
    if p.returncode != 0:
        raise RuntimeError(f"Failed to create views: {p.stderr}")
    print("[CH] HDFS views initialized for SF100.", flush=True)


def run_query(q_name, sql):
    settings_prefix = "".join(f"SET {k} = {v};\n" for k, v in OPT_SETTINGS.items())
    full_sql = settings_prefix + sql.strip().rstrip(";") + ";"
    t0 = time.perf_counter()
    p = subprocess.run(
        ["clickhouse-client", "--port", "9010", "--multiquery", "--format", "TabSeparated"],
        input=full_sql, capture_output=True, text=True, timeout=600,
    )
    elapsed = round(time.perf_counter() - t0, 3)
    if p.returncode != 0:
        return {
            "query": q_name,
            "status": "FAILED",
            "time_seconds": elapsed,
            "row_count": None,
            "error": p.stderr.strip()[:500],
        }
    lines = [ln for ln in p.stdout.splitlines() if ln.strip() != ""]
    row_count = len(lines)
    sample_first = lines[0] if lines else None
    sample_last = lines[-1] if lines else None
    gt = SEDONA_GT[q_name]
    row_match = row_count == gt["row_count"]
    scalar_val = None
    if q_name == "q2" and lines:
        try:
            scalar_val = int(lines[0].strip())
            row_match = row_match and (scalar_val == gt["scalar"])
        except ValueError:
            row_match = False
    return {
        "query": q_name,
        "status": "SUCCESS",
        "time_seconds": elapsed,
        "row_count": row_count,
        "sedona_gt_rows": gt["row_count"],
        "scalar_value": scalar_val,
        "row_match": row_match,
        "sample_first": sample_first,
        "sample_last": sample_last,
    }


def main():
    os.makedirs("/home/ubuntu/results", exist_ok=True)
    start_hdfs()
    start_clickhouse_cluster()
    init_views()

    queries = ClickHouseSpatialBenchBenchmark().queries()
    out = {"engine": "ClickHouse 26.10.3", "nodes": 64, "sf": 100, "setting": "optimized", "queries": {}}
    for q in ["q1", "q2", "q3", "q5", "q7"]:
        print(f"[CH] Running {q.upper()}...", flush=True)
        res = run_query(q, queries[q])
        out["queries"][q] = res
        print(
            f"  -> {q.upper()}: status={res['status']}, time={res['time_seconds']}s, "
            f"rows={res['row_count']}, match={res.get('row_match')}, first={res.get('sample_first')}",
            flush=True,
        )

    out_path = "/home/ubuntu/results/clickhouse_64n_rowcount_audit.json"
    with open(out_path, "w") as f:
        json.dump(out, f, indent=2)
    print(f"[CH] Saved {out_path}", flush=True)


if __name__ == "__main__":
    main()
