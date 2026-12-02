#!/usr/bin/env python3
import argparse
import json
import statistics
import logging
import os
import subprocess
import sys
import time
from datetime import datetime

# Trino Queries
from run_trino_cluster import QUERIES

def set_trino_cluster_size(num_nodes, workers_file, trino_server, trino_cli, host="127.0.0.1", port=8085, trino_job_dir=None, timeout=120):
    logging.info(f'Configuring Trino cluster to {num_nodes} worker nodes...')
    if not os.path.exists(workers_file):
        logging.error(f'Workers file not found: {workers_file}')
        return False

    with open(workers_file) as f:
        all_workers = [line.strip() for line in f if line.strip() and not line.startswith('#')]

    target_workers = all_workers[:num_nodes]
    other_workers = all_workers[num_nodes:]

    # 1. Stop other workers
    for w in other_workers:
        stop_cmd = f"ssh -o StrictHostKeyChecking=no {w} 'export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop 2>/dev/null || true' &"
        subprocess.run(stop_cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run("wait", shell=True)
    time.sleep(2)

    # 2. Start target workers
    for w in target_workers:
        start_cmd = f"ssh -o StrictHostKeyChecking=no {w} 'export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart 2>/dev/null || true' &"
        subprocess.run(start_cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run("wait", shell=True)

    # 3. Poll Trino coordinator until num_nodes are active
    start_t = time.time()
    while time.time() - start_t < timeout:
        env = os.environ.copy()
        env['JAVA_HOME'] = '/home/ubuntu/trino/jdk-25.0.5+8'
        check_cmd = [trino_cli, '--server', f'http://{host}:{port}', '--output-format', 'CSV', '--execute', "SELECT count(*) FROM system.runtime.nodes WHERE coordinator = false AND state = 'active'"]
        res = subprocess.run(check_cmd, capture_output=True, text=True, env=env)
        if res.returncode == 0:
            out = res.stdout.strip().strip('"')
            try:
                cnt = int(out)
                logging.info(f'Trino active workers: {cnt}/{num_nodes}')
                if cnt == num_nodes:
                    logging.info(f'Trino cluster successfully scaled to {num_nodes} workers!')
                    return True
            except ValueError:
                pass
        time.sleep(3)
    logging.error(f'Timeout waiting for Trino to reach {num_nodes} workers!')
    return False

def run_trino_query(sql, timeout=600, host="127.0.0.1", port=8085, trino_cli=None):
    if not trino_cli:
        trino_cli = os.environ.get("TRINO_CLI", "/home/ubuntu/trino/trino")
        if not os.path.exists(trino_cli):
            trino_cli = "trino"

    session_properties = {
        "join_distribution_type": "AUTOMATIC",
        "max_hash_partition_count": "128",
        "min_hash_partition_count": "16",
        "task_concurrency": "8",
    }
    cmd = [
        trino_cli,
        "--server", f"http://{host}:{port}",
        "--output-format", "CSV",
        "--progress",
    ]
    for prop, val in session_properties.items():
        cmd.extend(["--session", f"{prop}={val}"])
    cmd.extend(["--execute", sql])

    env = os.environ.copy()
    env['JAVA_HOME'] = '/home/ubuntu/trino/jdk-25.0.5+8'
    start_time = time.perf_counter()
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
        duration = time.perf_counter() - start_time
        if proc.returncode == 0:
            return {"success": True, "duration": duration, "output": proc.stdout[:200], "error": None, "timeout": False}
        else:
            return {"success": False, "duration": duration, "output": None, "error": proc.stderr.strip() or proc.stdout.strip(), "timeout": False}
    except subprocess.TimeoutExpired:
        return {"success": False, "duration": None, "output": None, "error": f"Query timed out after {timeout} seconds", "timeout": True}
    except Exception as e:
        return {"success": False, "duration": None, "output": None, "error": str(e), "timeout": False}

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--nodes', type=int, required=True, choices=[1, 2, 4, 8, 16, 32, 64])
    parser.add_argument('--queries', default='q1,q2,q3,q4,q5,q6,q7,q8,q9')
    parser.add_argument('--timeout', type=int, default=600)
    parser.add_argument('--warmup', type=int, default=1)
    parser.add_argument('--runs', type=int, default=5)
    parser.add_argument('--host', default=os.environ.get('TRINO_HOST', '127.0.0.1'))
    parser.add_argument('--port', type=int, default=int(os.environ.get('TRINO_PORT', '8085')))
    parser.add_argument('--trino-cli', default=os.environ.get('TRINO_CLI', '/home/ubuntu/trino/trino'))
    parser.add_argument('--trino-server', default=os.environ.get('TRINO_SERVER', '/home/ubuntu/trino/server'))
    parser.add_argument('--trino-job-dir', default=os.environ.get('TRINO_JOB_DIR', None))
    parser.add_argument('--workers-file', default=os.environ.get('TRINO_WORKERS_FILE', '/opt/spark/conf/workers'))
    parser.add_argument('--output-dir', default=os.environ.get('BENCHMARK_OUTPUT_DIR', 'results'))
    parser.add_argument('--log-dir', default=os.environ.get('BENCHMARK_LOG_DIR', 'logs'))
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    os.makedirs(args.log_dir, exist_ok=True)
    log_file = os.path.join(args.log_dir, f'trino_scalability_nodes_{args.nodes}.log')
    result_file = os.path.join(args.output_dir, f'trino_cluster_sf100_nodes_{args.nodes}.json')

    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s',
                        handlers=[logging.FileHandler(log_file), logging.StreamHandler(sys.stdout)])
    logging.info(f'Starting Trino Scalability: Nodes={args.nodes}')

    if not set_trino_cluster_size(args.nodes, workers_file=args.workers_file, trino_server=args.trino_server,
                                 trino_cli=args.trino_cli, host=args.host, port=args.port,
                                 trino_job_dir=args.trino_job_dir):
        logging.error(f'Failed to scale Trino cluster to {args.nodes} nodes.')
        sys.exit(1)

    target_queries = [q.strip().lower() for q in args.queries.split(',') if q.strip()]
    results = []

    for q_name in target_queries:
        sql = QUERIES[q_name]
        logging.info(f'--- Running {q_name.upper()} on {args.nodes} nodes ---')
        entry = {'query': q_name, 'nodes': args.nodes}
        warmup_time = None
        run_times = []
        status = 'SUCCESS'
        err_msg = None
        for r_idx in range(-args.warmup, args.runs):
            is_warmup = r_idx < 0
            res = run_trino_query(sql, timeout=args.timeout, host=args.host, port=args.port, trino_cli=args.trino_cli)
            if res['success']:
                dur = round(res['duration'], 4)
                if is_warmup:
                    warmup_time = dur
                else:
                    run_times.append(dur)
                lbl = 'Warmup' if is_warmup else f'Run {r_idx + 1}/{args.runs}'
                logging.info(f'  {lbl}: {dur:.3f}s')
            elif res['timeout']:
                logging.warning(f'  TIMEOUT after {args.timeout}s')
                status = 'TIMEOUT'
                err_msg = res['error']
                break
            else:
                logging.error(f'  FAILED: {res["error"]}')
                status = 'FAILED'
                err_msg = res['error']
                break
        entry['status'] = status
        entry['warmup_time'] = warmup_time
        entry['run_times'] = run_times
        if status == 'SUCCESS' and run_times:
            for idx, t in enumerate(run_times, 1):
                entry[f'run_{idx}'] = t
            entry['mean'] = round(sum(run_times) / len(run_times), 4)
            entry['std_dev'] = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
            entry['min'] = min(run_times)
            entry['max'] = max(run_times)
        else:
            entry['mean'] = None
            entry['std_dev'] = None
            entry['error'] = err_msg
        results.append(entry)

    with open(result_file, 'w') as f:
        json.dump(results, f, indent=2)
    logging.info(f'Trino {args.nodes}-node run complete: {result_file}')

if __name__ == '__main__':
    main()
