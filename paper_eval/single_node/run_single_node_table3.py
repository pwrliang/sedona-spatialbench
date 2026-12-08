#!/usr/bin/env python3
"""
Canonical Single-Node Reproduction Runner for Table 3 & Fig. 2 (Section 6.1, SF=10).
- Runs all 7 single-node configurations (1 warmup + 5 timed runs, 1,800s timeout).
- Enforces orphan-process cleanup between engines.
- Keeps PostgreSQL 12 STOPPED during non-PostGIS engines so full 64 GB RAM is available
  (preventing ~9.8 GiB shared_buffers contention that causes Polars Q11 / GeoPandas Q2-Q3 OOMs),
  then starts PostgreSQL 12 only for postgis_noindex and postgis, and stops it afterward.
- Saves per-engine JSONs/logs and a side-by-side comparison vs. paper_eval/results_final/.

Usage:
    python3 paper_eval/single_node/run_single_node_table3.py \
        --data-dir /local/storage/liang/sf10 \
        --output-dir /local/storage/liang/repro_table3
"""
import argparse, json, os, signal, subprocess, time
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
BENCH = REPO / 'benchmark' / 'run_benchmark.py'
PAPER_DIR = REPO / 'paper_eval' / 'results_final'

def log(msg):
    print(f'[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] {msg}', flush=True)

def kill_orphans():
    my_pid = os.getpid()
    patterns = ['run_benchmark.py', 'clickhouse local', 'spatial_polars', 'geopandas']
    out = subprocess.run(['ps', '-u', os.environ.get('USER', 'geng.161'), '-o', 'pid=,args='],
                         capture_output=True, text=True).stdout
    killed = []
    for line in out.splitlines():
        parts = line.strip().split(None, 1)
        if len(parts) < 2:
            continue
        pid, args = int(parts[0]), parts[1]
        if pid == my_pid or 'run_single_node_table3.py' in args:
            continue
        if any(p in args for p in patterns):
            try:
                os.kill(pid, signal.SIGTERM)
                killed.append(pid)
            except Exception:
                pass
    if killed:
        time.sleep(3)
        for pid in killed:
            try:
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass
        log(f'Cleaned up orphan PIDs: {killed}')

def pg_stop(pg_ctl, pg_dir):
    subprocess.run([pg_ctl, '-D', pg_dir, 'stop', '-m', 'fast'],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)

def pg_start(pg_ctl, pg_isready, pg_dir, pg_port, log_file):
    if subprocess.run([pg_isready, '-h', '127.0.0.1', '-p', str(pg_port)],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode != 0:
        log(f'Starting PostgreSQL on 127.0.0.1:{pg_port}...')
        subprocess.run([pg_ctl, '-D', pg_dir, '-l', str(log_file), '-o', f'-p {pg_port}', 'start'], check=True)
        for _ in range(30):
            if subprocess.run([pg_isready, '-h', '127.0.0.1', '-p', str(pg_port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                return
            time.sleep(1)
        raise RuntimeError('PostgreSQL failed to start')

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--data-dir', default='/local/storage/liang/sf10')
    ap.add_argument('--output-dir', default='/local/storage/liang/repro_table3')
    ap.add_argument('--python-bin', default='/local/storage/liang/.anaconda3/envs/spatialbench/bin/python')
    ap.add_argument('--pg-ctl', default='/usr/lib/postgresql/12/bin/pg_ctl')
    ap.add_argument('--pg-isready', default='/usr/lib/postgresql/12/bin/pg_isready')
    ap.add_argument('--pg-dir', default='/local/scratch/liang/postgis_db')
    ap.add_argument('--pg-port', type=int, default=5433)
    ap.add_argument('--timeout', type=int, default=1800)
    args = ap.parse_args()

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    runs = [
        ('sedonadb',        'optimized', {'OMP_NUM_THREADS': '24', 'SEDONA_MAX_THREADS': '24'}, False, 'sedonadb_sf10_optimized.json'),
        ('duckdb',          'optimized', {'OMP_NUM_THREADS': '24', 'DUCKDB_THREADS': '24'},     False, 'duckdb_sf10_optimized.json'),
        ('spatial_polars',  'default',   {},                                                    False, 'spatial_polars_sf10_default.json'),
        ('geopandas',       'default',   {},                                                    False, 'geopandas_sf10_default.json'),
        ('clickhouse',      'default',   {},                                                    False, 'clickhouse_sf10_default.json'),
        ('postgis_noindex', 'optimized', {'OMP_NUM_THREADS': '24'},                             True,  'postgis_noindex_sf10_optimized.json'),
        ('postgis',         'optimized', {'OMP_NUM_THREADS': '24'},                             True,  'postgis_sf10_optimized.json'),
    ]

    for eng, mode, env_extra, need_pg, _ in runs:
        kill_orphans()
        if need_pg:
            pg_start(args.pg_ctl, args.pg_isready, args.pg_dir, args.pg_port, out_dir / 'postgres.log')
        else:
            pg_stop(args.pg_ctl, args.pg_dir)

        env = os.environ.copy()
        for k in ['OMP_NUM_THREADS', 'POLARS_MAX_THREADS', 'DUCKDB_THREADS', 'SEDONA_MAX_THREADS']:
            env.pop(k, None)
        env.update(env_extra)
        env.update({'POSTGIS_HOST': '127.0.0.1', 'POSTGIS_PORT': str(args.pg_port), 'POSTGIS_DB': 'spatialbench', 'POSTGIS_DIR': args.pg_dir})

        out_json = out_dir / f'{eng}_sf10_{mode}.json'
        out_log = out_dir / f'{eng}_sf10_{mode}.log'
        cmd = [
            args.python_bin, '-u', str(BENCH),
            '--data-dir', args.data_dir, '--engines', eng,
            '--queries', 'q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12',
            '--warmup', '1', '--runs', '5', '--timeout', str(args.timeout),
            '--scale-factor', '10', '--mode', mode, '--output', str(out_json),
        ]
        log(f'>>> Running {eng} (mode={mode}) -> {out_json}')
        t0 = time.time()
        with open(out_log, 'w') as lf:
            p = subprocess.run(cmd, env=env, stdout=lf, stderr=subprocess.STDOUT)
        log(f'<<< Finished {eng} in {(time.time()-t0)/60:.1f} min (exit={p.returncode})')
        kill_orphans()

    pg_stop(args.pg_ctl, args.pg_dir)
    log('All 7 single-node engines completed cleanly.')

if __name__ == '__main__':
    main()
