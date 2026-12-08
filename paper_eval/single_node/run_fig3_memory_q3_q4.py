#!/usr/bin/env python3
"""
Reproduce Figure 3 (Section 6.1.1): Single-Node Peak Physical Memory (PSS, GiB) for Q3 & Q4 (SF=10).
- Measures Peak PSS for SedonaDB, DuckDB, ClickHouse, Spatial Polars, GeoPandas via measure_memory.py.
- Measures deduplicated PostgreSQL PSS across server + parallel worker processes via /proc/<pid>/smaps_rollup.
- Keeps PostgreSQL stopped during non-PostGIS measurements, then starts/stops it cleanly for PostGIS.

Usage:
    python3 paper_eval/single_node/run_fig3_memory_q3_q4.py \
        --data-dir /local/storage/liang/sf10 \
        --output-dir /tmp/fig3_memory
"""
import argparse, json, os, subprocess, time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MEM_SCRIPT = REPO / 'paper_eval' / 'single_node' / 'measure_memory.py'
BENCH = REPO / 'benchmark' / 'run_benchmark.py'

def pg_stop(pg_ctl, pg_dir):
    subprocess.run([pg_ctl, '-D', pg_dir, 'stop', '-m', 'fast'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)

def pg_start(pg_ctl, pg_isready, pg_dir, pg_port, log_file):
    if subprocess.run([pg_isready, '-h', '127.0.0.1', '-p', str(pg_port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode != 0:
        subprocess.run([pg_ctl, '-D', pg_dir, '-l', str(log_file), '-o', f'-p {pg_port}', 'start'], check=True)
        for _ in range(30):
            if subprocess.run([pg_isready, '-h', '127.0.0.1', '-p', str(pg_port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                return
            time.sleep(1)

def get_pg_pss_gib(user):
    pids = subprocess.run(['pgrep', '-u', user, 'postgres'], capture_output=True, text=True).stdout.split()
    total_kb = 0
    for pid in pids:
        try:
            for line in open(f'/proc/{pid}/smaps_rollup'):
                if line.startswith('Pss:'):
                    total_kb += int(line.split()[1])
                    break
        except Exception:
            pass
    return total_kb / (1024 * 1024)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--data-dir', default='/local/storage/liang/sf10')
    ap.add_argument('--output-dir', default='/tmp/fig3_memory')
    ap.add_argument('--python-bin', default='/local/storage/liang/.anaconda3/envs/spatialbench/bin/python')
    ap.add_argument('--pg-ctl', default='/usr/lib/postgresql/12/bin/pg_ctl')
    ap.add_argument('--pg-isready', default='/usr/lib/postgresql/12/bin/pg_isready')
    ap.add_argument('--pg-dir', default='/local/scratch/liang/postgis_db')
    ap.add_argument('--pg-port', type=int, default=5433)
    args = ap.parse_args()

    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    pg_stop(args.pg_ctl, args.pg_dir)

    runs = [
        ('sedonadb',       'optimized', {'OMP_NUM_THREADS': '24', 'SEDONA_MAX_THREADS': '24'}),
        ('duckdb',         'optimized', {'OMP_NUM_THREADS': '24', 'DUCKDB_THREADS': '24'}),
        ('clickhouse',     'default',   {}),
        ('spatial_polars', 'default',   {}),
        ('geopandas',      'default',   {}),
    ]
    summary = {}
    for eng, mode, env_ex in runs:
        env = os.environ.copy()
        for k in ['OMP_NUM_THREADS', 'POLARS_MAX_THREADS', 'DUCKDB_THREADS', 'SEDONA_MAX_THREADS']:
            env.pop(k, None)
        env.update(env_ex)
        subprocess.run([args.python_bin, '-u', str(MEM_SCRIPT), '--engines', eng, '--data-dir', args.data_dir,
                        '--queries', 'q3,q4', '--mode', mode, '--scale-factor', '10', '--timeout', '900',
                        '--python-bin', args.python_bin, '--benchmark-script', str(BENCH), '--output-dir', str(out)],
                       env=env, check=False)
        oj = out / f'{eng}_memory_sf10_{mode}.json'
        if oj.exists():
            summary[eng] = json.loads(oj.read_text())['results']

    pg_start(args.pg_ctl, args.pg_isready, args.pg_dir, args.pg_port, out / 'pg.log')
    env = os.environ.copy()
    env.update({'POSTGIS_HOST': '127.0.0.1', 'POSTGIS_PORT': str(args.pg_port), 'POSTGIS_DB': 'spatialbench', 'POSTGIS_DIR': args.pg_dir, 'OMP_NUM_THREADS': '24'})
    user = os.environ.get('USER', 'geng.161')
    pg_res = []
    for q in ['q3', 'q4']:
        p = subprocess.Popen([args.python_bin, '-u', str(BENCH), '--data-dir', args.data_dir,
                              '--engines', 'postgis_noindex', '--queries', q, '--warmup', '1', '--runs', '1',
                              '--timeout', '900', '--scale-factor', '10', '--mode', 'optimized',
                              '--output', str(out / f'pg_{q}.json')], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        peak = 0.0
        while p.poll() is None:
            peak = max(peak, get_pg_pss_gib(user))
            time.sleep(0.1)
        pg_res.append({'query': q, 'status': 'success', 'peak_rss_gib': round(max(peak, get_pg_pss_gib(user)), 3)})
    summary['postgis'] = pg_res
    pg_stop(args.pg_ctl, args.pg_dir)
    (out / 'fig3_q3_q4_memory_summary.json').write_text(json.dumps(summary, indent=2))
    print('Saved:', out / 'fig3_q3_q4_memory_summary.json')

if __name__ == '__main__':
    main()
