#!/usr/bin/env python3
"""
Reproduce Section 6.2 Diagnostics (DuckDB 2.0.1):
  1) Section 6.2.1: Q9 Building Conflation optimizer plan rewrite (PiecewiseMergeJoin vs. SPATIAL_JOIN).
  2) Section 6.2.2 & Fig. 4: Q10 Point-in-Polygon refinement cost (Non-County vs. County polygons on 1M trips).

Usage:
    python3 paper_eval/single_node/run_sec62_duckdb_diagnostics.py \
        --data-dir /local/storage/liang/sf10 \
        --output /tmp/sec62_duckdb_diagnostics.json
"""
import argparse, json, statistics, time
from pathlib import Path
import duckdb

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--data-dir', default='/local/storage/liang/sf10')
    ap.add_argument('--output', default='/tmp/sec62_duckdb_diagnostics.json')
    args = ap.parse_args()
    sf10 = Path(args.data_dir)

    con = duckdb.connect()
    con.execute('INSTALL spatial; LOAD spatial;')
    con.execute('SET threads=24;')
    con.execute("SET memory_limit='48GB';")
    out = {'duckdb_version': duckdb.__version__}

    # --- 1) Section 6.2.1: Q9 SPATIAL_JOIN rewrite (disabling filter_pushdown) ---
    con.execute(f"CREATE TEMP TABLE building AS SELECT b_buildingkey, ST_GeomFromWKB(b_boundary) AS geom FROM read_parquet('{sf10}/building/*.parquet');")
    con.execute("SET disabled_optimizers='filter_pushdown';")
    q9_fixed = '''
        SELECT count(*) FROM (
            SELECT b1.b_buildingkey AS id1, b2.b_buildingkey AS id2
            FROM building b1 JOIN building b2 ON ST_Intersects(b1.geom, b2.geom)
        ) WHERE id1 < id2
    '''
    con.execute(q9_fixed).fetchone()  # warmup
    q9_runs = []
    for _ in range(5):
        t0 = time.perf_counter()
        rows = con.execute(q9_fixed).fetchone()[0]
        q9_runs.append(round(time.perf_counter() - t0, 4))
    out['sec621_q9_spatial_join_rewrite'] = {
        'matched_pairs': int(rows),
        'runs_s': q9_runs,
        'mean_s': round(statistics.mean(q9_runs), 4),
    }
    con.execute("SET disabled_optimizers='';")

    # --- 2) Section 6.2.2 & Fig. 4: Q10 Non-County vs County refinement on 1M trips ---
    con.execute(f"CREATE TEMP TABLE trips_1m AS SELECT t_tripkey, ST_GeomFromWKB(t_pickuploc) AS pt FROM read_parquet('{sf10}/trip/*.parquet') LIMIT 1000000;")
    con.execute(f"CREATE TEMP TABLE zones_all AS SELECT z_zonekey, z_subtype, ST_GeomFromWKB(z_boundary) AS geom, ST_NPoints(ST_GeomFromWKB(z_boundary)) AS npts FROM read_parquet('{sf10}/zone/*.parquet');")
    fig4 = {}
    for label, cond in [('non_county', "z_subtype != 'county'"), ('county', "z_subtype = 'county'")]:
        con.execute(f'CREATE OR REPLACE TEMP TABLE z_sub AS SELECT z_zonekey, geom, npts FROM zones_all WHERE {cond};')
        cnt, avg_v, max_v = con.execute('SELECT count(*), avg(npts), max(npts) FROM z_sub').fetchone()
        q = 'SELECT count(*) FROM trips_1m t JOIN z_sub z ON ST_Within(t.pt, z.geom)'
        w_rows = con.execute(q).fetchone()[0]
        runs = []
        for _ in range(5):
            t0 = time.perf_counter()
            con.execute(q).fetchone()
            runs.append(round(time.perf_counter() - t0, 4))
        fig4[label] = {
            'zone_count': int(cnt), 'avg_vertices': round(float(avg_v), 1),
            'max_vertices': int(max_v), 'matched_rows': int(w_rows),
            'runs_s': runs, 'mean_s': round(statistics.mean(runs), 4),
            'std_s': round(statistics.stdev(runs), 4),
        }
    out['sec622_fig4_q10_complexity'] = fig4
    Path(args.output).write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2))

if __name__ == '__main__':
    main()
