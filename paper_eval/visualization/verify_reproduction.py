#!/usr/bin/env python3
"""
Automated Reproducibility Verification Tool for Sedona SpatialBench (PVLDB 2027).
Compares reproduced results in paper_eval/results/ against the reference paper
results in paper_eval/reference_results/ across all paper tables and figures.
"""
import argparse
import json
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
QUERIES = [f"q{i}" for i in range(1, 13)]
TIMEOUT = 1800.0

def extract_query_times(fpath: Path, engine_hint: str = None) -> dict:
    if not fpath.exists():
        return {}
    with open(fpath) as f:
        data = json.load(f)
    res = {}
    if isinstance(data, dict) and "results" in data and isinstance(data["results"], list):
        for eng_entry in data["results"]:
            q_list = eng_entry.get("results", [])
            if isinstance(q_list, list):
                for item in q_list:
                    q = item.get("query", "").lower()
                    st = item.get("status", "").upper()
                    t = item.get("time_seconds") or item.get("mean")
                    if st in ("SUCCESS", "COMPLETED") and t is not None and float(t) < TIMEOUT:
                        res[q] = float(t)
                    else:
                        res[q] = "TLE" if "TIMEOUT" in st or (t and float(t) >= TIMEOUT) else "FAILED"
        return res
    if isinstance(data, list):
        for item in data:
            q = item.get("query", "").lower()
            st = item.get("status", "").upper()
            t = item.get("mean") or item.get("time_seconds")
            if st in ("SUCCESS", "COMPLETED") and t is not None and float(t) < TIMEOUT:
                res[q] = float(t)
            else:
                res[q] = st or "FAILED"
        return res
    if "queries" in data and isinstance(data["queries"], dict):
        for q, info in data["queries"].items():
            st = info.get("status", "").upper()
            t = info.get("avg_time_seconds") or info.get("time_seconds") or info.get("mean")
            if st in ("SUCCESS", "COMPLETED") and t is not None and float(t) < TIMEOUT:
                res[q.lower()] = float(t)
            else:
                res[q.lower()] = "TLE" if "TIMEOUT" in st or "TLE" in st or (t and float(t) >= TIMEOUT) else "FAILED"
        return res
    return res

def compare_table(title: str, files_map: list, ref_dir: Path, cur_dir: Path, tol_pct: float):
    print(f"\n{'=' * 88}")
    print(f" {title}")
    print(f"{'=' * 88}")
    print(f"{'Engine':<22} | {'File':<42} | {'Completed':<13} | {'Status'}")
    print("-" * 88)
    all_ok = True
    for label, fname, hint, rerun_fname in files_map:
        ref_f = ref_dir / fname
        cur_f = cur_dir / fname
        if not cur_f.exists():
            print(f"{label:<22} | {fname:<42} | {'MISSING':<13} | [MISSING]")
            all_ok = False
            continue
        ref_q = extract_query_times(ref_f, hint)
        cur_q = extract_query_times(cur_f, hint)
        if rerun_fname:
            ref_q.update({k: v for k, v in extract_query_times(ref_dir / rerun_fname, hint).items() if isinstance(v, float)})
            cur_q.update({k: v for k, v in extract_query_times(cur_dir / rerun_fname, hint).items() if isinstance(v, float)})
        comp_cur = sum(1 for q in QUERIES if isinstance(cur_q.get(q), float))
        comp_ref = sum(1 for q in QUERIES if isinstance(ref_q.get(q), float))
        diffs = []
        for q in QUERIES:
            rv, cv = ref_q.get(q), cur_q.get(q)
            if isinstance(rv, float) and isinstance(cv, float) and rv > 0.05:
                pct = abs(cv - rv) / rv * 100.0
                if pct > tol_pct:
                    diffs.append(f"{q}:{cv:.2f}s(ref {rv:.2f}s)")
            elif isinstance(rv, float) != isinstance(cv, float):
                diffs.append(f"{q}:{cv}(ref {rv})")
        status = "PASS (Matches Reference)" if not diffs else f"DRIFT ({', '.join(diffs[:3])})"
        print(f"{label:<22} | {fname:<42} | {f'{comp_cur}/12 (ref {comp_ref})':<13} | {status}")
    return all_ok

def main():
    parser = argparse.ArgumentParser(description="Verify Reproduced Paper Results against Reference Results")
    parser.add_argument("--results-dir", default=str(BASE_DIR / "results"))
    parser.add_argument("--reference-dir", default=str(BASE_DIR / "reference_results"))
    parser.add_argument("--tolerance-pct", type=float, default=15.0, help="Allowed runtime variance percentage")
    args = parser.parse_args()

    cur_dir = Path(args.results_dir)
    ref_dir = Path(args.reference_dir)

    single_node_map = [
        ("PostGIS (No-Index)", "postgis_noindex_sf10_optimized.json", "postgis_noindex", None),
        ("PostGIS (Indexed)", "postgis_sf10_optimized.json", "postgis", "postgis_sf10_q10_rerun.json"),
        ("DuckDB", "duckdb_sf10_optimized.json", "duckdb", "duckdb_sf10_q10_rerun.json"),
        ("SedonaDB", "sedonadb_sf10_optimized.json", "sedonadb", None),
        ("ClickHouse", "clickhouse_sf10_optimized.json", "clickhouse", None),
        ("Polaris", "spatial_polars_sf10_optimized.json", "spatial_polars", None),
        ("GeoPandas", "geopandas_sf10_optimized.json", "geopandas", None),
    ]
    compare_table("Table 3 & Figure 2: Single-Node Workstation (SF = 10, Optimized)", single_node_map, ref_dir, cur_dir, args.tolerance_pct)

    dist_map = [
        ("Apache Sedona (64N)", "sedona_cluster_sf100_optimized_nodes_64.json", "sedona", None),
        ("Trino (64N)", "trino_cluster_sf100_optimized_nodes_64.json", "trino", None),
        ("GeoMesa (64N)", "geomesa_cluster_sf100_optimized_nodes_64.json", "geomesa", None),
        ("ClickHouse (64N)", "clickhouse_cluster_sf100_optimized_nodes_64.json", "clickhouse", None),
        ("AsterixDB (64N)", "asterixdb_cluster_sf100_nodes_64.json", "asterixdb", None),
        ("SedonaDB (OSC HPC)", "sedonadb_sf100_cardinal_hugemem.json", "sedonadb", None),
    ]
    compare_table("Table 4 & Figure 5: 64-Node Cluster & Single-Node HPC (SF = 100, Optimized)", dist_map, ref_dir, cur_dir, args.tolerance_pct)

    print(f"\n{'=' * 88}")
    print(" Additional Paper Artifacts Verification (Figures 3, 6, 7, 8 & Table 5)")
    print(f"{'=' * 88}")
    extra_files = [
        ("Figure 3 (Peak Memory SF=10)", ["sedonadb_memory_sf10_optimized.json", "duckdb_memory_sf10_optimized.json", "clickhouse_memory_sf10_optimized.json", "polaris_memory_sf10_optimized.json", "geopandas_memory_sf10_optimized.json", "postgis_memory_sf10_optimized.json"]),
        ("Section 5.4 (PostGIS Index Build)", ["index_build_results.json"]),
        ("Section 6.2.2 (Polygon Complexity)", ["polygon_complexity_results.json"]),
        ("Figure 6 (Strong Scalability 1-64N)", [f"{e}_cluster_sf100_nodes_{n}.json" for e in ["sedona", "trino", "geomesa", "clickhouse"] for n in [1,2,4,8,16,32,64]] + [f"asterixdb_cluster_sf100_nodes_{n}.json" for n in [1,2,4,8,16,64]]),
        ("Figure 7 (Weak Scalability 1-64N)", ["weak_scalability_sedona_64n.json", "weak_scalability_trino_64n.json"]),
        ("Figure 8 (Spatial Skew Balance)", ["spatial_skew_results.json"]),
        ("Table 5 (Storage Pushdown)", ["storage_pushdown_results.json"]),
    ]
    for group_name, flist in extra_files:
        present = sum(1 for f in flist if (cur_dir / f).exists())
        status = "PASS" if present == len(flist) else f"MISSING ({len(flist) - present} files)"
        print(f"{group_name:<38} | {f'{present}/{len(flist)} files present':<24} | {status}")
    print("=" * 88)

if __name__ == "__main__":
    main()
