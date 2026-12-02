#!/usr/bin/env python3
"""
Phase 1 Extension: Single-Node Distribution Sensitivity (SF=10, 60M trips, DL190).
Runs Q2, Q3, Q4, Q5, Q7 on SedonaDB, DuckDB, and Polaris (1 warmup + 5 timed runs, 600s timeout)
across uniform, normal, diagonal, sierpinski, and merges with existing Q1/Q6/Q8 + hierarchicalthomas
Table 3 timings in paper_eval/results/distribution_sensitivity_sf10_single_node.json.
"""

import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from run_phase1_sf10 import (
    BENCHMARK_SCRIPT,
    CLI_BIN,
    ENGINE_LABELS,
    ENGINES,
    NEW_DISTRIBUTIONS,
    PYTHON_BIN,
    RESULTS_DIR,
    RESULTS_OUT,
    SF10_REF_DIR,
    TIMEOUT,
    WORK_DIR,
    generate_sf10_trip,
)

ALL_QUERIES = ["q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8"]
EXT_QUERIES = ["q2", "q3", "q4", "q5", "q7"]


def load_existing_hierthomas_all() -> dict:
    out = {}
    for eng in ENGINES:
        fpath = RESULTS_DIR / f"{eng}_sf10_optimized.json"
        out[eng] = {}
        if fpath.exists():
            with open(fpath) as f:
                data = json.load(f)
            for block in data.get("results", []):
                for item in block.get("results", []):
                    q = item["query"].lower()
                    if q in ALL_QUERIES:
                        rts = item.get("run_times") or []
                        timed = rts  # run_benchmark.py already excludes warmup_time from run_times
                        mean_t = round(statistics.mean(timed), 3) if timed else item.get("time_seconds")
                        std_t = round(statistics.stdev(timed), 3) if len(timed) >= 2 else (item.get("std_dev") or 0.0)
                        out[eng][q] = {
                            "status": item.get("status"),
                            "time_seconds": mean_t,
                            "all_runs_mean": item.get("time_seconds"),
                            "std_dev": std_t,
                            "warmup_time": item.get("warmup_time"),
                "run_times": rts,
                            "row_count": item.get("row_count"),
                            "source": fpath.name,
                        }
    return out


def benchmark_engine_ext(dist_key: str, dist_dir: Path, engine: str) -> dict:
    tmp_json = dist_dir / f"{engine}_sf10_ext.json"
    env = os.environ.copy()
    env["OMP_NUM_THREADS"] = "24"
    env["POLARS_MAX_THREADS"] = "24"
    env["DUCKDB_THREADS"] = "24"
    env["SEDONA_MAX_THREADS"] = "24"

    cmd = [
        PYTHON_BIN,
        str(BENCHMARK_SCRIPT),
        "--data-dir", str(dist_dir),
        "--engines", engine,
        "--queries", ",".join(EXT_QUERIES),
        "--warmup", "1",
        "--runs", "5",
        "--timeout", str(TIMEOUT),
        "--scale-factor", "10",
        "--mode", "optimized",
        "--output", str(tmp_json),
    ]
    print(f"[BENCH SF=10 EXT] dist={dist_key} engine={engine} queries={EXT_QUERIES}...", flush=True)
    subprocess.run(cmd, env=env, check=False)

    if not tmp_json.exists():
        return {q: {"status": "failed", "time_seconds": None, "row_count": None} for q in EXT_QUERIES}

    with open(tmp_json) as f:
        data = json.load(f)
    out = {}
    for block in data.get("results", []):
        for item in block.get("results", []):
            q = item["query"].lower()
            rts = item.get("run_times") or []
            timed = rts  # run_benchmark.py already excludes warmup_time from run_times
            if item.get("status") == "success" and timed:
                mean_t = round(statistics.mean(timed), 3)
                std_t = round(statistics.stdev(timed), 3) if len(timed) >= 2 else 0.0
            else:
                mean_t = item.get("time_seconds")
                std_t = item.get("std_dev")
            out[q] = {
                "status": item.get("status"),
                "time_seconds": mean_t,
                "all_runs_mean": item.get("time_seconds"),
                "std_dev": std_t,
                "warmup_time": item.get("warmup_time"),
                "run_times": rts,
                "row_count": item.get("row_count"),
                "error_message": item.get("error_message"),
            }
    return out


def main():
    with open(RESULTS_OUT) as f:
        summary = json.load(f)

    summary["queries"] = ALL_QUERIES
    summary["updated_at"] = datetime.now(timezone.utc).isoformat()
    summary["distributions"]["hierarchicalthomas"]["engines"] = load_existing_hierthomas_all()

    for dist_key, spec in NEW_DISTRIBUTIONS.items():
        dist_dir = WORK_DIR / dist_key
        trip_dir = dist_dir / "trip"
        # Reuse existing trip parquet files if present; otherwise regenerate (~6.5s)
        if not (trip_dir.exists() and len(list(trip_dir.glob("*.parquet"))) > 0):
            dist_dir, _ = generate_sf10_trip(dist_key, spec["yaml"])
        else:
            print(f"[REUSE SF=10] {dist_key} trip already exists at {trip_dir}", flush=True)

        dist_entry = summary["distributions"][dist_key]
        for eng in ENGINES:
            ext_res = benchmark_engine_ext(dist_key, dist_dir, eng)
            eng_map = dist_entry["engines"].setdefault(eng, {})
            eng_map.update(ext_res)
            # Reorder q1..q8 cleanly
            dist_entry["engines"][eng] = {q: eng_map[q] for q in ALL_QUERIES if q in eng_map}

        with open(RESULTS_OUT, "w") as f:
            json.dump(summary, f, indent=2)
        shutil.rmtree(dist_dir / "trip", ignore_errors=True)

    print(f"\n[PHASE 1 EXT DONE] Saved all 8 queries to {RESULTS_OUT}\n")
    hdr = "| Distribution | Engine | " + " | ".join(q.upper() for q in ALL_QUERIES) + " |"
    sep = "| :--- | :--- | " + " | ".join(":---:" for _ in ALL_QUERIES) + " |"
    print(hdr)
    print(sep)
    for dist_key in ["uniform", "normal", "diagonal", "sierpinski", "hierarchicalthomas"]:
        d = summary["distributions"][dist_key]
        for eng in ENGINES:
            cells = []
            for q in ALL_QUERIES:
                r = d["engines"].get(eng, {}).get(q, {})
                if r.get("status") == "success" and r.get("time_seconds") is not None:
                    cells.append(f"{r['time_seconds']:.2f}s")
                else:
                    cells.append(str(r.get("status", "FAIL")).upper())
            print(f"| {d['label']} | {ENGINE_LABELS[eng]} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
