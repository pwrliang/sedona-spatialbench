#!/usr/bin/env python3
"""
Phase 1: Single-Node Distribution Sensitivity (SF=10, 60M trips, DL190).
Evaluates 5 spatial distributions: uniform, normal, diagonal, sierpinski, hierarchicalthomas.
- Reuses existing SF=10 hierarchicalthomas timings from Table 3 (optimized) and dimension tables.
- Generates ONLY the SF=10 trip table for the 4 new distributions via spatialbench-cli.
- Benchmarks SedonaDB, DuckDB, and Polaris (spatial_polars) on Q1, Q6, Q8
  (1 warmup + 5 timed runs, 600s timeout, optimized 24-thread settings).
- Saves to paper_eval/results/distribution_sensitivity_sf10_single_node.json.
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

REPO_ROOT = Path(__file__).resolve().parents[3]
CLI_BIN = REPO_ROOT / "target" / "release" / "spatialbench-cli"
SF10_REF_DIR = Path("/local/storage/liang/sf10")
WORK_DIR = Path("/local/storage/liang/scratch_bench/dist_sens_sf10")
RESULTS_DIR = REPO_ROOT / "paper_eval" / "results"
RESULTS_OUT = RESULTS_DIR / "distribution_sensitivity_sf10_single_node.json"
BENCHMARK_SCRIPT = REPO_ROOT / "benchmark" / "run_benchmark.py"
PYTHON_BIN = sys.executable

ENGINES = ["sedonadb", "duckdb", "spatial_polars"]
ENGINE_LABELS = {"sedonadb": "SedonaDB", "duckdb": "DuckDB", "spatial_polars": "Polaris"}
QUERIES = ["q1", "q6", "q8"]
TIMEOUT = 600

NEW_DISTRIBUTIONS = {
    "uniform": {
        "label": "Uniform",
        "yaml": """trip:
  dist_type: Uniform
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: none
""",
    },
    "normal": {
        "label": "Normal",
        "yaml": """trip:
  dist_type: Normal
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: normal
    mu: 0.5
    sigma: 0.15
""",
    },
    "diagonal": {
        "label": "Diagonal",
        "yaml": """trip:
  dist_type: Diagonal
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: diagonal
    percentage: 0.5
    buffer: 0.05
""",
    },
    "sierpinski": {
        "label": "Sierpinski",
        "yaml": """trip:
  dist_type: Sierpinski
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: none
""",
    },
}


def load_existing_hierthomas() -> dict:
    """Reuse existing SF=10 optimized timings from Table 3 results."""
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
                    if q in QUERIES:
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


def generate_sf10_trip(dist_key: str, yaml_text: str) -> tuple[Path, float]:
    dist_dir = WORK_DIR / dist_key
    if dist_dir.exists():
        shutil.rmtree(dist_dir)
    dist_dir.mkdir(parents=True, exist_ok=True)
    cfg_path = dist_dir / "config.yml"
    cfg_path.write_text(yaml_text)

    # Symlink existing SF=10 dimension tables
    for tbl in ["building", "customer", "driver", "vehicle", "zone"]:
        dst = dist_dir / tbl
        if dst.exists() or dst.is_symlink():
            dst.unlink()
        os.symlink(SF10_REF_DIR / tbl, dst)

    t0 = time.perf_counter()
    cmd = [
        str(CLI_BIN),
        "--scale-factor", "10",
        "--tables", "trip",
        "--format", "parquet",
        "--parts", "16",
        "--config", str(cfg_path),
        "--output-dir", str(dist_dir),
    ]
    print(f"[GEN SF=10] {dist_key}: {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, check=True)
    gen_sec = round(time.perf_counter() - t0, 2)

    trip_dir = dist_dir / "trip"
    trip_dir.mkdir(exist_ok=True)
    for p in list(dist_dir.glob("trip*.parquet")):
        p.rename(trip_dir / p.name)
    print(f"[GEN SF=10] {dist_key} finished in {gen_sec}s ({len(list(trip_dir.glob('*.parquet')))} parquet files)", flush=True)
    return dist_dir, gen_sec


def benchmark_engine(dist_key: str, dist_dir: Path, engine: str) -> dict:
    tmp_json = dist_dir / f"{engine}_sf10.json"
    env = os.environ.copy()
    env["OMP_NUM_THREADS"] = "24"
    env["POLARS_MAX_THREADS"] = "24"
    env["DUCKDB_THREADS"] = "24"
    env["SEDONA_MAX_THREADS"] = "24"

    # 3 runs = 1 warmup + 5 timed runs
    cmd = [
        PYTHON_BIN,
        str(BENCHMARK_SCRIPT),
        "--data-dir", str(dist_dir),
        "--engines", engine,
        "--queries", ",".join(QUERIES),
        "--warmup", "1",
        "--runs", "5",
        "--timeout", str(TIMEOUT),
        "--scale-factor", "10",
        "--mode", "optimized",
        "--output", str(tmp_json),
    ]
    print(f"[BENCH SF=10] dist={dist_key} engine={engine}...", flush=True)
    subprocess.run(cmd, env=env, check=False)

    if not tmp_json.exists():
        return {q: {"status": "failed", "time_seconds": None, "row_count": None} for q in QUERIES}

    with open(tmp_json) as f:
        data = json.load(f)
    out = {}
    for block in data.get("results", []):
        for item in block.get("results", []):
            q = item["query"].lower()
            rts = item.get("run_times") or []
            # 1 warmup + 5 timed runs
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
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_OUT.parent.mkdir(parents=True, exist_ok=True)

    summary = {
        "benchmark": "spatialbench_distribution_sensitivity_sf10_single_node",
        "scale_factor": 10,
        "trips_rows": 60000000,
        "host": "DL190",
        "protocol": "1 warmup + 5 timed runs (mean of timed runs reported), 600s timeout, optimized 24-thread settings",
        "queries": QUERIES,
        "engines": ENGINES,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "distributions": {},
    }

    # 1. Reuse existing hierarchicalthomas
    summary["distributions"]["hierarchicalthomas"] = {
        "label": "Hierarchical Thomas",
        "generation_seconds": 0.0,
        "reused_from": "paper_eval/results/*_sf10_optimized.json",
        "engines": load_existing_hierthomas(),
    }

    # 2. Generate and benchmark the 4 new distributions
    for dist_key, spec in NEW_DISTRIBUTIONS.items():
        dist_dir, gen_sec = generate_sf10_trip(dist_key, spec["yaml"])
        entry = {
            "label": spec["label"],
            "generation_seconds": gen_sec,
            "engines": {},
        }
        for eng in ENGINES:
            entry["engines"][eng] = benchmark_engine(dist_key, dist_dir, eng)
        summary["distributions"][dist_key] = entry
        # Save incrementally
        with open(RESULTS_OUT, "w") as f:
            json.dump(summary, f, indent=2)
        # Clean up generated trip parquet files to keep scratch tidy
        shutil.rmtree(dist_dir / "trip", ignore_errors=True)

    print(f"\n[PHASE 1 DONE] Saved to {RESULTS_OUT}\n")
    print("| Distribution | Engine | Q1 (Range) | Q6 (BBox Join) | Q8 (Distance Join) |")
    print("| :--- | :--- | :---: | :---: | :---: |")
    for dist_key in ["uniform", "normal", "diagonal", "sierpinski", "hierarchicalthomas"]:
        d = summary["distributions"][dist_key]
        for eng in ENGINES:
            cells = []
            for q in QUERIES:
                r = d["engines"].get(eng, {}).get(q, {})
                if r.get("status") == "success" and r.get("time_seconds") is not None:
                    cells.append(f"{r['time_seconds']:.2f}s (n={r.get('row_count')})")
                else:
                    cells.append(str(r.get("status", "FAIL")).upper())
            print(f"| {d['label']} | {ENGINE_LABELS[eng]} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
