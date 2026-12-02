#!/usr/bin/env python3
"""
Distribution Sensitivity Evaluation (SF=1, Single-Node DL190) for Sedona SpatialBench.
Generates SF=1 trip & building datasets across 6 spatial distributions supported by
spatialbench-cli (uniform, normal, diagonal, bit, sierpinski, hierthomas), reuses
fixed SF=1 dimension tables (customer, driver, vehicle, zone), and benchmarks
SedonaDB and DuckDB on Q1, Q6, Q8, and Q10 (3 runs, 180s timeout).
"""

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
CLI_BIN = REPO_ROOT / "target" / "release" / "spatialbench-cli"
SF1_REF_DIR = Path("/local/storage/liang/sedona-spatialbench/paper/benchmark-data-sf1")
WORK_DIR = Path("/local/storage/liang/scratch_bench/dist_sens_sf1")
RESULTS_OUT = REPO_ROOT / "paper_eval" / "results" / "distribution_sensitivity_sf1.json"
BENCHMARK_SCRIPT = REPO_ROOT / "benchmark" / "run_benchmark.py"
PYTHON_BIN = sys.executable

ENGINES = ["sedonadb", "duckdb"]
QUERIES = ["q1", "q6", "q8", "q10"]
RUNS = 3
TIMEOUT = 180

# 6 distinct spatial distributions natively supported by spatialbench-cli
DISTRIBUTIONS = {
    "uniform": {
        "label": "Uniform",
        "trip": """trip:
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
        "building": """building:
  dist_type: Uniform
  geom_type: polygon
  dim: 2
  seed: 12345
  width: 0.0
  height: 0.0
  maxseg: 7
  polysize: 0.000039
  params:
    type: none
""",
    },
    "normal": {
        "label": "Normal (Gaussian)",
        "trip": """trip:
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
        "building": """building:
  dist_type: Normal
  geom_type: polygon
  dim: 2
  seed: 12345
  width: 0.0
  height: 0.0
  maxseg: 7
  polysize: 0.000039
  params:
    type: normal
    mu: 0.5
    sigma: 0.15
""",
    },
    "diagonal": {
        "label": "Diagonal",
        "trip": """trip:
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
        "building": """building:
  dist_type: Diagonal
  geom_type: polygon
  dim: 2
  seed: 12345
  width: 0.0
  height: 0.0
  maxseg: 7
  polysize: 0.000039
  params:
    type: diagonal
    percentage: 0.5
    buffer: 0.05
""",
    },
    "bit": {
        "label": "Bit (Fractal)",
        "trip": """trip:
  dist_type: Bit
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: bit
    probability: 0.2
    digits: 10
""",
        "building": """building:
  dist_type: Bit
  geom_type: polygon
  dim: 2
  seed: 12345
  width: 0.0
  height: 0.0
  maxseg: 7
  polysize: 0.000039
  params:
    type: bit
    probability: 0.2
    digits: 10
""",
    },
    "sierpinski": {
        "label": "Sierpinski",
        "trip": """trip:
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
        "building": """building:
  dist_type: Sierpinski
  geom_type: polygon
  dim: 2
  seed: 12345
  width: 0.0
  height: 0.0
  maxseg: 7
  polysize: 0.000039
  params:
    type: none
""",
    },
    "hierthomas": {
        "label": "Hierarchical Thomas (Default)",
        "trip": """trip:
  dist_type: HierarchicalThomas
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: hierarchicalthomas
    cities: 60000
    sub_mean: 15
    sub_sd: 12
    sub_min: 2
    sub_max: 80
    sigma_city: 0.006
    sigma_sub: 0.003
    pareto_alpha_city: 0.80
    pareto_xm_city: 1.0
    pareto_alpha_sub: 1.00
    pareto_xm_sub: 1.0
""",
        "building": """building:
  dist_type: HierarchicalThomas
  geom_type: polygon
  dim: 2
  seed: 12345
  width: 0.0
  height: 0.0
  maxseg: 7
  polysize: 0.000039
  params:
    type: hierarchicalthomas
    cities: 10000
    sub_mean: 5
    sub_sd: 3
    sub_min: 1
    sub_max: 15
    sigma_city: 0.1
    sigma_sub: 0.01
    pareto_alpha_city: 1.20
    pareto_xm_city: 1.0
    pareto_alpha_sub: 1.00
    pareto_xm_sub: 1.0
""",
    },
}


def generate_dataset(dist_key: str, spec: dict) -> tuple[Path, float]:
    dist_dir = WORK_DIR / dist_key
    if dist_dir.exists():
        shutil.rmtree(dist_dir)
    dist_dir.mkdir(parents=True, exist_ok=True)

    cfg_path = dist_dir / "config.yml"
    cfg_path.write_text(spec["trip"] + "\n" + spec["building"])

    # Symlink fixed SF=1 dimension tables
    for tbl in ["customer", "driver", "vehicle", "zone"]:
        src = SF1_REF_DIR / tbl
        dst = dist_dir / tbl
        if dst.exists() or dst.is_symlink():
            dst.unlink()
        os.symlink(src, dst)

    # Generate trip & building at SF=1 (matching default multi-part parquet layout)
    t0 = time.perf_counter()
    cmd = [
        str(CLI_BIN),
        "--scale-factor", "1",
        "--tables", "trip,building",
        "--format", "parquet",
        "--parts", "10",
        "--config", str(cfg_path),
        "--output-dir", str(dist_dir),
    ]
    print(f"[GEN] {dist_key}: {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, check=True)
    gen_sec = round(time.perf_counter() - t0, 2)

    # Normalize layout: ensure dist_dir/trip/*.parquet and dist_dir/building/*.parquet exist
    for tbl in ["trip", "building"]:
        tbl_dir = dist_dir / tbl
        tbl_dir.mkdir(exist_ok=True)
        for p in list(dist_dir.glob(f"{tbl}*.parquet")):
            p.rename(tbl_dir / p.name)
    return dist_dir, gen_sec


def run_engine_on_dist(dist_key: str, dist_dir: Path, engine: str) -> dict:
    tmp_json = dist_dir / f"{engine}_res.json"
    env = os.environ.copy()
    env["OMP_NUM_THREADS"] = "24"
    env["DUCKDB_THREADS"] = "24"
    env["SEDONA_MAX_THREADS"] = "24"

    cmd = [
        PYTHON_BIN,
        str(BENCHMARK_SCRIPT),
        "--data-dir", str(dist_dir),
        "--engines", engine,
        "--queries", ",".join(QUERIES),
        "--runs", str(RUNS),
        "--timeout", str(TIMEOUT),
        "--scale-factor", "1",
        "--mode", "optimized",
        "--output", str(tmp_json),
    ]
    print(f"[BENCH] dist={dist_key} engine={engine}...", flush=True)
    subprocess.run(cmd, env=env, check=False)

    if not tmp_json.exists():
        return {q: {"status": "failed", "time_seconds": None, "row_count": None} for q in QUERIES}

    with open(tmp_json) as f:
        data = json.load(f)
    out = {}
    for eng_block in data.get("results", []):
        for item in eng_block.get("results", []):
            q = item["query"].lower()
            out[q] = {
                "status": item.get("status"),
                "time_seconds": item.get("time_seconds"),
                "std_dev": item.get("std_dev"),
                "min_time": item.get("min_time"),
                "max_time": item.get("max_time"),
                "run_times": item.get("run_times", []),
                "row_count": item.get("row_count"),
                "error_message": item.get("error_message"),
            }
    return out


def main():
    if not CLI_BIN.exists():
        raise FileNotFoundError(f"spatialbench-cli not found at {CLI_BIN}")

    WORK_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_OUT.parent.mkdir(parents=True, exist_ok=True)

    summary = {
        "benchmark": "spatialbench_distribution_sensitivity",
        "scale_factor": 1,
        "host": "DL190",
        "runs": RUNS,
        "timeout_seconds": TIMEOUT,
        "mode": "optimized",
        "queries": QUERIES,
        "engines": ENGINES,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "distributions": {},
    }

    for dist_key, spec in DISTRIBUTIONS.items():
        dist_dir, gen_sec = generate_dataset(dist_key, spec)
        dist_entry = {
            "label": spec["label"],
            "generation_seconds": gen_sec,
            "engines": {},
        }
        for engine in ENGINES:
            dist_entry["engines"][engine] = run_engine_on_dist(dist_key, dist_dir, engine)
        summary["distributions"][dist_key] = dist_entry
        # Save incrementally
        with open(RESULTS_OUT, "w") as f:
            json.dump(summary, f, indent=2)

    print(f"\n[DONE] Saved full results to {RESULTS_OUT}\n")

    # Print compact Markdown summary table
    header = "| Distribution | Engine | Q1 (Range) | Q6 (BBox Join) | Q8 (Dist Join) | Q10 (Zone Left Join) |"
    sep = "| :--- | :--- | :---: | :---: | :---: | :---: |"
    print(header)
    print(sep)
    for dist_key, d in summary["distributions"].items():
        for eng in ENGINES:
            cells = []
            for q in QUERIES:
                r = d["engines"][eng].get(q, {})
                if r.get("status") == "success" and r.get("time_seconds") is not None:
                    cells.append(f"{r['time_seconds']:.2f}s (n={r.get('row_count')})")
                else:
                    cells.append(f"{str(r.get('status', 'FAIL')).upper()}")
            print(f"| {d['label']} | {eng} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
