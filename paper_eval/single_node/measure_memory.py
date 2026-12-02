#!/usr/bin/env python3
"""
SpatialBench Memory & Disk Spilling Measurement Harness
Target Hardware: DL190 (Intel Core i9-12900, 62 GiB RAM)
Measures: Peak RSS (VmHWM), Virtual Memory (VmPeak), Major Page Faults, Disk Spill Bytes, Running Time
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


def get_process_tree(root_pid: int) -> set[int]:
    """Find all descendant pids of root_pid by scanning /proc."""
    pids = {root_pid}
    try:
        for entry in os.scandir("/proc"):
            if not entry.is_dir() or not entry.name.isdigit():
                continue
            child_pid = int(entry.name)
            try:
                stat_file = f"/proc/{child_pid}/stat"
                with open(stat_file, "r") as f:
                    content = f.read()
                # Field 4 in /proc/[pid]/stat is PPID (after comm in parentheses)
                rparen = content.rfind(")")
                if rparen != -1:
                    parts = content[rparen + 1:].strip().split()
                    ppid = int(parts[1])
                    if ppid in pids:
                        pids.add(child_pid)
            except (FileNotFoundError, ProcessLookupError, PermissionError, IndexError, ValueError):
                continue
    except Exception:
        pass
    return pids


def get_mem_stats(pids: set[int]) -> dict:
    """Read VmHWM, VmRSS, VmPeak from /proc/<pid>/status for all pids."""
    total_rss_kb = 0
    total_hwm_kb = 0
    total_peak_kb = 0
    maj_faults = 0

    for pid in pids:
        try:
            status_file = f"/proc/{pid}/status"
            if os.path.exists(status_file):
                with open(status_file, "r") as f:
                    for line in f:
                        if line.startswith("VmHWM:"):
                            total_hwm_kb += int(line.split()[1])
                        elif line.startswith("VmRSS:"):
                            total_rss_kb += int(line.split()[1])
                        elif line.startswith("VmPeak:"):
                            total_peak_kb += int(line.split()[1])
            stat_file = f"/proc/{pid}/stat"
            if os.path.exists(stat_file):
                with open(stat_file, "r") as f:
                    content = f.read()
                rparen = content.rfind(")")
                if rparen != -1:
                    parts = content[rparen + 1:].strip().split()
                    # parts[9] is majflt (12th field in /proc/pid/stat, after state and ppid...)
                    # 0: state, 1: ppid, 2: pgrp, 3: session, 4: tty_nr, 5: tpgid, 6: flags, 7: minflt, 8: cminflt, 9: majflt
                    if len(parts) > 9:
                        maj_faults += int(parts[9])
        except (FileNotFoundError, ProcessLookupError, PermissionError, IndexError, ValueError):
            continue

    return {
        "rss_kb": total_rss_kb,
        "hwm_kb": total_hwm_kb,
        "peak_kb": total_peak_kb,
        "majflt": maj_faults,
    }


def get_dir_size_bytes(directory: Path) -> int:
    """Calculate total byte size of files in a directory."""
    if not directory.exists():
        return 0
    total = 0
    try:
        for entry in os.scandir(directory):
            try:
                if entry.is_file(follow_symlinks=False):
                    total += entry.stat().st_size
                elif entry.is_dir(follow_symlinks=False):
                    total += get_dir_size_bytes(Path(entry.path))
            except (FileNotFoundError, PermissionError):
                continue
    except Exception:
        pass
    return total


def run_measured_query(
    benchmark_script: str,
    python_bin: str,
    engine: str,
    query: str,
    data_dir: str,
    scale_factor: str,
    mode: str,
    timeout_sec: int,
    scratch_dir: Path,
) -> dict:
    """Run a single query under continuous /proc memory monitoring."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    initial_scratch_size = get_dir_size_bytes(scratch_dir)

    actual_engine = "spatial_polars" if engine == "polaris" else engine
    cmd = [
        python_bin,
        benchmark_script,
        "--data-dir", data_dir,
        "--engines", actual_engine,
        "--queries", query,
        "--runs", "1",
        "--timeout", str(timeout_sec),
        "--scale-factor", str(scale_factor),
        "--mode", mode,
    ]

    env = os.environ.copy()
    if mode == "optimized":
        env["OMP_NUM_THREADS"] = "24"
        env["POLARS_MAX_THREADS"] = "24"
        env["DUCKDB_THREADS"] = "24"
        env["SEDONA_MAX_THREADS"] = "24"
    env["TMPDIR"] = str(scratch_dir)
    env["DUCKDB_TEMP_DIRECTORY"] = str(scratch_dir)

    start_time = time.perf_counter()
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        preexec_fn=os.setsid,  # Create process group for clean kill
    )

    peak_rss_kb = 0
    peak_vmsize_kb = 0
    peak_scratch_bytes = 0
    max_majflt = 0
    poll_interval = 0.05  # 50 ms

    while proc.poll() is None:
        elapsed = time.perf_counter() - start_time
        if elapsed > timeout_sec + 30:
            # Kill all descendant PIDs (including workers in new setsid() groups) before killing proc
            for pid in sorted(get_process_tree(proc.pid), reverse=True):
                try:
                    os.killpg(os.getpgid(pid), signal.SIGTERM)
                except Exception:
                    pass
                try:
                    os.kill(pid, signal.SIGTERM)
                except Exception:
                    pass
            time.sleep(1.0)
            for pid in sorted(get_process_tree(proc.pid), reverse=True):
                try:
                    os.killpg(os.getpgid(pid), signal.SIGKILL)
                except Exception:
                    pass
                try:
                    os.kill(pid, signal.SIGKILL)
                except Exception:
                    pass
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except Exception:
                pass
            return {
                "query": query,
                "status": "timeout",
                "running_time_s": round(elapsed, 2),
                "peak_rss_mib": round(peak_rss_kb / 1024.0, 2),
                "peak_rss_gib": round(peak_rss_kb / (1024.0 * 1024.0), 3),
                "peak_vmpeak_gib": round(peak_vmsize_kb / (1024.0 * 1024.0), 3),
                "disk_spill_bytes": peak_scratch_bytes,
                "disk_spill_gib": round(peak_scratch_bytes / (1024.0 ** 3), 3),
                "major_page_faults": max_majflt,
                "error_message": f"Query exceeded {timeout_sec}s limit",
            }

        tree = get_process_tree(proc.pid)
        if engine.startswith("postgis"):
            postmaster_pid_file = Path("/local/scratch/liang/postgis_db/postmaster.pid")
            if postmaster_pid_file.exists():
                try:
                    with open(postmaster_pid_file) as pf:
                        pm_pid = int(pf.readline().strip())
                        tree.update(get_process_tree(pm_pid))
                except Exception:
                    pass
        stats = get_mem_stats(tree)
        if stats["rss_kb"] > peak_rss_kb:
            peak_rss_kb = stats["rss_kb"]
        if stats["hwm_kb"] > peak_rss_kb:
            peak_rss_kb = stats["hwm_kb"]
        if stats["peak_kb"] > peak_vmsize_kb:
            peak_vmsize_kb = stats["peak_kb"]
        if stats["majflt"] > max_majflt:
            max_majflt = stats["majflt"]

        current_scratch = get_dir_size_bytes(scratch_dir) - initial_scratch_size
        if current_scratch > peak_scratch_bytes:
            peak_scratch_bytes = current_scratch

        time.sleep(poll_interval)

    stdout, stderr = proc.communicate()
    elapsed = time.perf_counter() - start_time
    exit_code = proc.returncode

    # Check for OOM / SIGKILL (-9 / 137)
    if exit_code in (-9, 137, 247):
        status = "oom_killed"
        error_msg = f"Process terminated by OS OOM killer (exit code {exit_code})"
    elif exit_code != 0:
        status = "failed"
        error_msg = stderr.strip() or f"Process failed with exit code {exit_code}"
    else:
        status = "success"
        error_msg = None

    return {
        "query": query,
        "status": status,
        "running_time_s": round(elapsed, 2),
        "peak_rss_mib": round(peak_rss_kb / 1024.0, 2),
        "peak_rss_gib": round(peak_rss_kb / (1024.0 * 1024.0), 3),
        "peak_vmpeak_gib": round(peak_vmsize_kb / (1024.0 * 1024.0), 3),
        "disk_spill_bytes": peak_scratch_bytes,
        "disk_spill_gib": round(peak_scratch_bytes / (1024.0 ** 3), 3),
        "major_page_faults": max_majflt,
        "error_message": error_msg,
    }


def main():
    parser = argparse.ArgumentParser(description="SpatialBench Memory Measurement Harness")
    parser.add_argument("--engines", default="sedonadb,duckdb,clickhouse,polaris,postgis,geopandas")
    parser.add_argument("--queries", default="q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12")
    parser.add_argument("--scale-factor", default="10")
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--mode", default="optimized")
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--python-bin", default=sys.executable)
    parser.add_argument("--benchmark-script", required=True)
    parser.add_argument("--output-dir", default="./results")
    parser.add_argument("--scratch-dir", default="/local/storage/liang/scratch_bench")
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    scratch_dir = Path(args.scratch_dir)

    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    queries = [q.strip() for q in args.queries.split(",") if q.strip()]

    # Parquet input size estimation for SF=10 (~5.6 GB)
    trip_dir = Path(args.data_dir) / "trip"
    parquet_bytes = get_dir_size_bytes(trip_dir) if trip_dir.exists() else 5.6 * (1024**3)

    print("==================================================================")
    print(" SpatialBench Memory & Disk Spilling Measurement Runner")
    print(f" Scale Factor : SF{args.scale_factor}")
    print(f" Engines      : {', '.join(engines)}")
    print(f" Queries      : {', '.join(queries)}")
    print(f" Mode         : {args.mode}")
    print(f" Parquet Size : {parquet_bytes / (1024**3):.2f} GiB")
    print(f" Scratch Path : {scratch_dir}")
    print("==================================================================")

    for engine in engines:
        print(f"\n>>> Profiling Engine: {engine} <<<")
        results = []
        for q in queries:
            print(f"  Measuring {q}...", end="", flush=True)
            res = run_measured_query(
                benchmark_script=args.benchmark_script,
                python_bin=args.python_bin,
                engine=engine,
                query=q,
                data_dir=args.data_dir,
                scale_factor=args.scale_factor,
                mode=args.mode,
                timeout_sec=args.timeout,
                scratch_dir=scratch_dir,
            )
            # Compute memory amplification ratio relative to Parquet file size
            peak_bytes = res["peak_rss_gib"] * (1024**3)
            res["memory_amplification"] = round(peak_bytes / parquet_bytes, 2)
            results.append(res)
            print(f" [{res['status'].upper()}] Time: {res['running_time_s']}s | Peak RSS: {res['peak_rss_gib']} GiB | Spill: {res['disk_spill_gib']} GiB | Amp: {res['memory_amplification']}x")

        # Save engine output json
        out_file = output_dir / f"{engine}_memory_sf{args.scale_factor}_{args.mode}.json"
        summary = {
            "engine": engine,
            "scale_factor": float(args.scale_factor),
            "mode": args.mode,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "parquet_size_gib": round(parquet_bytes / (1024**3), 2),
            "results": results,
        }
        with open(out_file, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"  -> Saved results to {out_file}")

        # Also save alias if engine is polaris or spatial_polars
        if engine == "polaris":
            alias_file = output_dir / f"spatial_polars_memory_sf{args.scale_factor}_{args.mode}.json"
            with open(alias_file, "w") as f:
                json.dump(summary, f, indent=2)
        elif engine == "spatial_polars":
            alias_file = output_dir / f"polaris_memory_sf{args.scale_factor}_{args.mode}.json"
            with open(alias_file, "w") as f:
                json.dump(summary, f, indent=2)

    print("\n[SUCCESS] Memory profiling suite completed.")


if __name__ == "__main__":
    main()
