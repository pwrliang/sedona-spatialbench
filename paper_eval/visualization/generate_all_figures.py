#!/usr/bin/env python3
"""
Master Figure & Summary Generator for Sedona SpatialBench (PVLDB 2027).
Regenerates all paper figures (Figures 2, 3, 4, 5, 6, 7, 8) and Markdown summary
tables (Tables 3, 4, 5) into paper_eval/plots/ from paper_eval/results/.
"""
import subprocess
import sys
from pathlib import Path

VIS_DIR = Path(__file__).resolve().parent
BASE_DIR = VIS_DIR.parent

SCRIPTS = [
    ("Figure 2 & Table 3 Summary: Single-Node SF=10 Optimized (summarize_and_plot.py)",
     [sys.executable, str(VIS_DIR / "summarize_and_plot.py"),
      "--results-dir", str(BASE_DIR / "results"),
      "--output-dir", str(BASE_DIR / "plots"),
      "--sf", "10", "--mode", "optimized"]),
    ("Figure 5 & Table 4 Summary: Distributed 64N SF=100 Optimized (summarize_and_plot.py)",
     [sys.executable, str(VIS_DIR / "summarize_and_plot.py"),
      "--results-dir", str(BASE_DIR / "results"),
      "--output-dir", str(BASE_DIR / "plots"),
      "--sf", "100", "--mode", "optimized"]),
    ("Figure 3: Single-Node Peak Memory (plot_peak_memory.py)",
     [sys.executable, str(VIS_DIR / "plot_peak_memory.py")]),
    ("Figure 4: DuckDB Q10 Vertex Complexity (plot_duckdb_q10.py)",
     [sys.executable, str(VIS_DIR / "plot_duckdb_q10.py")]),
    ("Figure 6: Distributed Strong Scalability 1-64N (plot_strong_scalability.py)",
     [sys.executable, str(VIS_DIR / "plot_strong_scalability.py")]),
    ("Figure 7: Distributed Weak Scalability 1-64N (plot_weak_scalability.py)",
     [sys.executable, str(VIS_DIR / "plot_weak_scalability.py")]),
    ("Figure 8: Spatial Skew & Partitioning Balance (plot_spatial_skew.py)",
     [sys.executable, str(VIS_DIR / "plot_spatial_skew.py")]),
]

def main():
    print("=" * 76)
    print(" Regenerating All Paper Figures and Summary Tables from paper_eval/results/")
    print("=" * 76)
    for title, cmd in SCRIPTS:
        print(f"\n>> Running {title}...")
        subprocess.run(cmd, check=True)
    print("\n" + "=" * 76)
    print(f" All figures and summary tables generated in: {BASE_DIR / 'plots'}")
    print("=" * 76)

if __name__ == "__main__":
    main()
