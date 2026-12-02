#!/usr/bin/env python3
"""DL190 Orchestrator: Canonical 5-run pass for Trino (Q1,Q3,Q4,Q5,Q7,Q8,Q9) & GeoMesa (Q1,Q3,Q7).
GUARANTEED AWS SHUTDOWN in try ... finally.
"""
import signal
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_all_aws_5run as M


def main():
    master_id, all_ids = M.get_all_instance_ids()

    def _sig_handler(signum, frame):
        M.log(f"[SIGNAL] Caught {signum}; shutting down AWS...")
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    try:
        M.start_aws_cluster(master_id, all_ids)
        subprocess.run(
            ["scp", "-q",
             str(M.RUNNERS_DIR / "canonical_queries.py"),
             str(M.RUNNERS_DIR / "geomesa_canonical_5run_sub.py"),
             str(M.RUNNERS_DIR / "remote_trino_geomesa_canonical_5run.py"),
             "sedona-master:/home/ubuntu/"],
            check=True,
        )
        subprocess.run(["ssh", "sedona-master", "python3 -u /home/ubuntu/remote_trino_geomesa_canonical_5run.py"], check=True)
    finally:
        subprocess.run(
            ["scp", "-q", "sedona-master:/home/ubuntu/results_5run/trino_geomesa_canonical_5run.json",
             str(M.OUT_LOCAL / "trino_geomesa_canonical_5run.json")],
            check=False,
        )
        M.stop_and_verify_aws_cluster(all_ids)


if __name__ == "__main__":
    main()
