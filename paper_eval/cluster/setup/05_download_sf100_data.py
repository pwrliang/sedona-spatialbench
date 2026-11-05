#!/usr/bin/env python3
import concurrent.futures
import subprocess
import sys
import time
from huggingface_hub import HfApi

REPO_ID = "apache-sedona/spatialbench"
PREFIX = "v0.1.0/sf100/"
WORKERS = [f"worker-{i:02d}" for i in range(1, 17)]

def main():
    print("Enumerating SF100 files from Hugging Face...")
    api = HfApi()
    all_files = [f for f in api.list_repo_files(repo_id=REPO_ID, repo_type="dataset") if f.startswith(PREFIX)]
    
    target_files = []
    tables = ["building", "customer", "driver", "trip", "vehicle", "zone"]
    for f in all_files:
        rel = f[len(PREFIX):]
        parts = rel.split("/")
        if len(parts) == 2 and parts[0] in tables:
            target_files.append((parts[0], parts[1]))
            
    print(f"Total target SF100 files: {len(target_files)}")
    
    # Create HDFS directories
    print("Creating HDFS directories for SF100 tables...")
    mkdir_cmd = ["ssh", "sedona-master", "/opt/hadoop/bin/hdfs", "dfs", "-mkdir", "-p"] + [f"/data/sf100/{t}" for t in tables]
    subprocess.run(mkdir_cmd, check=True)
    
    # Check already present files
    res = subprocess.run(["ssh", "sedona-master", "/opt/hadoop/bin/hdfs", "dfs", "-ls", "-R", "/data/sf100"], capture_output=True, text=True)
    existing_hdfs_files = set()
    for line in res.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 8:
            existing_hdfs_files.add(parts[-1])
            
    missing_files = []
    for tbl, fn in target_files:
        hdfs_path = f"/data/sf100/{tbl}/{fn}"
        if hdfs_path not in existing_hdfs_files:
            missing_files.append((tbl, fn))
            
    print(f"Missing files to download: {len(missing_files)} / {len(target_files)}")
    if not missing_files:
        print("All SF100 files are already loaded in HDFS!")
        return

    # Assign files to workers round-robin
    worker_batches = {w: [] for w in WORKERS}
    for idx, item in enumerate(missing_files):
        w = WORKERS[idx % len(WORKERS)]
        worker_batches[w].append(item)
        
    print("Launching parallel downloads on 16 workers...")
    def run_worker_download(worker, items):
        if not items:
            return True
        lines = ["#!/bin/bash", "set -e"]
        for tbl, fn in items:
            url = f"https://huggingface.co/datasets/{REPO_ID}/resolve/main/{PREFIX}{tbl}/{fn}"
            hdfs_path = f"/data/sf100/{tbl}/{fn}"
            # Download and stream directly into HDFS
            lines.append(f'echo "Downloading {tbl}/{fn}..."')
            lines.append(f'curl -s -L "{url}" | /opt/hadoop/bin/hdfs dfs -put -f - "{hdfs_path}"')
            
        script = "\n".join(lines) + "\necho 'BATCH_DONE'\n"
        proc = subprocess.run(["ssh", "sedona-master", f"ssh {worker} 'bash -s'"], input=script, capture_output=True, text=True, timeout=600)
        if proc.returncode != 0 or "BATCH_DONE" not in proc.stdout:
            print(f"[{worker}] ERROR: {proc.stderr[:200]}")
            return False
        print(f"[{worker}] Completed {len(items)} files.")
        return True

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as executor:
        futures = {executor.submit(run_worker_download, w, items): w for w, items in worker_batches.items()}
        for f in concurrent.futures.as_completed(futures):
            w = futures[f]
            try:
                if not f.result():
                    print(f"[{w}] Failed!")
            except Exception as e:
                print(f"[{w}] Exception: {e}")
                
    # Verify final counts
    print("\nVerifying HDFS SF100 file counts:")
    verify_cmd = ["ssh", "sedona-master", "/opt/hadoop/bin/hdfs", "dfs", "-count", "-h", "/data/sf100/*"]
    subprocess.run(verify_cmd)

if __name__ == "__main__":
    main()
