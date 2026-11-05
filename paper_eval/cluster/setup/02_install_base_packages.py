#!/usr/bin/env python3
import concurrent.futures
import os
import subprocess
import sys
import time

PEM_PATH = os.path.expanduser("~/.ssh/liang_aws.pem")

ALL_NODES = [
    ("master",    "3.133.121.223"),
    ("worker-01", "18.226.180.205"),
    ("worker-02", "18.191.208.92"),
    ("worker-03", "18.227.107.176"),
    ("worker-04", "3.23.92.134"),
    ("worker-05", "3.21.93.67"),
    ("worker-06", "3.149.235.12"),
    ("worker-07", "3.140.196.198"),
    ("worker-08", "3.147.65.183"),
    ("worker-09", "3.140.188.163"),
    ("worker-10", "3.135.186.111"),
    ("worker-11", "3.149.12.164"),
    ("worker-12", "3.133.127.82"),
    ("worker-13", "16.59.32.53"),
    ("worker-14", "3.144.116.157"),
    ("worker-15", "18.216.138.143"),
    ("worker-16", "18.217.144.249"),
]

SETUP_SCRIPT = """#!/bin/bash
set -e
# Increase ssh limits
sudo sed -i 's/#MaxStartups.*/MaxStartups 100:30:200/' /etc/ssh/sshd_config
sudo sed -i 's/#MaxSessions.*/MaxSessions 100/' /etc/ssh/sshd_config
sudo systemctl reload ssh || sudo systemctl reload sshd || true

sudo systemctl stop unattended-upgrades apt-daily.timer apt-daily-upgrade.timer || true

# Wait for apt lock if held
for i in {1..60}; do
    if ! sudo fuser /var/lib/dpkg/lock-frontend >/dev/null 2>&1 && ! sudo fuser /var/lib/apt/lists/lock >/dev/null 2>&1; then
        break
    fi
    echo "Waiting for dpkg lock ($i/60)..."
    sleep 2
done

export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -qq
sudo apt-get install -y -qq openjdk-17-jdk python3-pip python3-venv python3-dev build-essential rsync curl wget htop iotop iftop net-tools unzip
sudo mkdir -p /opt
sudo chown -R ubuntu:ubuntu /opt
echo "SUCCESS"
"""

def install_on_node(name, ip):
    print(f"[{name}] Starting setup on {ip}...")
    ssh_cmd = [
        "ssh", "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "LogLevel=ERROR",
        "-o", "ConnectTimeout=20",
        "-i", PEM_PATH,
        f"ubuntu@{ip}",
        "bash -s"
    ]
    proc = subprocess.run(
        ssh_cmd,
        input=SETUP_SCRIPT,
        capture_output=True,
        text=True,
        timeout=300
    )
    if proc.returncode != 0 or "SUCCESS" not in proc.stdout:
        print(f"[{name}] ERROR: returncode={proc.returncode}\nOUT: {proc.stdout}\nERR: {proc.stderr}")
        return False
    print(f"[{name}] Setup completed successfully.")
    return True

def main():
    print(f"Installing base packages and tuning SSH across {len(ALL_NODES)} nodes in parallel...")
    with concurrent.futures.ThreadPoolExecutor(max_workers=17) as executor:
        futures = {executor.submit(install_on_node, name, ip): name for name, ip in ALL_NODES}
        failed = []
        for f in concurrent.futures.as_completed(futures):
            name = futures[f]
            try:
                if not f.result():
                    failed.append(name)
            except Exception as e:
                print(f"[{name}] Exception: {e}")
                failed.append(name)
    if failed:
        print(f"FAILED on nodes: {failed}")
        sys.exit(1)
    print("All 17 nodes successfully configured with Java 17 and base dependencies!")

if __name__ == "__main__":
    main()
