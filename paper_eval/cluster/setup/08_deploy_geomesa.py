#!/usr/bin/env python3
import subprocess
import sys

GEOMESA_SETUP = """#!/bin/bash
set -e
mkdir -p /home/ubuntu/geomesa
cd /home/ubuntu/geomesa

if [ ! -f geomesa-fs_2.12-5.4.0-bin.tar.gz ]; then
    echo "Downloading GeoMesa 5.4.0 FS binary..."
    curl -sSL -o geomesa-fs_2.12-5.4.0-bin.tar.gz https://github.com/locationtech/geomesa/releases/download/geomesa-5.4.0/geomesa-fs_2.12-5.4.0-bin.tar.gz
fi

if [ ! -d geomesa-fs_2.12-5.4.0 ]; then
    echo "Extracting GeoMesa 5.4.0..."
    tar -xzf geomesa-fs_2.12-5.4.0-bin.tar.gz
fi

JAR_PATH="/home/ubuntu/geomesa/geomesa-fs_2.12-5.4.0/dist/spark/geomesa-fs-spark-runtime_2.12-5.4.0.jar"
if [ -f "$JAR_PATH" ]; then
    echo "GEOMESA_READY: $JAR_PATH"
else
    echo "ERROR: GeoMesa jar not found at $JAR_PATH"
    exit 1
fi
"""

def main():
    print("Setting up GeoMesa 5.4.0 on master...")
    proc = subprocess.run(["ssh", "sedona-master", "bash -s"], input=GEOMESA_SETUP, capture_output=True, text=True, timeout=300)
    print(proc.stdout)
    if proc.returncode != 0:
        print("ERROR:", proc.stderr)
        sys.exit(1)
    print("GeoMesa 5.4.0 installed successfully on master!")

if __name__ == "__main__":
    main()
