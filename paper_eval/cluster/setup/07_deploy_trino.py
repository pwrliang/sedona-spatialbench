#!/usr/bin/env python3
import concurrent.futures
import subprocess
import sys
import time

WORKERS = [f"worker-{i:02d}" for i in range(1, 17)]

SETUP_COORDINATOR_SCRIPT = """#!/bin/bash
set -e
mkdir -p /home/ubuntu/trino/data /home/ubuntu/trino/downloads
cd /home/ubuntu/trino/downloads

if [ ! -f jdk25.tar.gz ]; then
    echo "Downloading JDK 25..."
    curl -sSL -o jdk25.tar.gz https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5%2B8/OpenJDK25U-jdk_x64_linux_hotspot_25.0.5_8.tar.gz
fi

if [ ! -d /home/ubuntu/trino/jdk-25.0.5+8 ]; then
    tar -xzf jdk25.tar.gz -C /home/ubuntu/trino/
fi

if [ ! -f trino-server-484.tar.gz ]; then
    echo "Downloading Trino 484 Server..."
    curl -sSL -o trino-server-484.tar.gz https://github.com/trinodb/trino/releases/download/484/trino-server-484.tar.gz
fi

if [ ! -d /home/ubuntu/trino/trino-server-484 ]; then
    tar -xzf trino-server-484.tar.gz -C /home/ubuntu/trino/
fi

ln -sfn /home/ubuntu/trino/trino-server-484 /home/ubuntu/trino/server

if [ ! -f /home/ubuntu/trino/trino ]; then
    curl -sSL -o /home/ubuntu/trino/trino https://github.com/trinodb/trino/releases/download/484/trino-cli-484-executable.jar
    chmod +x /home/ubuntu/trino/trino
fi

mkdir -p /home/ubuntu/trino/trino-server-484/etc/catalog

# Node properties
cat << 'EOF' > /home/ubuntu/trino/trino-server-484/etc/node.properties
node.environment=spatialbench
node.id=coordinator
node.data-dir=/home/ubuntu/trino/data
EOF

# JVM config
cat << 'EOF' > /home/ubuntu/trino/trino-server-484/etc/jvm.config
-server
-Xmx24G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
-XX:+UnlockDiagnosticVMOptions
EOF

# Config properties (Coordinator)
cat << 'EOF' > /home/ubuntu/trino/trino-server-484/etc/config.properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8085
query.max-memory=350GB
query.max-memory-per-node=24GB
query.max-total-memory-per-node=26GB
discovery.uri=http://master:8085
EOF

# Hive catalog
cat << 'EOF' > /home/ubuntu/trino/trino-server-484/etc/catalog/hive.properties
connector.name=hive
fs.hadoop.enabled=true
hive.metastore=file
hive.metastore.catalog.dir=hdfs://master:9000/trino-hive-metastore
hive.parquet.use-column-names=false
EOF

echo "Packaging Trino distribution for workers..."
cd /home/ubuntu
tar --exclude='trino/downloads' --exclude='trino/data' -czf /tmp/trino_dist.tar.gz trino
echo "TRINO_COORD_READY"
"""

def main():
    print("Setting up Trino Coordinator on master...")
    proc = subprocess.run(["ssh", "sedona-master", "bash -s"], input=SETUP_COORDINATOR_SCRIPT, capture_output=True, text=True, timeout=600)
    print(proc.stdout)
    if proc.returncode != 0 or "TRINO_COORD_READY" not in proc.stdout:
        print("ERROR on master:", proc.stderr)
        sys.exit(1)
        
    print("Distributing Trino to 16 workers...")
    def setup_worker(w):
        scp_cmd = ["ssh", "sedona-master", f"scp -q /tmp/trino_dist.tar.gz {w}:/tmp/trino_dist.tar.gz"]
        subprocess.run(scp_cmd, check=True)
        worker_script = f"""
tar -xzf /tmp/trino_dist.tar.gz -C /home/ubuntu/
mkdir -p /home/ubuntu/trino/data
cat << 'EOF' > /home/ubuntu/trino/trino-server-484/etc/node.properties
node.environment=spatialbench
node.id={w}
node.data-dir=/home/ubuntu/trino/data
EOF

cat << 'EOF' > /home/ubuntu/trino/trino-server-484/etc/config.properties
coordinator=false
http-server.http.port=8085
query.max-memory=350GB
query.max-memory-per-node=24GB
query.max-total-memory-per-node=26GB
discovery.uri=http://master:8085
EOF

export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8
/home/ubuntu/trino/trino-server-484/bin/launcher restart
"""
        res = subprocess.run(["ssh", "sedona-master", f"ssh {w} 'bash -s'"], input=worker_script, capture_output=True, text=True, timeout=120)
        return res.returncode == 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as executor:
        futures = {executor.submit(setup_worker, w): w for w in WORKERS}
        for f in concurrent.futures.as_completed(futures):
            w = futures[f]
            try:
                ok = f.result()
                if not ok:
                    print(f"[{w}] Failed setup!")
            except Exception as e:
                print(f"[{w}] Exception: {e}")
                
    print("Starting Trino coordinator...")
    start_coord = """
export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8
/home/ubuntu/trino/trino-server-484/bin/launcher restart
sleep 10
/home/ubuntu/trino/trino --server http://127.0.0.1:8085 --execute "SELECT count(*) AS active_workers FROM system.runtime.nodes WHERE coordinator = false;"
"""
    proc = subprocess.run(["ssh", "sedona-master", start_coord], capture_output=True, text=True)
    print("Trino active workers output:\n", proc.stdout)

if __name__ == "__main__":
    main()
