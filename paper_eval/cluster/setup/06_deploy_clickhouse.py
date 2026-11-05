#!/usr/bin/env python3
import concurrent.futures
import os
import subprocess
import sys

PEM_PATH = os.path.expanduser("~/.ssh/liang_aws.pem")

ALL_NODES = [
    ("master",    "3.128.171.252"),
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

WORKER_NAMES = [f"worker-{i:02d}" for i in range(1, 17)]

NETWORK_XML = """<clickhouse>
    <listen_host>0.0.0.0</listen_host>
    <tcp_port>9010</tcp_port>
    <http_port>8123</http_port>
</clickhouse>
"""

# Build cluster.xml
shards_xml = []
for w in WORKER_NAMES:
    shards_xml.append(f"""        <shard>
            <replica>
                <host>{w}</host>
                <port>9010</port>
            </replica>
        </shard>""")
CLUSTER_XML = f"""<clickhouse>
    <remote_servers>
        <spatial_cluster>
{chr(10).join(shards_xml)}
        </spatial_cluster>
    </remote_servers>
</clickhouse>
"""

INSTALL_SCRIPT = f"""#!/bin/bash
set -e
cd /home/ubuntu
if [ ! -f /usr/bin/clickhouse ]; then
    curl https://clickhouse.com/ | sh
    sudo /home/ubuntu/clickhouse install -y --link
fi

sudo chmod 755 /home/ubuntu

sudo mkdir -p /etc/clickhouse-server/config.d

cat << 'EOF' | sudo tee /etc/clickhouse-server/config.d/network.xml > /dev/null
{NETWORK_XML}
EOF

cat << 'EOF' | sudo tee /etc/clickhouse-server/config.d/cluster.xml > /dev/null
{CLUSTER_XML}
EOF

sudo clickhouse restart || sudo clickhouse start
echo "CH_SUCCESS"
"""

def setup_node(name, ip):
    print(f"[{name}] Installing & configuring ClickHouse on {ip}...")
    ssh_cmd = [
        "ssh", "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "LogLevel=ERROR",
        "-o", "ConnectTimeout=25",
        "-i", PEM_PATH,
        f"ubuntu@{ip}",
        "bash -s"
    ]
    proc = subprocess.run(
        ssh_cmd,
        input=INSTALL_SCRIPT,
        capture_output=True,
        text=True,
        timeout=300
    )
    if proc.returncode != 0 or "CH_SUCCESS" not in proc.stdout:
        print(f"[{name}] ERROR:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}")
        return False
    print(f"[{name}] ClickHouse successfully installed and started.")
    return True

def main():
    print(f"Deploying ClickHouse Cluster across {len(ALL_NODES)} nodes in parallel...")
    with concurrent.futures.ThreadPoolExecutor(max_workers=17) as executor:
        futures = {executor.submit(setup_node, name, ip): name for name, ip in ALL_NODES}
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
        
    print("\nVerifying ClickHouse cluster configuration from master...")
    check_cmd = ["ssh", "sedona-master", "clickhouse-client --port 9010 --query \"SELECT count() FROM system.clusters WHERE cluster = 'spatial_cluster'\""]
    proc = subprocess.run(check_cmd, capture_output=True, text=True)
    print("Spatial cluster shards:", proc.stdout.strip())
    if proc.stdout.strip() == "16":
        print("ClickHouse cluster deployed successfully with 16 active shards!")
    else:
        print("Warning: unexpected shard count:", proc.stdout, proc.stderr)

if __name__ == "__main__":
    main()
