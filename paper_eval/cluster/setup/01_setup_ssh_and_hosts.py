#!/usr/bin/env python3
import concurrent.futures
import os
import subprocess
import sys
from pathlib import Path

PEM_PATH = os.path.expanduser("~/.ssh/liang_aws.pem")
DL190_PUB_KEY = Path("~/.ssh/id_rsa.pub").expanduser().read_text().strip()

MASTER_PUBLIC = "3.133.121.223"
MASTER_PRIVATE = "172.31.15.123"

WORKERS = [
    ("worker-01", "18.226.180.205", "172.31.9.155"),
    ("worker-02", "18.191.208.92",  "172.31.8.126"),
    ("worker-03", "18.227.107.176", "172.31.6.176"),
    ("worker-04", "3.23.92.134",    "172.31.8.51"),
    ("worker-05", "3.21.93.67",     "172.31.10.85"),
    ("worker-06", "3.149.235.12",   "172.31.4.56"),
    ("worker-07", "3.140.196.198",  "172.31.5.57"),
    ("worker-08", "3.147.65.183",   "172.31.0.186"),
    ("worker-09", "3.140.188.163",  "172.31.2.90"),
    ("worker-10", "3.135.186.111",  "172.31.2.219"),
    ("worker-11", "3.149.12.164",   "172.31.8.193"),
    ("worker-12", "3.133.127.82",   "172.31.2.3"),
    ("worker-13", "16.59.32.53",    "172.31.5.67"),
    ("worker-14", "3.144.116.157",  "172.31.2.228"),
    ("worker-15", "18.216.138.143", "172.31.9.138"),
    ("worker-16", "18.217.144.249", "172.31.8.78"),
]

HOSTS_ENTRIES = [
    f"{MASTER_PRIVATE} master",
] + [f"{priv} {name}" for name, pub, priv in WORKERS]
HOSTS_BLOCK = "\n" + "\n".join(HOSTS_ENTRIES) + "\n"

SSH_CONFIG_CONTENT = """Host *
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    LogLevel ERROR
"""

def run_ssh(host_ip, cmd, timeout=30):
    ssh_cmd = [
        "ssh", "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "LogLevel=ERROR",
        "-o", f"ConnectTimeout={timeout}",
        "-i", PEM_PATH,
        f"ubuntu@{host_ip}",
        cmd
    ]
    res = subprocess.run(ssh_cmd, capture_output=True, text=True, timeout=timeout+5)
    return res.returncode, res.stdout, res.stderr

def scp_file(host_ip, local_path, remote_path, timeout=30):
    scp_cmd = [
        "scp", "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "LogLevel=ERROR",
        "-i", PEM_PATH,
        local_path,
        f"ubuntu@{host_ip}:{remote_path}"
    ]
    res = subprocess.run(scp_cmd, capture_output=True, text=True, timeout=timeout)
    return res.returncode == 0

def configure_node(name, pub_ip):
    print(f"Configuring {name} ({pub_ip})...")
    # 1. Copy PEM as ~/.ssh/id_rsa
    scp_file(pub_ip, PEM_PATH, "/home/ubuntu/.ssh/id_rsa")
    
    # 2. Append dl190 public key to authorized_keys and set up ssh config
    remote_script = f"""
chmod 600 /home/ubuntu/.ssh/id_rsa
ssh-keygen -y -f /home/ubuntu/.ssh/id_rsa > /home/ubuntu/.ssh/id_rsa.pub
grep -qxF '{DL190_PUB_KEY}' /home/ubuntu/.ssh/authorized_keys || echo '{DL190_PUB_KEY}' >> /home/ubuntu/.ssh/authorized_keys
cat /home/ubuntu/.ssh/id_rsa.pub >> /home/ubuntu/.ssh/authorized_keys
sort -u /home/ubuntu/.ssh/authorized_keys -o /home/ubuntu/.ssh/authorized_keys
chmod 600 /home/ubuntu/.ssh/authorized_keys

cat << 'EOF' > /home/ubuntu/.ssh/config
{SSH_CONFIG_CONTENT}
EOF
chmod 600 /home/ubuntu/.ssh/config

sudo hostnamectl set-hostname {name}

# Add cluster entries to /etc/hosts if not present
grep -q 'master' /etc/hosts || echo "{HOSTS_BLOCK}" | sudo tee -a /etc/hosts > /dev/null
"""
    code, out, err = run_ssh(pub_ip, remote_script)
    if code != 0:
        print(f"Error configuring {name}: {err}")
        return False
    print(f"Done configuring {name}")
    return True

def main():
    print("Starting Cluster SSH & Networking Setup...")
    all_nodes = [("master", MASTER_PUBLIC)] + [(name, pub) for name, pub, _ in WORKERS]
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=17) as executor:
        futures = {executor.submit(configure_node, name, pub): name for name, pub in all_nodes}
        for f in concurrent.futures.as_completed(futures):
            name = futures[f]
            try:
                success = f.result()
                if not success:
                    print(f"FAILED on node {name}")
            except Exception as e:
                print(f"Exception on {name}: {e}")
                
    print("\nTesting internal passwordless SSH mesh from master...")
    check_script = """
for node in master """ + " ".join([w[0] for w in WORKERS]) + """; do
    res=$(ssh -o ConnectTimeout=3 $node "hostname" 2>&1)
    echo "master -> $node: $res"
done
"""
    code, out, err = run_ssh(MASTER_PUBLIC, check_script)
    print(out)
    if "Connection timed out" in out or "Permission denied" in out:
        print("ERROR: Internal SSH mesh failed!")
        sys.exit(1)
    else:
        print("SUCCESS: Internal SSH mesh is fully functional!")

if __name__ == "__main__":
    main()
