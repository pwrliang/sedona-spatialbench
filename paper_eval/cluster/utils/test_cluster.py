import subprocess
import time
import json
import urllib.request
import sys
import os

def run_cmd(cmd):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True)

print("Stopping existing AsterixDB...")
run_cmd("curl -s -X POST http://master:19002/admin/shutdown?all=true")
time.sleep(2)
run_cmd("pkill -9 -f CCDriver")
for i in range(1, 17):
    run_cmd(f"ssh worker-{i:02d} 'pkill -9 -f \"NCService|NCDriver\"'")

print("Generating cc.conf for 16 nodes...")
conf = ["# AsterixDB 16-node cluster config"]
for i in range(1, 17):
    conf.append(f"[nc/worker-{i:02d}]")
    conf.append(f"address=worker-{i:02d}")
    conf.append("")

conf.append("""[nc]
app.class=org.apache.asterix.hyracks.bootstrap.NCApplication
command=asterixnc
jvm.args=-Xmx22g -Dlog4j2.configurationFile=file:/home/ubuntu/asterix/etc/log4j2.xml
txn.log.dir=/home/ubuntu/asterix/data/txnlog
core.dump.dir=/home/ubuntu/asterix/data/coredump
iodevices=/home/ubuntu/asterix/data/io1,/home/ubuntu/asterix/data/io2,/home/ubuntu/asterix/data/io3,/home/ubuntu/asterix/data/io4,/home/ubuntu/asterix/data/io5,/home/ubuntu/asterix/data/io6,/home/ubuntu/asterix/data/io7,/home/ubuntu/asterix/data/io8

[cc]
address=master
app.class=org.apache.asterix.hyracks.bootstrap.CCApplication

[common]
log.level=INFO
log.dir=/home/ubuntu/asterix/logs
compiler.sortmemory=512MB
compiler.joinmemory=1024MB
compiler.groupmemory=512MB
compiler.parallelism=0
compiler.parquet.filesplits=true
""")

os.makedirs("/home/ubuntu/asterix/conf", exist_ok=True)
with open("/home/ubuntu/asterix/conf/cc-16.conf", "w") as f:
    f.write("\n".join(conf))

print("Starting NCService on 16 workers in parallel...")
run_cmd("mkdir -p /home/ubuntu/asterix/logs")
procs = []
for i in range(1, 17):
    p = subprocess.Popen(
        f"ssh worker-{i:02d} 'mkdir -p /home/ubuntu/asterix/logs /home/ubuntu/asterix/data && nohup /home/ubuntu/asterix/bin/asterixncservice -logdir /home/ubuntu/asterix/logs > /home/ubuntu/asterix/logs/ncservice.out 2>&1 < /dev/null &'",
        shell=True
    )
    procs.append(p)

for p in procs:
    p.wait()

time.sleep(2)
print("Starting CCDriver on master...")
run_cmd("JAVA_OPTS='-Xmx8g' nohup /home/ubuntu/asterix/bin/asterixcc -config-file /home/ubuntu/asterix/conf/cc-16.conf > /home/ubuntu/asterix/logs/cc.log 2>&1 < /dev/null &")

print("Waiting for cluster to become ACTIVE with 16 nodes...")
start = time.time()
active = False
while time.time() - start < 60:
    time.sleep(2)
    try:
        req = urllib.request.urlopen("http://master:19002/admin/cluster", timeout=3)
        data = json.loads(req.read().decode())
        state = data.get("state")
        ncs = data.get("ncs", [])
        active_ncs = [nc for nc in ncs if nc.get("state") == "ACTIVE"]
        print(f"Cluster state: {state}, Active NCs: {len(active_ncs)}/16")
        if state == "ACTIVE" and len(active_ncs) == 16:
            active = True
            break
    except Exception as e:
        pass

if active:
    print("SUCCESS! AsterixDB 0.9.9 16-node cluster is ACTIVE!")
else:
    print("Cluster failed to reach ACTIVE with 16 nodes within timeout")
    sys.exit(1)
