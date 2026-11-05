#!/usr/bin/env python3
import subprocess
import sys
import time

MASTER_HOST = "sedona-master"

HADOOP_SETUP_SCRIPT = """#!/bin/bash
set -e
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

mkdir -p /opt/downloads
cd /opt/downloads

if [ ! -f hadoop-3.3.6.tar.gz ]; then
    echo "Downloading Hadoop 3.3.6..."
    curl -f -sSL -o hadoop-3.3.6.tar.gz https://mirrors.gigenet.com/apache/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz || \
    curl -f -sSL -o hadoop-3.3.6.tar.gz https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
fi

if [ ! -f /opt/hadoop-3.3.6/bin/hdfs ]; then
    echo "Extracting Hadoop 3.3.6..."
    rm -rf /opt/hadoop-3.3.6
    tar -xzf hadoop-3.3.6.tar.gz -C /opt
fi

ln -sfn /opt/hadoop-3.3.6 /opt/hadoop

# Write core-site.xml
cat << 'EOF' > /opt/hadoop/etc/hadoop/core-site.xml
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://master:9000</value>
    </property>
</configuration>
EOF

# Write hdfs-site.xml
cat << 'EOF' > /opt/hadoop/etc/hadoop/hdfs-site.xml
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>2</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>/home/ubuntu/hdfs/name</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>/home/ubuntu/hdfs/data</value>
    </property>
</configuration>
EOF

# Write hadoop-env.sh
sed -i 's|# export JAVA_HOME=.*|export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64|' /opt/hadoop/etc/hadoop/hadoop-env.sh
grep -q "JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64" /opt/hadoop/etc/hadoop/hadoop-env.sh || echo "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64" >> /opt/hadoop/etc/hadoop/hadoop-env.sh

# Write workers file
cat << 'EOF' > /opt/hadoop/etc/hadoop/workers
worker-01
worker-02
worker-03
worker-04
worker-05
worker-06
worker-07
worker-08
worker-09
worker-10
worker-11
worker-12
worker-13
worker-14
worker-15
worker-16
EOF

echo "Distributing Hadoop to all 16 workers..."
cat /opt/hadoop/etc/hadoop/workers | xargs -I {} -P 16 ssh {} "sudo mkdir -p /opt && sudo chown -R ubuntu:ubuntu /opt"
cat /opt/hadoop/etc/hadoop/workers | xargs -I {} -P 16 rsync -a /opt/hadoop-3.3.6/ {}:/opt/hadoop-3.3.6/
cat /opt/hadoop/etc/hadoop/workers | xargs -I {} -P 16 ssh {} "ln -sfn /opt/hadoop-3.3.6 /opt/hadoop && mkdir -p /home/ubuntu/hdfs/data"

mkdir -p /home/ubuntu/hdfs/name
echo "Formatting NameNode..."
/opt/hadoop/bin/hdfs namenode -format -force -nonInteractive

echo "Starting HDFS..."
/opt/hadoop/sbin/start-dfs.sh
sleep 10

echo "HDFS cluster report:"
/opt/hadoop/bin/hdfs dfsadmin -report | grep "Live datanodes"
"""

def main():
    print("Deploying Hadoop 3.3.6 HDFS across cluster...")
    proc = subprocess.run(
        ["ssh", MASTER_HOST, "bash -s"],
        input=HADOOP_SETUP_SCRIPT,
        capture_output=True,
        text=True,
        timeout=600
    )
    print("STDOUT:")
    print(proc.stdout)
    if proc.returncode != 0:
        print("STDERR:")
        print(proc.stderr)
        sys.exit(1)
    print("Hadoop HDFS deployed successfully!")

if __name__ == "__main__":
    main()
