#!/usr/bin/env python3
import subprocess
import sys

MASTER_HOST = "sedona-master"

SPARK_SETUP_SCRIPT = """#!/bin/bash
set -e
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

mkdir -p /opt/downloads
cd /opt/downloads

SPARK_VER="3.5.9"
SPARK_DIR="/opt/spark-${SPARK_VER}-bin-hadoop3"

if [ ! -f spark-${SPARK_VER}-bin-hadoop3.tgz ]; then
    echo "Downloading Spark ${SPARK_VER}..."
    curl -f -sSL -o spark-${SPARK_VER}-bin-hadoop3.tgz https://mirrors.gigenet.com/apache/spark/spark-${SPARK_VER}/spark-${SPARK_VER}-bin-hadoop3.tgz || \
    curl -f -sSL -o spark-${SPARK_VER}-bin-hadoop3.tgz https://archive.apache.org/dist/spark/spark-${SPARK_VER}/spark-${SPARK_VER}-bin-hadoop3.tgz
fi

if [ ! -d "${SPARK_DIR}" ]; then
    echo "Extracting Spark..."
    tar -xzf spark-${SPARK_VER}-bin-hadoop3.tgz -C /opt
fi

ln -sfn ${SPARK_DIR} /opt/spark

echo "Downloading Sedona shaded and GeoTools jars..."
cd /opt/spark/jars
SEDONA_JAR="sedona-spark-shaded-3.5_2.12-1.9.1.jar"
GEOTOOLS_JAR="geotools-wrapper-1.9.1-33.5.jar"

if [ ! -f "${SEDONA_JAR}" ]; then
    curl -f -sSL -O https://repo1.maven.org/maven2/org/apache/sedona/sedona-spark-shaded-3.5_2.12/1.9.1/${SEDONA_JAR}
fi

if [ ! -f "${GEOTOOLS_JAR}" ]; then
    curl -f -sSL -O https://repo1.maven.org/maven2/org/datasyslab/geotools-wrapper/1.9.1-33.5/${GEOTOOLS_JAR}
fi

# Write spark-env.sh
cat << 'EOF' > /opt/spark/conf/spark-env.sh
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_MASTER_HOST=master
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=8080
export PYSPARK_PYTHON=/opt/sedona-venv/bin/python3
export PYSPARK_DRIVER_PYTHON=/opt/sedona-venv/bin/python3
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
EOF

# Write spark-defaults.conf
cat << 'EOF' > /opt/spark/conf/spark-defaults.conf
spark.master                     spark://master:7077
spark.serializer                 org.apache.spark.serializer.KryoSerializer
spark.kryo.registrator           org.apache.sedona.viz.core.Serde.SedonaVizKryoRegistrator
spark.sql.extensions             org.apache.sedona.sql.SedonaSqlExtensions
spark.jars                       /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar
spark.driver.extraClassPath      /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar:/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar
spark.executor.extraClassPath    /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar:/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar
EOF

# Write workers file
cat << 'EOF' > /opt/spark/conf/workers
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

echo "Setting up Python virtual environment /opt/sedona-venv..."
if [ ! -d /opt/sedona-venv ]; then
    python3 -m venv /opt/sedona-venv
    /opt/sedona-venv/bin/pip install --upgrade pip
    /opt/sedona-venv/bin/pip install pyspark==3.5.5 apache-sedona==1.9.1 geopandas shapely pyarrow huggingface_hub trino clickhouse-driver pandas
fi

echo "Distributing Spark and Python venv to all 16 workers..."
cat /opt/spark/conf/workers | xargs -I {} -P 16 rsync -a ${SPARK_DIR}/ {}:${SPARK_DIR}/
cat /opt/spark/conf/workers | xargs -I {} -P 16 ssh {} "ln -sfn ${SPARK_DIR} /opt/spark"
cat /opt/spark/conf/workers | xargs -I {} -P 16 rsync -a /opt/sedona-venv/ {}:/opt/sedona-venv/

echo "Starting Spark cluster..."
/opt/spark/sbin/stop-all.sh || true
sleep 2
/opt/spark/sbin/start-all.sh
sleep 5

echo "Verifying Spark Master UI status via curl..."
curl -s http://master:8080/json/ | python3 -c "import sys, json; data=json.load(sys.stdin); print(f'Alive Workers: {len([w for w in data[\"workers\"] if w[\"state\"]==\"ALIVE\"])}/16, Total Cores: {data[\"cores\"]}, Total Mem: {data[\"memory\"]/1024:.1f} GB')"
"""

def main():
    print("Deploying Apache Spark 3.5.5 and Apache Sedona 1.9.1 across cluster...")
    proc = subprocess.run(
        ["ssh", MASTER_HOST, "bash -s"],
        input=SPARK_SETUP_SCRIPT,
        capture_output=True,
        text=True,
        timeout=1200
    )
    print("STDOUT:")
    print(proc.stdout)
    if proc.returncode != 0:
        print("STDERR:")
        print(proc.stderr)
        sys.exit(1)
    print("Spark and Sedona deployed successfully!")

if __name__ == "__main__":
    main()
