# Apache Sedona Cluster Specification & Operational Guide

## 1. Executive Summary & Cluster Architecture
This document provides full technical context for the distributed **Apache Sedona (v1.9.1)** and **Apache Spark (v3.5.9)** cluster deployed on AWS EC2 across 17 instances (1 Master node + 16 Worker nodes), along with integrated external client machine configuration for **`dl190`**.

- **AWS Region**: `us-east-2` (US East, Ohio)
- **VPC CIDR**: `172.31.0.0/16`
- **Security Group**: `sg-08dcf0b1e99325e75` (`launch-wizard-1`)
  - **Inbound Rule 1**: TCP `22` from `0.0.0.0/0` (external SSH access)
  - **Inbound Rule 2**: All Traffic (`-1`) from `sg-08dcf0b1e99325e75` (internal cluster communication)
- **Total Compute Capacity**: 17 EC2 instances (`c5.2xlarge` equivalent: 8 vCPUs, ~32 GB RAM per worker node).
  - **Master Node**: 8 vCPUs, 32 GB RAM
  - **Worker Nodes**: 16 instances = 128 vCPUs, ~477 GB usable Spark worker memory.

---

## 2. Complete Node Inventory

| Alias / Hostname | Instance ID | Role | Private IP | Public IP | Cores | Memory | Disk |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `master` / `liang-master` | `i-004752a9074863cad` | Spark/HDFS/Trino Master | `172.31.15.123` | `3.128.171.252` | 8 | 32 GB | 191 GB |
| `worker-01` | `i-0bfd342629b1ea096` | Worker | `172.31.9.155` | `18.226.180.205` | 8 | 30.5 GB | 191 GB |
| `worker-02` | `i-0b77ad0b4b9bcf264` | Worker | `172.31.8.126` | `18.191.208.92` | 8 | 30.5 GB | 191 GB |
| `worker-03` | `i-0df817506ce838284` | Worker | `172.31.6.176` | `18.227.107.176` | 8 | 30.5 GB | 191 GB |
| `worker-04` | `i-0bb89d8382e31d27b` | Worker | `172.31.8.51` | `3.23.92.134` | 8 | 30.5 GB | 191 GB |
| `worker-05` | `i-0ed121705717591f4` | Worker | `172.31.10.85` | `3.21.93.67` | 8 | 30.5 GB | 191 GB |
| `worker-06` | `i-06997a36ae3c5c7b7` | Worker | `172.31.4.56` | `3.149.235.12` | 8 | 30.5 GB | 191 GB |
| `worker-07` | `i-09fe61d1a8aed4718` | Worker | `172.31.5.57` | `3.140.196.198` | 8 | 30.5 GB | 191 GB |
| `worker-08` | `i-08181e6f4e34dd26d` | Worker | `172.31.0.186` | `3.147.65.183` | 8 | 30.5 GB | 191 GB |
| `worker-09` | `i-0bd1cfb9edf7fe455` | Worker | `172.31.2.90` | `3.140.188.163` | 8 | 30.5 GB | 191 GB |
| `worker-10` | `i-0d14ba3cb9a6528a7` | Worker | `172.31.2.219` | `3.135.186.111` | 8 | 30.5 GB | 191 GB |
| `worker-11` | `i-03634a792f2e5b53c` | Worker | `172.31.8.193` | `3.149.12.164` | 8 | 30.5 GB | 191 GB |
| `worker-12` | `i-0885cb115dcf3cb45` | Worker | `172.31.2.3` | `3.133.127.82` | 8 | 30.5 GB | 191 GB |
| `worker-13` | `i-0634656fa29e8812a` | Worker | `172.31.5.67` | `16.59.32.53` | 8 | 30.5 GB | 191 GB |
| `worker-14` | `i-02cd402ba73e66d95` | Worker | `172.31.2.228` | `3.144.116.157` | 8 | 30.5 GB | 191 GB |
| `worker-15` | `i-0e7b7319914612b73` | Worker | `172.31.9.138` | `18.216.138.143` | 8 | 30.5 GB | 191 GB |
| `worker-16` | `i-0dc5ba7a19b080f0f` | Worker | `172.31.8.78` | `18.217.144.249` | 8 | 30.5 GB | 191 GB |

---

## 3. Access, Credentials & Networking

- **SSH Private Key (Local)**: `~/.ssh/liang_aws.pem`
- **Default SSH User**: `ubuntu`
- **Sudo Permissions**: Full passwordless `sudo` on all nodes.
- **SSH Command from Local**:
  ```bash
  ssh -i ~/.ssh/liang_aws.pem ubuntu@3.128.171.252
  ```
- **Internal Passwordless SSH Mesh**:
  - The private key is installed on every node at `/home/ubuntu/.ssh/id_rsa` (`0600`).
  - Strict host key checking is disabled in `/home/ubuntu/.ssh/config`.
  - Every node can connect to any other node directly without passwords via hostname (e.g. `ssh worker-03` or `ssh master`).
- **Hosts Resolution (`/etc/hosts`)**:
  Every node's `/etc/hosts` includes the cluster IP-to-hostname mappings (`master`, `worker-01` .. `worker-16`).

---

## 4. Software Stack & File System Layout

All software is identically installed across all 17 instances:

| Component | Version | Installation Path / Details |
| :--- | :--- | :--- |
| **Operating System** | Ubuntu 26.04 LTS (Resolute) | Linux kernel `7.0.0-1014-aws x86_64` |
| **Java** | OpenJDK 17.0.20 | `/usr/lib/jvm/java-17-openjdk-amd64` |
| **Apache Spark** | 3.5.9 (Hadoop 3 bin) | `/opt/spark` (symlink to `/opt/spark-3.5.9-bin-hadoop3`) |
| **Apache Sedona** | **1.9.1** (Latest release) | `sedona-spark-shaded-3.5_2.12-1.9.1.jar` in `/opt/spark/jars/` |
| **GeoTools Wrapper**| **1.9.1-33.5** | `geotools-wrapper-1.9.1-33.5.jar` in `/opt/spark/jars/` |
| **Python Environment**| Python 3.14.4 + Virtualenv | `/opt/sedona-venv` |
| **Python Packages** | `apache-sedona==1.9.1`, `pyspark==3.5.5`, `geopandas==1.2.0`, `shapely==2.2.0`, `pyproj`, `pyogrio` | `/opt/sedona-venv/lib/python3.14/site-packages/` |

---

## 5. Spark & Sedona Configuration Files

### 5.1 Environment Configuration (`/opt/spark/conf/spark-env.sh`)
```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_MASTER_HOST=master
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=8080
export PYSPARK_PYTHON=/opt/sedona-venv/bin/python3
export PYSPARK_DRIVER_PYTHON=/opt/sedona-venv/bin/python3
```

### 5.2 Spark Defaults (`/opt/spark/conf/spark-defaults.conf`)
```properties
spark.master                     spark://master:7077
spark.serializer                 org.apache.spark.serializer.KryoSerializer
spark.kryo.registrator           org.apache.sedona.viz.core.Serde.SedonaVizKryoRegistrator
spark.sql.extensions             org.apache.sedona.sql.SedonaSqlExtensions
spark.jars                       /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar
spark.driver.extraClassPath      /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar:/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar
spark.executor.extraClassPath    /opt/spark/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar:/opt/spark/jars/geotools-wrapper-1.9.1-33.5.jar
```

### 5.3 Workers Roster (`/opt/spark/conf/workers`)
Lists `worker-01` through `worker-16`.

### 5.4 System Profile (`/etc/profile.d/spark.sh`)
Automatically sets `SPARK_HOME=/opt/spark`, `JAVA_HOME`, and prepends `/opt/spark/bin`, `/opt/spark/sbin`, and `/opt/sedona-venv/bin` to `PATH`.

---

## 6. Client Machine Integration: `dl190`

The external development machine **`dl190`** (`cse-dnc196862d.coeit.osu.edu`, user `geng.161`) has been configured to directly operate, monitor, and submit jobs to the Sedona cluster.

### 6.1 Authentication & Configuration on `dl190`
- **Key Installed**: `~/.ssh/liang_aws.pem` (`chmod 600`).
- **Mutual Authorization**: `dl190`'s public key (`~/.ssh/id_rsa.pub`) is added to `/home/ubuntu/.ssh/authorized_keys` on `master`.
- **SSH Config Entry (`~/.ssh/config` on `dl190`)**:
  ```ssh-config
  Host sedona-master liang-master liang-spatialbench-master
      HostName 3.128.171.252
      User ubuntu
      IdentityFile ~/.ssh/liang_aws.pem
      IdentityFile ~/.ssh/id_rsa
      StrictHostKeyChecking no
      UserKnownHostsFile /dev/null
      LogLevel ERROR
  ```

### 6.2 The `sedona-cluster` CLI Tool on `dl190`
Located at `~/.local/bin/sedona-cluster` (in system `PATH`):

| Command | Purpose |
| :--- | :--- |
| `sedona-cluster status` | Queries cluster JSON API; displays master status, alive workers (16/16), and total cores/memory. |
| `sedona-cluster ssh` | Opens an interactive terminal session on `master`. |
| `sedona-cluster run <script.py>` | Copies a local Python script from `dl190` to `master` and executes it using `/opt/sedona-venv/bin/python3`. |
| `sedona-cluster sql "<query>"` | Runs an ad-hoc Spark-SQL / Sedona spatial query on the cluster. |
| `sedona-cluster ui` | Sets up an SSH port-forward tunnel (`8080:localhost:8080`) to view the Spark Master Web UI at `http://localhost:8080`. |

### 6.3 Quick Verification from `dl190`
Run from a shell on `dl190`:
```bash
# 1. Check cluster status
sedona-cluster status

# 2. Run a Sedona Python job
sedona-cluster run my_spatial_script.py

# 3. Direct SSH
ssh sedona-master
```

---

## 7. How to Operate & Submit Jobs Directly on Cluster

### 7.1 Cluster Lifecycle
From the master node (`ubuntu@master`):
```bash
# Start all services (Master + all 16 Workers)
/opt/spark/sbin/start-all.sh

# Stop all services
/opt/spark/sbin/stop-all.sh
```

### 7.2 Monitoring & Web UI
- **Spark Master URL**: `spark://master:7077`
- **Web UI URL**: `http://172.31.15.123:8080` (or `http://master:8080`)
- **To view Web UI in local browser**:
  ```bash
  ssh -N -L 8080:localhost:8080 -i ~/.ssh/liang_aws.pem ubuntu@3.128.171.252
  ```
  Then open `http://localhost:8080` in your browser.

### 7.3 Executing PySpark Scripts with Apache Sedona
Always use the virtual environment's Python binary:
```bash
/opt/sedona-venv/bin/python3 /path/to/your_script.py
```

Standard boilerplate for Python scripts:
```python
from pyspark.sql import SparkSession
from sedona.spark import SedonaContext

# Initialize Spark with Sedona registered
config = (
    SedonaContext.builder()
    .master("spark://master:7077")
    .appName("MySpatialJob")
    .getOrCreate()
)
spark = SedonaContext.create(config)

# Run standard Sedona SQL functions
df = spark.sql("""
    SELECT ST_Point(lon, lat) AS geom, ST_Buffer(ST_Point(lon, lat), 0.5) AS buffer
    FROM my_table
""")
```

### 7.4 Using Spark-SQL CLI
```bash
spark-sql --master spark://master:7077
```

### 7.5 Using Spark-Submit
```bash
spark-submit \
  --master spark://master:7077 \
  --class org.example.SpatialApp \
  my_app.jar
```

---

## 8. Verified Test Executions

1. **Sedona Geometry Processing**:
   - `ST_Point(-84.3880, 33.7490)` -> `POINT (-84.388 33.749)`
   - `ST_Area(ST_Buffer(..., 1.0))` -> `3.121445152258052`
2. **Distributed Spatial Join**:
   - Tested joining 100,000 spatial points against complex polygon boundaries using `ST_Contains`.
   - Workload was successfully dispatched across **128 parallel tasks** distributed across all 16 workers with zero failures:
     ```text
     +------------+--------------------+
     | region_name|points_inside_region|
     +------------+--------------------+
     |   West_Zone|               10900|
     |Midwest_Zone|               11610|
     +------------+--------------------+
     ```
3. **Remote Dispatch from `dl190`**:
   - Tested `sedona-cluster run ~/test_dl190_sedona.py` from `dl190`.
   - Successfully connected to `spark://master:7077`, executed `ST_Point` / `ST_Buffer` across the cluster, and printed results back to `dl190`.

---

## 9. Guidance & Best Practices for AI Agents Working on this Cluster

1. **Always Target `spark://master:7077`**: The cluster operates in Spark Standalone mode. Never use `local[*]` if you intend to benchmark distributed performance.
2. **Cluster File Transfers**:
   - If distributing input datasets (GeoJSON, WKT, Parquet, CSV), you can scp to `master` and use `rsync -av /path/to/data ubuntu@worker-XX:/path/to/data` across the high-speed VPC link (throughput is ~250–450 MB/s per node).
3. **Python 3.14 Serialization Note**:
   - When building DataFrames in PySpark, use `spark.sql("SELECT ...")` or `spark.read.parquet(...)` / `spark.read.format("geoparquet")` rather than passing large local Python dictionaries into `spark.createDataFrame(python_list)`, which uses standard pickle.
4. **Logs Location**:
   - Master logs: `/opt/spark/logs/spark-ubuntu-org.apache.spark.deploy.master.Master-*.out`
   - Worker logs: `/opt/spark/logs/spark-ubuntu-org.apache.spark.deploy.worker.Worker-*.out` on each worker node.
