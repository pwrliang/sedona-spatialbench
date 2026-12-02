#!/usr/bin/env python3
"""Remote runner on AWS sedona-master:
Evaluate Apache AsterixDB 0.9.10-SNAPSHOT (64N, optimized 512MB) on Q6 and Q2
across all 5 SpatialBench distributions (uniform, normal, diagonal, sierpinski, hierarchicalthomas).
"""
import concurrent.futures
import json
import statistics
import logging
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

os.makedirs("/home/ubuntu/logs", exist_ok=True)
os.makedirs("/home/ubuntu/results", exist_ok=True)
LOG_FILE = "/home/ubuntu/logs/asterixdb_dist_q6_q2.log"
OUT_FILE = "/home/ubuntu/results/asterixdb_dist_q6_q2.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)

DISTS = [
    ("uniform", "trip_dist_uniform", "/data/dist_sens_sf100/uniform/trip"),
    ("normal", "trip_dist_normal", "/data/dist_sens_sf100/normal/trip"),
    ("diagonal", "trip_dist_diagonal", "/data/dist_sens_sf100/diagonal/trip"),
    ("sierpinski", "trip_dist_sierpinski", "/data/dist_sens_sf100/sierpinski/trip"),
    ("hierarchicalthomas", "trip", None),
]


def get_workers():
    with open("/opt/spark/conf/workers") as f:
        return [l.strip() for l in f if l.strip() and not l.startswith("#")]


def ensure_hdfs():
    logging.info("[HDFS] Starting HDFS...")
    subprocess.run(["/opt/hadoop/sbin/start-dfs.sh"], check=False)
    for _ in range(45):
        p = subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "get"], capture_output=True, text=True)
        if "OFF" in p.stdout:
            logging.info("[HDFS] Safe mode OFF.")
            return
        time.sleep(3)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "leave"], check=False)


def exec_q(sql, timeout_s=600):
    t0 = time.perf_counter()
    data = urllib.parse.urlencode({"statement": sql}).encode("utf-8")
    req = urllib.request.Request("http://master:19002/query/service", data=data)
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        dt = round(time.perf_counter() - t0, 3)
        if body.get("status") == "success":
            results = body.get("results", [])
            return {
                "status": "SUCCESS",
                "time_seconds": dt,
                "row_count": len(results),
                "first_val": results[0] if results else None,
            }
        return {"status": "FAILED", "time_seconds": None, "error": str(body.get("errors", []))[:300]}
    except urllib.error.HTTPError as e:
        try:
            errs = str(json.loads(e.read().decode("utf-8")).get("errors", []))
        except Exception:
            errs = str(e)
        return {"status": "FAILED", "time_seconds": None, "error": errs[:300]}
    except Exception as e:
        is_to = isinstance(e, TimeoutError) or "timed out" in str(e).lower()
        return {"status": "TIMEOUT" if is_to else "FAILED", "time_seconds": None, "error": str(e)[:300]}


def start_cluster(workers):
    logging.info("[AsterixDB master] Starting 64N cluster in OPTIMIZED (512MB) mode...")
    subprocess.run("curl -s -X POST http://master:19002/admin/shutdown?all=true >/dev/null 2>&1 || true", shell=True)
    time.sleep(2)
    subprocess.run("pkill -9 -f CCDriver 2>/dev/null || true", shell=True)

    def _kill(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w, "pkill -9 -f 'NCService|NCDriver' 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_kill, workers))
    time.sleep(2)

    conf = ["# AsterixDB master 64N (optimized)"]
    for w in workers:
        conf.append(f"[nc/{w}]")
        conf.append(f"address={w}")
        conf.append("")
    conf.append("""[nc]
app.class=org.apache.asterix.hyracks.bootstrap.NCApplication
command=asterixnc
jvm.args=-Xmx22g
txn.log.dir=/home/ubuntu/asterix-master-data/txnlog
core.dump.dir=/home/ubuntu/asterix-master-data/coredump
iodevices=/home/ubuntu/asterix-master-data/io1,/home/ubuntu/asterix-master-data/io2,/home/ubuntu/asterix-master-data/io3,/home/ubuntu/asterix-master-data/io4,/home/ubuntu/asterix-master-data/io5,/home/ubuntu/asterix-master-data/io6,/home/ubuntu/asterix-master-data/io7,/home/ubuntu/asterix-master-data/io8

[cc]
address=master
app.class=org.apache.asterix.hyracks.bootstrap.CCApplication

[common]
log.level=INFO
log.dir=/home/ubuntu/asterix-master-logs
compiler.sortmemory=512MB
compiler.joinmemory=512MB
compiler.groupmemory=512MB
compiler.parallelism=0
""")
    conf_path = "/home/ubuntu/asterix-master/cc-64-dist.conf"
    with open(conf_path, "w") as f:
        f.write("\n".join(conf))

    def _start_nc(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "(export JAVA_HOME=/home/ubuntu/jdk-21; export PATH=$JAVA_HOME/bin:$PATH; nohup /home/ubuntu/asterix-master/bin/asterixncservice -logdir /home/ubuntu/asterix-master-logs > /home/ubuntu/asterix-master-logs/ncservice.out 2>&1 &) < /dev/null > /dev/null 2>&1"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_start_nc, workers))
    time.sleep(3)
    subprocess.run(
        f"(export JAVA_HOME=/home/ubuntu/jdk-21; export PATH=$JAVA_HOME/bin:$PATH; JAVA_OPTS='-Xmx8g' nohup /home/ubuntu/asterix-master/bin/asterixcc -config-file {conf_path} > /home/ubuntu/asterix-master-logs/cc-dist.log 2>&1 &) < /dev/null > /dev/null 2>&1",
        shell=True,
    )

    for _ in range(60):
        time.sleep(2)
        try:
            data = json.loads(urllib.request.urlopen("http://master:19002/admin/cluster", timeout=3).read().decode())
            active = [nc for nc in data.get("ncs", []) if nc.get("state") == "ACTIVE"]
            if data.get("state") == "ACTIVE" and len(active) == len(workers):
                logging.info(f"[AsterixDB master] ACTIVE with {len(active)}/{len(workers)} NCs!")
                time.sleep(2)
                ddl = Path("/home/ubuntu/create_tables_asterixdb.sql").read_text()
                res = exec_q(ddl, 60)
                logging.info(f"[AsterixDB] Base DDL: {res['status']}")
                return True
        except Exception:
            pass
    raise RuntimeError("AsterixDB failed to become ACTIVE with 64 NCs")


def q2_sql(tbl):
    return f"""
USE spatialbench;
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM {tbl} t
JOIN (SELECT z.z_name, st_geom_from_wkb(z.z_boundary) AS boundary FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1) z
  ON st_intersects(st_geom_from_wkb(t.t_pickuploc), z.boundary);
"""


def q6_sql(tbl):
    return f"""
USE spatialbench;
WITH filtered_zones AS (
    SELECT z.z_zonekey, z.z_name, st_geom_from_wkb(z.z_boundary) AS boundary
    FROM zone z
    WHERE st_intersects(
        st_geom_from_text('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'),
        st_geom_from_wkb(z.z_boundary)
    )
)
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups,
   AVG(t.t_distance) AS avg_distance,
   AVG(unix_time_from_datetime_in_secs(datetime(t.t_dropofftime)) - unix_time_from_datetime_in_secs(datetime(t.t_pickuptime))) AS avg_duration
FROM {tbl} t
JOIN filtered_zones z ON st_within(st_geom_from_wkb(t.t_pickuploc), z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC;
"""


def exec_q_repeated(sql, timeout_s=600, warmup=1, runs=5):
    warmup_time = None
    for _ in range(warmup):
        w = exec_q(sql, timeout_s=timeout_s)
        if w["status"] != "SUCCESS":
            return w
        warmup_time = w["time_seconds"]
    run_times = []
    last_r = None
    for _ in range(runs):
        r = exec_q(sql, timeout_s=timeout_s)
        if r["status"] != "SUCCESS":
            r["warmup_time"] = warmup_time
            r["run_times"] = run_times
            return r
        run_times.append(r["time_seconds"])
        last_r = r
    return {
        "status": "SUCCESS",
        "time_seconds": round(sum(run_times) / len(run_times), 4),
        "warmup_time": warmup_time,
        "run_times": run_times,
        "std_dev": round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0,
        "min": min(run_times),
        "max": max(run_times),
        "row_count": last_r.get("row_count"),
        "first_val": last_r.get("first_val"),
    }


def main():
    workers = get_workers()
    ensure_hdfs()
    start_cluster(workers)

    # Create external datasets for the 4 synthetic distributions
    for dist_key, tbl, hdfs_path in DISTS:
        if hdfs_path is not None:
            ddl = f"""
USE spatialbench;
DROP DATASET {tbl} IF EXISTS;
CREATE EXTERNAL DATASET {tbl}(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="{hdfs_path}"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);
"""
            r = exec_q(ddl, 60)
            logging.info(f"[AsterixDB] Created dataset {tbl} ({hdfs_path}): {r['status']}")

    out = {"engine": "asterixdb", "version": "0.9.10-SNAPSHOT", "nodes": 64, "distributions": {}}
    for dist_key, tbl, _ in DISTS:
        out["distributions"][dist_key] = {}
        for q_name, fn in [("q6", q6_sql), ("q2", q2_sql)]:
            logging.info(f"[AsterixDB 64N] dist={dist_key} {q_name.upper()}...")
            res = exec_q_repeated(fn(tbl), timeout_s=600, warmup=1, runs=5)
            out["distributions"][dist_key][q_name] = res
            logging.info(f"  -> dist={dist_key} {q_name.upper()}: {res}")
            with open(OUT_FILE, "w") as f:
                json.dump(out, f, indent=2)

    logging.info(f"DONE -> {OUT_FILE}")


if __name__ == "__main__":
    main()
