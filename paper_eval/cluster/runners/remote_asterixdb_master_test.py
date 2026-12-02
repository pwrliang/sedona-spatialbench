#!/usr/bin/env python3
"""Remote runner on AWS sedona-master to deploy and test Apache AsterixDB master (0.9.10-SNAPSHOT)
across 64 worker nodes on all 12 canonical SpatialBench queries (SF=100) with row-count checks.
"""
import concurrent.futures
import json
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
LOG_FILE = "/home/ubuntu/logs/asterixdb_master_64n.log"
OUT_FILE = "/home/ubuntu/results/asterixdb_master_64n.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)

GT_ROWS = {"q1": 100, "q2": 1, "q3": 84, "q4": 614, "q5": 100, "q6": 19,
           "q7": 100, "q8": 100, "q9": 100, "q10": 100, "q11": 1, "q12": 100}

ASTERIXDB_MASTER_QUERIES = {
    "q1": """
USE spatialbench;
SELECT
   t.t_tripkey,
   st_x(st_geom_from_wkb(t.t_pickuploc)) AS pickup_lon,
   st_y(st_geom_from_wkb(t.t_pickuploc)) AS pickup_lat,
   t.t_pickuptime,
   st_distance(st_geom_from_wkb(t.t_pickuploc), st_make_point(-111.7610, 34.8697)) AS distance_to_center
FROM trip t
WHERE st_dwithin(st_geom_from_wkb(t.t_pickuploc), st_make_point(-111.7610, 34.8697), 0.45)
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100;
""",
    "q2": """
USE spatialbench;
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
JOIN (SELECT z.z_name, st_geom_from_wkb(z.z_boundary) AS boundary FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1) z
  ON st_intersects(st_geom_from_wkb(t.t_pickuploc), z.boundary);
""",
    "q3": """
USE spatialbench;
SELECT
   print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(unix_time_from_datetime_in_secs(datetime(t.t_dropofftime)) - unix_time_from_datetime_in_secs(datetime(t.t_pickuptime))) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE st_dwithin(
    st_geom_from_wkb(t.t_pickuploc),
    st_geom_from_text('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))'),
    0.045
)
GROUP BY print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month
ORDER BY pickup_month;
""",
    "q4": """
USE spatialbench;
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM zone z
JOIN (
    SELECT t.t_pickuploc
    FROM trip t
    ORDER BY t.t_tip DESC, t.t_tripkey ASC
    LIMIT 1000
) top_trips
  ON st_within(st_geom_from_wkb(top_trips.t_pickuploc), st_geom_from_wkb(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC;
""",
    "q5": """
USE spatialbench;
SELECT
   c.c_custkey, c.c_name AS customer_name,
   print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month,
   st_area(st_convex_hull(st_union(st_geom_from_wkb(t.t_dropoffloc)))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month
HAVING COUNT(*) > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100;
""",
    "q6": """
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
FROM trip t
JOIN filtered_zones z ON st_within(st_geom_from_wkb(t.t_pickuploc), z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC;
""",
    "q7": """
USE spatialbench;
WITH trip_lengths AS (
    SELECT
        t.t_tripkey,
        t.t_distance AS reported_distance_m,
        st_distance(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(t.t_dropoffloc)) / 0.000009 AS line_distance_m
    FROM trip t
)
SELECT
    t.t_tripkey,
    t.reported_distance_m,
    t.line_distance_m,
    CASE WHEN t.line_distance_m = 0 THEN NULL ELSE t.reported_distance_m / t.line_distance_m END AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC, reported_distance_m DESC, t.t_tripkey ASC
LIMIT 100;
""",
    "q8": """
USE spatialbench;
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b
  ON st_dwithin(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(b.b_boundary), 0.0045)
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100;
""",
    "q9": """
USE spatialbench;
WITH b1 AS (
    SELECT b.b_buildingkey AS id, st_geom_from_wkb(b.b_boundary) AS geom FROM building b
),
b2 AS (
    SELECT b.b_buildingkey AS id, st_geom_from_wkb(b.b_boundary) AS geom FROM building b
),
pairs AS (
    SELECT
        b1.id AS building_1, b2.id AS building_2,
        st_area(b1.geom) AS area1, st_area(b2.geom) AS area2,
        st_area(st_intersection(b1.geom, b2.geom)) AS overlap_area
    FROM b1 JOIN b2 ON b1.id < b2.id AND st_intersects(b1.geom, b2.geom)
)
SELECT
    building_1, building_2, area1, area2, overlap_area,
    CASE
        WHEN overlap_area = 0 THEN 0.0
        WHEN (area1 + area2 - overlap_area) = 0 THEN 1.0
        ELSE overlap_area / (area1 + area2 - overlap_area)
    END AS iou
FROM pairs
ORDER BY iou DESC, building_1 ASC, building_2 ASC
LIMIT 100;
""",
    "q10": """
USE spatialbench;
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(unix_time_from_datetime_in_secs(datetime(t.t_dropofftime)) - unix_time_from_datetime_in_secs(datetime(t.t_pickuptime))) AS avg_duration,
   AVG(t.t_distance) AS avg_distance,
   COUNT(t.t_tripkey) AS num_trips
FROM zone z
LEFT OUTER JOIN trip t ON st_within(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC, z.z_zonekey ASC
LIMIT 100;
""",
    "q11": """
USE spatialbench;
SELECT COUNT(*) AS cross_zone_trip_count
FROM trip t
JOIN zone pickup_zone ON st_within(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(pickup_zone.z_boundary))
JOIN zone dropoff_zone ON st_within(st_geom_from_wkb(t.t_dropoffloc), st_geom_from_wkb(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey <> dropoff_zone.z_zonekey;
""",
    "q12": """
USE spatialbench;
WITH ranked_neighbors AS (
    SELECT
        t.t_tripkey,
        st_distance(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(b.b_boundary)) AS distance,
        ROW_NUMBER() OVER (
            PARTITION BY t.t_tripkey
            ORDER BY st_distance(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(b.b_boundary)) ASC
        ) AS rank_val
    FROM trip t
    JOIN building b ON true
)
SELECT rn.t_tripkey, AVG(rn.distance) AS avg_distance_to_5_nearest
FROM ranked_neighbors rn
WHERE rn.rank_val <= 5
GROUP BY rn.t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, rn.t_tripkey ASC
LIMIT 100;
""",
}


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


def deploy_asterix_master(workers):
    logging.info("[DEPLOY] Uploading asterix-master.zip and jdk21.tar.gz to HDFS and distributing to all 64 workers...")
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfs", "-mkdir", "-p", "/tmp/asterix_master"], check=True)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfs", "-put", "-f", "/home/ubuntu/asterix-master.zip", "/tmp/asterix_master/asterix-master.zip"], check=True)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfs", "-put", "-f", "/home/ubuntu/jdk21.tar.gz", "/tmp/asterix_master/jdk21.tar.gz"], check=True)

    # Extract on master
    subprocess.run("""
set -e
rm -rf /home/ubuntu/asterix-master /home/ubuntu/jdk-21 /tmp/ax_unpack
mkdir -p /home/ubuntu/jdk-21 /tmp/ax_unpack
unzip -q /home/ubuntu/asterix-master.zip -d /tmp/ax_unpack
mv /tmp/ax_unpack/apache-asterixdb-* /home/ubuntu/asterix-master
rm -rf /tmp/ax_unpack
tar -xzf /home/ubuntu/jdk21.tar.gz -C /home/ubuntu/jdk-21 --strip-components=1
chmod +x /home/ubuntu/asterix-master/bin/*
""", shell=True, check=True)

    def _setup_worker(w):
        cmd = """
set -e
pkill -9 -f 'NCService|NCDriver' 2>/dev/null || true
rm -rf /home/ubuntu/asterix-master /home/ubuntu/jdk-21 /tmp/ax_unpack /tmp/asterix-master.zip /tmp/jdk21.tar.gz
mkdir -p /home/ubuntu/jdk-21 /tmp/ax_unpack /home/ubuntu/asterix-master-data /home/ubuntu/asterix-master-logs
/opt/hadoop/bin/hdfs dfs -get -f /tmp/asterix_master/asterix-master.zip /tmp/asterix-master.zip
/opt/hadoop/bin/hdfs dfs -get -f /tmp/asterix_master/jdk21.tar.gz /tmp/jdk21.tar.gz
unzip -q /tmp/asterix-master.zip -d /tmp/ax_unpack
mv /tmp/ax_unpack/apache-asterixdb-* /home/ubuntu/asterix-master
rm -rf /tmp/ax_unpack
tar -xzf /tmp/jdk21.tar.gz -C /home/ubuntu/jdk-21 --strip-components=1
chmod +x /home/ubuntu/asterix-master/bin/*
rm -f /tmp/asterix-master.zip /tmp/jdk21.tar.gz
"""
        p = subprocess.run(["ssh", "-o", "StrictHostKeyChecking=no", w, "bash -s"], input=cmd, text=True, capture_output=True)
        if p.returncode != 0:
            raise RuntimeError(f"Worker {w} deploy failed: {p.stderr[-300:]}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_setup_worker, workers))
    logging.info("[DEPLOY] AsterixDB master + JDK 21 deployed to master and all 64 workers.")


def exec_q(sql, timeout_s=300):
    t0 = time.perf_counter()
    data = urllib.parse.urlencode({"statement": sql}).encode("utf-8")
    req = urllib.request.Request("http://master:19002/query/service", data=data)
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            dt = round(time.perf_counter() - t0, 3)
            if body.get("status") == "success":
                rows = body.get("results", [])
                return {"status": "SUCCESS", "time_seconds": dt, "row_count": len(rows), "sample": str(rows[0])[:160] if rows else None}
            errs = "; ".join(e.get("msg", "") for e in body.get("errors", []))
            return {"status": "FAILED", "time_seconds": None, "error": errs[:300]}
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode("utf-8"))
            errs = "; ".join(er.get("msg", "") for er in body.get("errors", []))
        except Exception:
            errs = str(e)
        return {"status": "FAILED", "time_seconds": None, "error": errs[:300]}
    except Exception as e:
        is_to = isinstance(e, TimeoutError) or "timed out" in str(e).lower()
        return {"status": "TIMEOUT" if is_to else "FAILED", "time_seconds": None, "error": str(e)[:300]}


def start_cluster(workers):
    subprocess.run("pkill -9 -f CCDriver 2>/dev/null || true", shell=True)
    conf = ["# AsterixDB master 64N config"]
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
compiler.sortmemory=128MB
compiler.joinmemory=128MB
compiler.groupmemory=128MB
compiler.parallelism=0
""")
    os.makedirs("/home/ubuntu/asterix-master-logs", exist_ok=True)
    conf_path = "/home/ubuntu/asterix-master/cc-64.conf"
    with open(conf_path, "w") as f:
        f.write("\n".join(conf))

    def _start_nc(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "(export JAVA_HOME=/home/ubuntu/jdk-21; export PATH=$JAVA_HOME/bin:$PATH; nohup /home/ubuntu/asterix-master/bin/asterixncservice -logdir /home/ubuntu/asterix-master-logs > /home/ubuntu/asterix-master-logs/ncservice.out 2>&1 &) < /dev/null > /dev/null 2>&1"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_start_nc, workers))
    time.sleep(3)
    subprocess.run(
        f"(export JAVA_HOME=/home/ubuntu/jdk-21; export PATH=$JAVA_HOME/bin:$PATH; JAVA_OPTS='-Xmx8g' nohup /home/ubuntu/asterix-master/bin/asterixcc -config-file {conf_path} > /home/ubuntu/asterix-master-logs/cc.log 2>&1 &) < /dev/null > /dev/null 2>&1",
        shell=True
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
                r = exec_q(ddl, 60)
                logging.info(f"[AsterixDB master] DDL result: {r}")
                return True
        except Exception:
            pass
    logging.error("[AsterixDB master] Cluster failed to become ACTIVE. CC log tail:")
    subprocess.run("tail -n 40 /home/ubuntu/asterix-master-logs/cc.log 2>/dev/null || true", shell=True)
    return False


def main():
    workers = get_workers()
    ensure_hdfs()
    deploy_asterix_master(workers)
    if not start_cluster(workers):
        sys.exit(1)

    out = {"version": "0.9.10-SNAPSHOT (master 042cb230)", "diagnostics": {}, "results": {}}
    # Diagnostic probe: check WKB parsing and timestamp format
    diag_sql = "USE spatialbench; SELECT t.t_tripkey, t.t_pickuptime, st_as_text(st_geom_from_wkb(t.t_pickuploc)) AS wkt FROM trip t LIMIT 1;"
    out["diagnostics"]["sample_trip"] = exec_q(diag_sql, 60)
    logging.info(f"[DIAG] sample_trip: {out['diagnostics']['sample_trip']}")

    for i in range(1, 13):
        q = f"q{i}"
        to_s = 120 if q in ("q10", "q11", "q12") else 240
        logging.info(f"[AsterixDB master 64N] Running {q.upper()} (timeout={to_s}s)...")
        res = exec_q(ASTERIXDB_MASTER_QUERIES[q], to_s)
        if res["status"] == "SUCCESS":
            res["expected_rows"] = GT_ROWS[q]
            res["row_match"] = (res["row_count"] == GT_ROWS[q])
        out["results"][q] = res
        logging.info(f"  [AsterixDB master 64N] {q.upper()}: {res}")
        with open(OUT_FILE, "w") as f:
            json.dump(out, f, indent=2)

    logging.info(f"DONE -> {OUT_FILE}")


if __name__ == "__main__":
    main()
