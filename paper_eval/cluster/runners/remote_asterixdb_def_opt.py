#!/usr/bin/env python3
"""Remote runner on AWS sedona-master:
Evaluate Apache AsterixDB master (0.9.10-SNAPSHOT) across BOTH Default and Optimized modes
on 64 worker nodes for all 12 canonical SpatialBench queries (SF=100) with row-count verification.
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
LOG_FILE = "/home/ubuntu/logs/asterixdb_master_def_opt.log"
OUT_FILE = "/home/ubuntu/results/asterixdb_master_def_opt.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)

GT_ROWS = {"q1": 100, "q2": 1, "q3": 84, "q4": 614, "q5": 100, "q6": 19,
           "q7": 100, "q8": 100, "q9": 100, "q10": 100, "q11": 1, "q12": 100}

DEFAULT_QUERIES = {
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
   st_area(st_convex_hull(strict_st_union((SELECT VALUE st_geom_from_wkb(gi.t.t_dropoffloc) FROM g AS gi)))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month
GROUP AS g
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

# Optimized queries add official AsterixDB spatial-partitioning hints on spatial joins
OPTIMIZED_QUERIES = dict(DEFAULT_QUERIES)
OPTIMIZED_QUERIES["q8"] = """
USE spatialbench;
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t, building b
WHERE /*+ spatial-partitioning(-180.0, -90.0, 180.0, 90.0, 64, 64) */
  st_dwithin(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(b.b_boundary), 0.0045)
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100;
"""
OPTIMIZED_QUERIES["q9"] = """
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
    FROM b1, b2
    WHERE b1.id < b2.id
      AND /*+ spatial-partitioning(-180.0, -90.0, 180.0, 90.0, 64, 64) */ st_intersects(b1.geom, b2.geom)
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
"""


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


def exec_q(sql, timeout_s=240):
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


def start_cluster(workers, mode):
    logging.info(f"[AsterixDB master] Starting 64N cluster in {mode.upper()} mode...")
    subprocess.run("curl -s -X POST http://master:19002/admin/shutdown?all=true >/dev/null 2>&1 || true", shell=True)
    time.sleep(2)
    subprocess.run("pkill -9 -f CCDriver 2>/dev/null || true", shell=True)

    def _kill(w):
        subprocess.run(["ssh", "-o", "StrictHostKeyChecking=no", w, "pkill -9 -f 'NCService|NCDriver' 2>/dev/null || true"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_kill, workers))
    time.sleep(2)

    mem_mb = "32MB" if mode == "default" else "512MB"
    conf = [f"# AsterixDB master 64N ({mode})"]
    for w in workers:
        conf.append(f"[nc/{w}]")
        conf.append(f"address={w}")
        conf.append("")
    conf.append(f"""[nc]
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
compiler.sortmemory={mem_mb}
compiler.joinmemory={mem_mb}
compiler.groupmemory={mem_mb}
compiler.parallelism=0
""")
    conf_path = f"/home/ubuntu/asterix-master/cc-64-{mode}.conf"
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
        f"(export JAVA_HOME=/home/ubuntu/jdk-21; export PATH=$JAVA_HOME/bin:$PATH; JAVA_OPTS='-Xmx8g' nohup /home/ubuntu/asterix-master/bin/asterixcc -config-file {conf_path} > /home/ubuntu/asterix-master-logs/cc-{mode}.log 2>&1 &) < /dev/null > /dev/null 2>&1",
        shell=True
    )

    for _ in range(60):
        time.sleep(2)
        try:
            data = json.loads(urllib.request.urlopen("http://master:19002/admin/cluster", timeout=3).read().decode())
            active = [nc for nc in data.get("ncs", []) if nc.get("state") == "ACTIVE"]
            if data.get("state") == "ACTIVE" and len(active) == len(workers):
                logging.info(f"[AsterixDB master {mode}] ACTIVE with {len(active)}/{len(workers)} NCs!")
                time.sleep(2)
                ddl = Path("/home/ubuntu/create_tables_asterixdb.sql").read_text()
                exec_q(ddl, 60)
                return True
        except Exception:
            pass
    logging.error(f"[AsterixDB master {mode}] Failed to become ACTIVE.")
    return False


def exec_q_repeated(sql, timeout_s=240, warmup=1, runs=5):
    warmup_time = None
    for _ in range(warmup):
        w = exec_q(sql, timeout_s)
        if w["status"] != "SUCCESS":
            return w
        warmup_time = w["time_seconds"]
    run_times = []
    last_res = None
    for _ in range(runs):
        r = exec_q(sql, timeout_s)
        if r["status"] != "SUCCESS":
            r["warmup_time"] = warmup_time
            r["run_times"] = run_times
            return r
        run_times.append(r["time_seconds"])
        last_res = r
    return {
        "status": "SUCCESS",
        "time_seconds": round(sum(run_times) / len(run_times), 4),
        "warmup_time": warmup_time,
        "run_times": run_times,
        "std_dev": round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0,
        "min": min(run_times),
        "max": max(run_times),
        "row_count": last_res.get("row_count"),
    }


def main():
    workers = get_workers()
    ensure_hdfs()
    out = {"version": "0.9.10-SNAPSHOT (master 042cb230)", "default": {}, "optimized": {}}

    for mode, qmap in [("default", DEFAULT_QUERIES), ("optimized", OPTIMIZED_QUERIES)]:
        if not start_cluster(workers, mode):
            sys.exit(1)
        for i in range(1, 13):
            q = f"q{i}"
            to_s = 120 if q in ("q10", "q11", "q12") else 240
            logging.info(f"[AsterixDB master {mode.upper()} 64N] Running {q.upper()} (timeout={to_s}s)...")
            res = exec_q_repeated(qmap[q], to_s, warmup=1, runs=5)
            if res["status"] == "SUCCESS":
                res["expected_rows"] = GT_ROWS[q]
                res["row_match"] = (res["row_count"] == GT_ROWS[q])
            out[mode][q] = res
            logging.info(f"  [AsterixDB {mode.upper()}] {q.upper()}: {res}")
            with open(OUT_FILE, "w") as f:
                json.dump(out, f, indent=2)

    logging.info(f"DONE -> {OUT_FILE}")


if __name__ == "__main__":
    main()
