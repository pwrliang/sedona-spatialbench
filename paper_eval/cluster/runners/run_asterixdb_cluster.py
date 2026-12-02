#!/usr/bin/env python3
"""SpatialBench Runner for Apache AsterixDB 0.9.9 Cluster on HDFS.

Evaluates Apache AsterixDB 0.9.9 Cluster (16 workers, 128 cores, 477 GB RAM)
on SpatialBench SF100 queries Q1 to Q12.
"""

import argparse
import json
import statistics
import logging
import os
import sys
import time
import urllib.request
import urllib.error
import uuid

# AsterixDB SQL++ Queries for SpatialBench SF100
QUERIES = {
    "q1": """
USE spatialbench;
SELECT
   t.t_tripkey,
   st_x(st_geom_from_wkb(t.t_pickuploc)) AS pickup_longitude,
   st_y(st_geom_from_wkb(t.t_pickuploc)) AS pickup_latitude,
   t.t_totalamount,
   t.t_distance
FROM trip t
WHERE st_distance(st_make_point(-111.7635, 34.8697), st_geom_from_wkb(t.t_pickuploc)) <= 0.45
ORDER BY st_distance(st_make_point(-111.7635, 34.8697), st_geom_from_wkb(t.t_pickuploc)) ASC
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
   AVG(t.t_totalamount) AS avg_amount,
   AVG(t.t_distance) AS avg_distance
FROM trip t
WHERE st_distance(
    st_geom_from_text('POLYGON((-111.85 34.80, -111.70 34.80, -111.70 34.95, -111.85 34.95, -111.85 34.80))'),
    st_geom_from_wkb(t.t_pickuploc)
) <= 0.05
GROUP BY print_datetime(datetime(t.t_pickuptime), "YYYY-MM")
ORDER BY pickup_month;
""",

    "q4": """
USE spatialbench;
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM zone z
JOIN (
    SELECT t.t_pickuploc
    FROM trip t
    WHERE datetime(t.t_pickuptime) >= datetime('1995-01-01T00:00:00')
      AND datetime(t.t_pickuptime) < datetime('1995-02-01T00:00:00')
    ORDER BY t.t_tip DESC
    LIMIT 1000
) t ON st_intersects(st_geom_from_wkb(z.z_boundary), st_geom_from_wkb(t.t_pickuploc))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
LIMIT 100;
""",

    "q5": """
USE spatialbench;
SELECT
   c.c_custkey, c.c_name AS customer_name,
   print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS trip_month,
   COUNT(t.t_tripkey) AS trip_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
WHERE datetime(t.t_pickuptime) >= datetime('1995-01-01T00:00:00')
  AND datetime(t.t_pickuptime) < datetime('1996-01-01T00:00:00')
GROUP BY c.c_custkey, c.c_name, print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS trip_month
HAVING COUNT(t.t_tripkey) >= 10
ORDER BY trip_count DESC, c.c_custkey ASC, trip_month ASC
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
JOIN filtered_zones z ON st_intersects(st_geom_from_wkb(t.t_pickuploc), z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
LIMIT 100;
""",

    "q7": """
USE spatialbench;
WITH trip_lengths AS (
    SELECT
        t.t_tripkey,
        t.t_distance,
        st_distance(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(t.t_dropoffloc)) AS straight_line_distance
    FROM trip t
    WHERE t.t_distance > 0
)
SELECT
    COUNT(*) AS total_trips,
    COUNT(CASE WHEN straight_line_distance > 0 AND (t_distance / straight_line_distance) > 2.0 THEN 1 ELSE NULL END) AS detour_trips,
    AVG(CASE WHEN straight_line_distance > 0 THEN t_distance / straight_line_distance ELSE NULL END) AS avg_detour_ratio
FROM trip_lengths;
""",

    "q8": """
USE spatialbench;
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b
  ON st_distance(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(b.b_boundary)) <= 0.005
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC
LIMIT 100;
""",

    "q9": """
USE spatialbench;
WITH b1 AS (
    SELECT b.b_buildingkey AS id, st_geom_from_wkb(b.b_boundary) AS geom
    FROM building b
),
b2 AS (
    SELECT b.b_buildingkey AS id, st_geom_from_wkb(b.b_boundary) AS geom
    FROM building b
)
SELECT
    b1.id AS b1_id,
    b2.id AS b2_id,
    st_area(st_intersection(b1.geom, b2.geom)) /
        (st_area(b1.geom) + st_area(b2.geom) - st_area(st_intersection(b1.geom, b2.geom))) AS iou
FROM b1
JOIN b2 ON b1.id < b2.id AND st_intersects(b1.geom, b2.geom)
WHERE (st_area(b1.geom) + st_area(b2.geom) - st_area(st_intersection(b1.geom, b2.geom))) > 0
  AND st_area(st_intersection(b1.geom, b2.geom)) /
      (st_area(b1.geom) + st_area(b2.geom) - st_area(st_intersection(b1.geom, b2.geom))) >= 0.5
ORDER BY iou DESC, b1_id ASC, b2_id ASC
LIMIT 100;
""",

    "q10": """
USE spatialbench;
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(unix_time_from_datetime_in_secs(datetime(t.t_dropofftime)) - unix_time_from_datetime_in_secs(datetime(t.t_pickuptime))) AS avg_trip_duration,
   COUNT(t.t_tripkey) AS trip_count
FROM trip t
JOIN zone z ON st_contains(st_geom_from_wkb(z.z_boundary), st_geom_from_wkb(t.t_pickuploc))
GROUP BY z.z_zonekey, z.z_name
HAVING COUNT(t.t_tripkey) >= 1000
ORDER BY avg_trip_duration DESC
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
WITH top_trips AS (
    SELECT t.t_tripkey, st_geom_from_wkb(t.t_pickuploc) AS pickup_geom
    FROM trip t
    ORDER BY t.t_totalamount DESC
    LIMIT 100
),
ranked_neighbors AS (
    SELECT
        tt.t_tripkey,
        b.b_buildingkey,
        st_distance(tt.pickup_geom, st_geom_from_wkb(b.b_boundary)) AS distance,
        ROW_NUMBER() OVER (
            PARTITION BY tt.t_tripkey
            ORDER BY st_distance(tt.pickup_geom, st_geom_from_wkb(b.b_boundary)) ASC
        ) AS rank_val
    FROM top_trips tt
    JOIN building b ON true
)
SELECT
    rn.t_tripkey,
    AVG(rn.distance) AS avg_top5_dist
FROM ranked_neighbors rn
WHERE rn.rank_val <= 5
GROUP BY rn.t_tripkey
ORDER BY avg_top5_dist DESC
LIMIT 100;
"""
}


def run_asterixdb_query(sql, timeout=600, host="master", port=19002):
    """Executes a SQL++ query against AsterixDB cluster with timeout enforcement."""
    url = f"http://{host}:{port}/query/service"
    client_ctx_id = f"sb_{uuid.uuid4().hex[:12]}"
    payload = json.dumps({
        "statement": sql,
        "client_context_id": client_ctx_id,
        "timeout": f"{timeout}s"
    }).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/json"}
    )

    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout + 5) as response:
            duration = time.perf_counter() - start
            body = json.loads(response.read().decode("utf-8"))
            status = body.get("status")
            if status == "success":
                metrics = body.get("metrics", {})
                return {
                    "success": True,
                    "duration": duration,
                    "metrics": metrics,
                    "result_count": metrics.get("resultCount", 0),
                    "error": None,
                    "timeout": False
                }
            else:
                errors = body.get("errors", [])
                err_msg = "; ".join([e.get("msg", "") for e in errors])
                is_timeout = "timeout" in err_msg.lower()
                return {
                    "success": False,
                    "duration": duration if not is_timeout else None,
                    "metrics": None,
                    "result_count": 0,
                    "error": err_msg or "Unknown error",
                    "timeout": is_timeout
                }
    except urllib.error.HTTPError as e:
        duration = time.perf_counter() - start
        try:
            err_body = json.loads(e.read().decode("utf-8"))
            errors = err_body.get("errors", [])
            err_msg = "; ".join([err.get("msg", "") for err in errors])
        except Exception:
            err_msg = str(e)
        is_timeout = "timeout" in err_msg.lower() or e.code == 408
        if is_timeout:
            try:
                cancel_req = urllib.request.Request(
                    f"http://{host}:{port}/admin/requests/running?client_context_id={client_ctx_id}",
                    method="DELETE"
                )
                urllib.request.urlopen(cancel_req, timeout=5)
            except Exception:
                pass
        return {
            "success": False,
            "duration": duration if not is_timeout else None,
            "metrics": None,
            "result_count": 0,
            "error": err_msg,
            "timeout": is_timeout
        }
    except (TimeoutError, urllib.error.URLError) as e:
        duration = time.perf_counter() - start
        is_timeout = isinstance(e, TimeoutError) or "timed out" in str(e).lower()
        if is_timeout:
            try:
                cancel_req = urllib.request.Request(
                    f"http://{host}:{port}/admin/requests/running?client_context_id={client_ctx_id}",
                    method="DELETE"
                )
                urllib.request.urlopen(cancel_req, timeout=5)
            except Exception:
                pass
        return {
            "success": False,
            "duration": duration if not is_timeout else None,
            "metrics": None,
            "result_count": 0,
            "error": f"Query timed out after {timeout} seconds" if is_timeout else str(e),
            "timeout": is_timeout
        }
    except Exception as e:
        return {
            "success": False,
            "duration": None,
            "metrics": None,
            "result_count": 0,
            "error": str(e),
            "timeout": False
        }


def main():
    parser = argparse.ArgumentParser(description="AsterixDB Cluster SpatialBench Runner")
    parser.add_argument("--queries", default="q1,q2,q3,q4,q5,q6,q7,q8,q9,q10,q11,q12")
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=5)
    parser.add_argument("--host", default="master")
    parser.add_argument("--port", type=int, default=19002)
    parser.add_argument("--output", default="paper_eval/results/cluster_raw/asterixdb_cluster_sf100_default.json")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    target_queries = [q.strip().lower() for q in args.queries.split(",") if q.strip()]

    results = []
    for q_name in target_queries:
        if q_name not in QUERIES:
            logging.warning(f"Unknown query {q_name}, skipping")
            continue

        sql = QUERIES[q_name]
        logging.info(f"--- Running {q_name.upper()} ({args.warmup} warmup + {args.iterations} timed runs) ---")
        warmup_time = None
        run_times = []
        status_str = "SUCCESS"
        err_msg = None
        for iteration in range(1 - args.warmup, args.iterations + 1):
            is_warmup = iteration <= 0
            res = run_asterixdb_query(sql, timeout=args.timeout, host=args.host, port=args.port)
            if res["success"]:
                if is_warmup:
                    warmup_time = round(res["duration"], 4)
                else:
                    run_times.append(round(res["duration"], 4))
            else:
                status_str = "TIMEOUT" if res["timeout"] else "FAILED"
                err_msg = res["error"]
                break

        item = {"query": q_name, "status": status_str, "warmup_time": warmup_time, "error": err_msg}
        if status_str == "SUCCESS" and run_times:
            item["run_times"] = run_times
            for idx, t in enumerate(run_times, 1):
                item[f"run_{idx}"] = t
            item["mean"] = round(sum(run_times) / len(run_times), 4)
            item["std_dev"] = round(statistics.stdev(run_times), 4) if len(run_times) > 1 else 0.0
            item["min"] = min(run_times)
            item["max"] = max(run_times)
        else:
            item["mean"] = None
            item["run_times"] = run_times
            item["std_dev"] = None
        logging.info(f"Result for {q_name.upper()}: status={status_str}, mean={item['mean']}, std_dev={item['std_dev']}")
        results.append(item)

    os.makedirs(os.path.dirname(args.output), exist_ok=True)
    with open(args.output, "w") as f:
        json.dump(results, f, indent=2)
    logging.info(f"Saved results to {args.output}")


if __name__ == "__main__":
    main()
