# WherobotsDB Evaluation Guide — Replacing Apache Sedona in SpatialBench (PVLDB 2027)

This is a **self-contained guide** for running all distributed experiments with **WherobotsDB** to replace the Apache Sedona (`sedona_cluster`) results in *Sedona SpatialBench: A Modern Benchmark for Spatial Analytical Engines*. Because WherobotsDB shares the exact same Spatial SQL grammar as Apache Sedona, every query below runs verbatim.

---

## 1. Scope: Paper Artifacts Replaced by WherobotsDB

Your results will replace Apache Sedona across all **five** distributed evaluation components in Section 6:

| Exp | Paper Artifact | Queries | Cluster Scale | Data Scale | Output Filename(s) |
|---|---|---|---|---|---|
| **1a** | **Table 4, Fig. 5, Table 5, Sec. 6.3.4** | `Q1–Q12` | `64` workers | `SF = 100` (H-Thomas) | `wherobotsdb_cluster_sf100_optimized.json` |
| **1b** | **Sec. 6.3.3** (Default vs. Optimized) | `Q1–Q12` | `64` workers | `SF = 100` (H-Thomas) | `wherobotsdb_cluster_sf100_default.json` |
| **2** | **Fig. 6** (Strong Scaling) | `Q1, Q3, Q4, Q5, Q7` | `1, 2, 4, 8, 16, 32, 64` workers | `SF = 100` (fixed) | `wherobotsdb_cluster_sf100_nodes_{N}.json` |
| **3** | **Fig. 7** (Weak Scaling) | `Q1, Q3, Q4, Q5, Q6, Q7` | `1, 2, 4, 8, 16, 32, 64` workers | `SF = 6.25 × N` (`Trip`), `SF = 100` (dims) | `weak_scalability_wherobotsdb_64n.json` |
| **4** | **Figs. 8(b) & 9(b)** (Distribution Sensitivity) | `Q2, Q6` | `64` workers | `SF = 100` (5 distributions) | `wherobotsdb_dist_sens_sf100.json` |

*(Note: Single-node `SedonaDB 0.5.0` in Table 3 and OSC HPC `SedonaDB 0.5.0` in Table 5 are separate from distributed Apache Sedona and do **not** need to be rerun.)*

---

## 2. Hardware & Software Parity Requirements

To ensure fair comparison with the other 4 distributed engines (Trino 484, GeoMesa 5.4, ClickHouse 26.12.1, Apache AsterixDB 0.9.10-dev):
- **Target Cluster Hardware:** 1 coordinator + up to **64 workers**, each equivalent to AWS **`m7i.2xlarge`** (**8 vCPUs, 32 GB RAM** per worker → **512 vCPUs, 2,048 GB RAM** at 64 workers).
- **Storage:** Standard uncompressed/Snappy **Parquet** files on S3 or HDFS (do **not** pre-sort/Z-order or pre-index Parquet files into GeoParquet/Iceberg spatial indexes unless explicitly noted as an additional ablation).
- **Metadata to Record (for Table 2 & Section 5.3):**
  - Exact **WherobotsDB version** and underlying **Spark version**
  - Cloud instance type, vCPUs/RAM per worker, and storage backend (S3 / HDFS)
  - Exact configuration parameters changed between `default` (factory WherobotsDB defaults) and `optimized` (e.g., shuffle partitions, memory settings, Havasu/Sedona spatial join settings).

---

## 3. Execution Protocol (Strict Paper Rules)

1. **1 Warmup + 5 Timed Runs:** For every query, execute **1 untimed cold/warmup run** (record as `warmup_time`, used in Section 6.3.4 Cold-Start vs. Warmed-Up analysis), followed immediately by **5 timed runs** (`run_times`). Report arithmetic `mean` and sample standard deviation (`std_dev`, `ddof=1`).
2. **Materialization Rule:** Every query **must materialize all output rows** (e.g., `df.collect()` or counting/fetching the full result set on the driver) — do not time lazy plan creation.
3. **Hard Timeout:**
   - **1,800s (30 min)** per query across all experiments (Table 4, strong scaling, weak scaling, and distribution sensitivity).
   - If the warmup or any timed run exceeds the 30-minute timeout or fails (OOM/stage error), abort that query immediately and record `"status": "TLE"` or `"status": "FAILED"` with the error message.
4. **No Precomputation:** Register raw Parquet tables as temporary views (`trip`, `zone`, `building`, `customer`, `driver`, `vehicle`) directly before running. Do not persist query results or pre-built indexes across queries.
5. **Mandatory Row-Count Verification (`SF = 100` H-Thomas):** Verify every completed query matches these exact ground-truth outputs:

| Query | Expected Row Count | Extra Verification |
|---|---:|---|
| `Q1` | `100` | `LIMIT 100` |
| `Q2` | `1` | Scalar count = **`53348`** |
| `Q3` | `84` | Monthly groups |
| `Q4` | `614` | Distinct zones |
| `Q5` | `100` | `LIMIT 100` |
| `Q6` | `19` | Distinct zones |
| `Q7` | `100` | `LIMIT 100` |
| `Q8` | `100` | `LIMIT 100` |
| `Q9` | `100` | `LIMIT 100` |
| `Q10` | `100` | `LIMIT 100` |
| `Q11` | `1` | Single scalar count |
| `Q12` | `100` | `LIMIT 100` |

---

## 4. Datasets & Data Generation

### 4.1 Standard `SF = 100` Dataset (Exp 1 & Exp 2)
Download directly from Hugging Face (`apache-sedona/spatialbench`, `v0.1.0`) or generate via `spatialbench-cli`:
```bash
spatialbench-cli --scale-factor 100 --format parquet --output-dir /path/to/sf100
```
Tables: `trip` (600M rows, ~56 GB Parquet), `zone` (454,710 polygons), `building` (86,438 polygons), `customer` (300,000 rows), `driver`, `vehicle`.

### 4.2 Weak-Scaling `Trip` Datasets (Exp 3)
Hold all dimension tables fixed at `SF = 100`, and scale **only** `trip` proportionally at **`SF = 6.25` per worker** (37.5M rows/worker):
- `1` node → `SF = 6.25` (37.5M rows)
- `2` nodes → `SF = 12.5` (75M rows)
- `4` nodes → `SF = 25` (150M rows)
- `8` nodes → `SF = 50` (300M rows)
- `16` nodes → `SF = 100` (600M rows)
- `32` nodes → `SF = 200` (1.2B rows)
- `64` nodes → `SF = 400` (2.4B rows)

Generate `SF = 400` once with `--parts 64` (or generate per scale) and read the first `N` parts (or `SF = 6.25 * N` directly) at each cluster size `N`:
```bash
spatialbench-cli --scale-factor 400 --tables trip --format parquet --parts 64 --output-dir /path/to/sf400_trip
```

### 4.3 Distribution Sensitivity `Trip` Datasets (Exp 4, `SF = 100`)
Hold dimension tables fixed at `SF = 100`. Reuse Exp 1a for the default `hierarchicalthomas` distribution, and generate **only** `trip` at `SF = 100` for the 4 synthetic distributions using:
```bash
spatialbench-cli --scale-factor 100 --tables trip --format parquet --parts 64 --config <dist>.yml --output-dir /path/to/dist/<dist>
```

Use these exact YAML configs:

```yaml
# uniform.yml
trip:
  dist_type: Uniform
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: none
```

```yaml
# normal.yml
trip:
  dist_type: Normal
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: normal
    mu: 0.5
    sigma: 0.15
```

```yaml
# diagonal.yml
trip:
  dist_type: Diagonal
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: diagonal
    percentage: 0.5
    buffer: 0.05
```

```yaml
# sierpinski.yml
trip:
  dist_type: Sierpinski
  geom_type: point
  dim: 2
  seed: 56789
  width: 0.0
  height: 0.0
  maxseg: 0
  polysize: 0.0
  params:
    type: none
```

---

## 5. Canonical SpatialBench SQL Queries (`Q1–Q12`, WherobotsDB / Sedona Grammar)

Register the six Parquet tables as views `trip`, `zone`, `building`, `customer`, `driver`, `vehicle`, then execute these exact SQL statements:

### Q1 — Proximity Search
```sql
SELECT
   t.t_tripkey, ST_X(ST_GeomFromWKB(t.t_pickuploc)) AS pickup_lon, ST_Y(ST_GeomFromWKB(t.t_pickuploc)) AS pickup_lat, t.t_pickuptime,
   ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromText('POINT (-111.7610 34.8697)')) AS distance_to_center
FROM trip t
WHERE ST_DWithin(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromText('POINT (-111.7610 34.8697)'), 0.45)
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100
```

### Q2 — Multi-Polygon Zone Containment
```sql
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
WHERE ST_Intersects(ST_GeomFromWKB(t.t_pickuploc), (SELECT ST_GeomFromWKB(z.z_boundary) FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1))
```

### Q3 — Bounding Box Spatial Aggregation
```sql
SELECT
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month, COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance, AVG(UNIX_TIMESTAMP(t.t_dropofftime) - UNIX_TIMESTAMP(t.t_pickuptime)) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE ST_DWithin(
             ST_GeomFromWKB(t.t_pickuploc),
             ST_GeomFromText('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))'),
             0.045
     )
GROUP BY pickup_month
ORDER BY pickup_month
```

### Q4 — High-Value Trip Zone Distribution
```sql
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM
   zone z
       JOIN (
       SELECT t.t_pickuploc
       FROM trip t
       ORDER BY t.t_tip DESC, t.t_tripkey ASC
       LIMIT 1000
   ) top_trips ON ST_Within(ST_GeomFromWKB(top_trips.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
```

### Q5 — Customer Travel Convex Hull
```sql
SELECT
   c.c_custkey, c.c_name AS customer_name,
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month,
   ST_Area(ST_ConvexHull(ST_Collect_Agg(ST_GeomFromWKB(t.t_dropoffloc)))) AS monthly_travel_hull_area,
   COUNT(*) as dropoff_count
FROM trip t JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
```

### Q6 — Bounding Box Zone Join
```sql
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups, AVG(t.t_distance) AS avg_distance,
   AVG(UNIX_TIMESTAMP(t.t_dropofftime) - UNIX_TIMESTAMP(t.t_pickuptime)) AS avg_duration
FROM trip t, zone z
WHERE ST_Intersects(ST_GeomFromText('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'), ST_GeomFromWKB(z.z_boundary))
 AND ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
```

### Q7 — Route Detour Detection
```sql
WITH trip_lengths AS (
   SELECT
       t.t_tripkey,
       t.t_distance AS reported_distance_m,
       ST_Length(
               ST_MakeLine(
                       ST_GeomFromWKB(t.t_pickuploc),
                       ST_GeomFromWKB(t.t_dropoffloc)
               )
       ) / 0.000009 AS line_distance_m
   FROM trip t
)
SELECT
   t.t_tripkey,
   t.reported_distance_m,
   t.line_distance_m,
   t.reported_distance_m / NULLIF(t.line_distance_m, 0) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC NULLS LAST, reported_distance_m DESC, t.t_tripkey ASC
LIMIT 100
```

### Q8 — Building Proximity Distance Join
```sql
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t JOIN building b ON ST_DWithin(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary), 0.0045)
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100
```

### Q9 — Building Conflation and Overlap (IoU)
```sql
WITH b1 AS (
   SELECT b_buildingkey AS id, ST_GeomFromWKB(b_boundary) AS geom
   FROM building
),
    b2 AS (
        SELECT b_buildingkey AS id, ST_GeomFromWKB(b_boundary) AS geom
        FROM building
    ),
    pairs AS (
        SELECT
            b1.id AS building_1,
            b2.id AS building_2,
            ST_Area(b1.geom) AS area1,
            ST_Area(b2.geom) AS area2,
            ST_Area(ST_Intersection(b1.geom, b2.geom)) AS overlap_area
        FROM b1
                 JOIN b2
                      ON b1.id < b2.id
                          AND ST_Intersects(b1.geom, b2.geom)
    )
SELECT
   building_1,
   building_2,
   area1,
   area2,
   overlap_area,
   CASE
       WHEN overlap_area = 0 THEN 0.0
       WHEN (area1 + area2 - overlap_area) = 0 THEN 1.0
       ELSE overlap_area / (area1 + area2 - overlap_area)
       END AS iou
FROM pairs
ORDER BY iou DESC, building_1 ASC, building_2 ASC
LIMIT 100
```

### Q10 — Comprehensive Zone Trip Left Join
```sql
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(UNIX_TIMESTAMP(t.t_dropofftime) - UNIX_TIMESTAMP(t.t_pickuptime)) AS avg_duration,
   AVG(t.t_distance) AS avg_distance, COUNT(t.t_tripkey) AS num_trips
FROM zone z LEFT JOIN trip t ON ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC NULLS LAST, z.z_zonekey ASC
LIMIT 100
```

### Q11 — Cross-Zone Trip Transit Analysis
```sql
SELECT COUNT(*) AS cross_zone_trip_count
FROM
   trip t
       JOIN zone pickup_zone ON ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(pickup_zone.z_boundary))
       JOIN zone dropoff_zone ON ST_Within(ST_GeomFromWKB(t.t_dropoffloc), ST_GeomFromWKB(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey != dropoff_zone.z_zonekey
```

### Q12 — Top-$k$ Nearest Buildings Search (`ST_KNN`)
```sql
WITH trip_with_geom AS (
   SELECT t_tripkey, ST_GeomFromWKB(t.t_pickuploc) as pickup_geom
   FROM trip
),
    building_with_geom AS (
        SELECT ST_GeomFromWKB(b_boundary) as boundary_geom
        FROM building
    ),
    knn AS (
        SELECT
            t.t_tripkey,
            ST_Distance(t.pickup_geom, b.boundary_geom) AS distance_to_building
        FROM trip_with_geom t JOIN building_with_geom b
                                  ON ST_KNN(t.pickup_geom, b.boundary_geom, 5, FALSE)
    )
SELECT
   t_tripkey,
   AVG(distance_to_building) AS avg_distance_to_5_nearest
FROM knn
GROUP BY t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t_tripkey ASC
LIMIT 100
```

---

## 6. Exact Required JSON Output Schemas (Drop-In Compatible with Paper Scripts)

Please format your outputs to match these exact JSON schemas so our plotting scripts (`paper_eval/visualization/paper_scripts/`) can regenerate Figs. 5–9 and Tables 4–5 immediately:

### 6.1 Exp 1 & Exp 2 (`wherobotsdb_cluster_sf100_{optimized,default,nodes_N}.json`)
A JSON array with one object per query (`q1`..`q12` for Exp 1; `q1,q3,q4,q5,q7` for Exp 2):
```json
[
  {
    "query": "q1",
    "nodes": 64,
    "status": "SUCCESS",
    "row_count": 100,
    "mean": 3.795,
    "std_dev": 2.691,
    "warmup_time": 15.5393,
    "run_times": [8.2753, 4.3786, 2.1773, 2.1068, 2.0365],
    "effective_time": 3.795,
    "error": null
  },
  {
    "query": "q10",
    "nodes": 64,
    "status": "FAILED",
    "row_count": null,
    "mean": null,
    "std_dev": null,
    "warmup_time": null,
    "run_times": [],
    "effective_time": null,
    "error": "OOM or timeout message"
  }
]
```

### 6.2 Exp 3 (`weak_scalability_wherobotsdb_64n.json`)
```json
{
  "engine": "wherobotsdb",
  "nodes": [1, 2, 4, 8, 16, 32, 64],
  "workload_per_worker_records": 37500000,
  "results": {
    "1":  {"q1": 3.58, "q3": 4.92, "q4": 31.24, "q5": 29.47, "q6": 40.71, "q7": 6.92},
    "2":  {"q1": 3.53, "q3": 4.72, "q4": 25.27, "q5": 24.10, "q6": 49.50, "q7": 6.80},
    "64": {"q1": 5.51, "q3": 5.97, "q4": 17.38, "q5": 22.32, "q6": 464.58, "q7": 8.55}
  },
  "std_devs": {
    "1":  {"q1": 0.12, "q3": 0.15, "q4": 0.80, "q5": 0.50, "q6": 1.20, "q7": 0.18}
  }
}
```
*(Including `"std_devs"` enables error bars in Fig. 7; `"run_times"` per scale/query is also welcome.)*

### 6.3 Exp 4 (`wherobotsdb_dist_sens_sf100.json`)
```json
{
  "engine": "wherobotsdb",
  "nodes": 64,
  "protocol": "1 warmup + 5 timed runs",
  "distributions": {
    "uniform": {
      "q6": {"status": "SUCCESS", "time_seconds": 300.19, "warmup_time": 272.04, "run_times": [297.8, 275.2, 330.4, 289.7, 307.9], "std_dev": 20.70, "row_count": 26},
      "q2": {"status": "SUCCESS", "time_seconds": 181.64, "warmup_time": 180.10, "run_times": [181.2, 182.0, 181.5, 181.9, 181.6], "std_dev": 0.31, "row_count": 1}
    },
    "normal": {},
    "diagonal": {},
    "sierpinski": {},
    "hierarchicalthomas": {}
  }
}
```

---

## 7. Handoff Checklist

When experiments finish, please return a folder or PR containing:
- [ ] `wherobotsdb_cluster_sf100_optimized.json` (Exp 1a — 64N, Q1–Q12)
- [ ] `wherobotsdb_cluster_sf100_default.json` (Exp 1b — 64N default, Q1–Q12)
- [ ] `wherobotsdb_cluster_sf100_nodes_{1,2,4,8,16,32,64}.json` (Exp 2 — Strong Scaling)
- [ ] `weak_scalability_wherobotsdb_64n.json` (Exp 3 — Weak Scaling)
- [ ] `wherobotsdb_dist_sens_sf100.json` (Exp 4 — Distribution Sensitivity)
- [ ] `wherobotsdb_metadata.json` (WherobotsDB version, Spark version, cluster hardware spec, and `default` vs. `optimized` config diff)
- [ ] Confirmation that all completed `SF=100` queries matched the Section 3 ground-truth row counts (including `Q2 = 53348`).
