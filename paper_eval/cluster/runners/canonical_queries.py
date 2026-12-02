"""Canonical SpatialBench SQL queries for Trino, GeoMesa, and AsterixDB.
Strictly semantically equivalent to Apache Sedona (run_sedona_cluster.py).
"""

TRINO_QUERIES = {
    'q1': '''
SELECT
   t.t_tripkey,
   ST_X(ST_GeomFromBinary(t.t_pickuploc)) AS pickup_lon,
   ST_Y(ST_GeomFromBinary(t.t_pickuploc)) AS pickup_lat,
   t.t_pickuptime,
   ST_Distance(ST_GeomFromBinary(t.t_pickuploc), ST_Point(-111.7610, 34.8697)) AS distance_to_center
FROM hive.sf100.trip t
WHERE ST_Distance(ST_GeomFromBinary(t.t_pickuploc), ST_Point(-111.7610, 34.8697)) <= 0.45
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100
''',
    'q2': '''
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM hive.sf100.trip t
JOIN (SELECT ST_GeomFromBinary(z_boundary) AS boundary FROM hive.sf100.zone WHERE z_name = 'Coconino County' LIMIT 1) z
  ON ST_Intersects(ST_GeomFromBinary(t.t_pickuploc), z.boundary)
''',
    'q3': '''
SELECT
   date_trunc('month', t.t_pickuptime) AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(date_diff('second', t.t_pickuptime, t.t_dropofftime)) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM hive.sf100.trip t
WHERE ST_Distance(
    ST_GeomFromBinary(t.t_pickuploc),
    ST_GeometryFromText('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))')
) <= 0.045
GROUP BY date_trunc('month', t.t_pickuptime)
ORDER BY pickup_month
''',
    'q4': '''
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM hive.sf100.zone z
JOIN (
    SELECT t.t_pickuploc
    FROM hive.sf100.trip t
    ORDER BY t.t_tip DESC, t.t_tripkey ASC
    LIMIT 1000
) top_trips
  ON ST_Within(ST_GeomFromBinary(top_trips.t_pickuploc), ST_GeomFromBinary(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
''',
    'q5': '''
SELECT
   c.c_custkey,
   c.c_name AS customer_name,
   date_trunc('month', t.t_pickuptime) AS pickup_month,
   ST_Area(convex_hull_agg(ST_GeomFromBinary(t.t_dropoffloc))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM hive.sf100.trip t
JOIN hive.sf100.customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, date_trunc('month', t.t_pickuptime)
HAVING COUNT(*) > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
''',
    'q6': '''
WITH filtered_zones AS (
    SELECT z_zonekey, z_name, ST_GeomFromBinary(z_boundary) AS boundary
    FROM hive.sf100.zone
    WHERE ST_Intersects(
        ST_GeometryFromText('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'),
        ST_GeomFromBinary(z_boundary)
    )
)
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups,
   AVG(t.t_distance) AS avg_distance,
   AVG(date_diff('second', t.t_pickuptime, t.t_dropofftime)) AS avg_duration
FROM hive.sf100.trip t
JOIN filtered_zones z ON ST_Within(ST_GeomFromBinary(t.t_pickuploc), z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
''',
    'q7': '''
WITH trip_lengths AS (
    SELECT
        t.t_tripkey,
        t.t_distance AS reported_distance_m,
        ST_Distance(ST_GeomFromBinary(t.t_pickuploc), ST_GeomFromBinary(t.t_dropoffloc)) / 0.000009 AS line_distance_m
    FROM hive.sf100.trip t
)
SELECT
    t.t_tripkey,
    t.reported_distance_m,
    t.line_distance_m,
    t.reported_distance_m / NULLIF(t.line_distance_m, 0) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC NULLS LAST, reported_distance_m DESC, t.t_tripkey ASC
LIMIT 100
''',
    'q8': '''
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM hive.sf100.trip t
JOIN hive.sf100.building b
  ON ST_Distance(ST_GeomFromBinary(t.t_pickuploc), ST_GeomFromBinary(b.b_boundary)) <= 0.0045
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100
''',
    'q9': '''
WITH b1 AS (
    SELECT b_buildingkey AS id, ST_GeomFromBinary(b_boundary) AS geom
    FROM hive.sf100.building
),
b2 AS (
    SELECT b_buildingkey AS id, ST_GeomFromBinary(b_boundary) AS geom
    FROM hive.sf100.building
),
pairs AS (
    SELECT
        b1.id AS building_1,
        b2.id AS building_2,
        ST_Area(b1.geom) AS area1,
        ST_Area(b2.geom) AS area2,
        ST_Area(ST_Intersection(b1.geom, b2.geom)) AS overlap_area
    FROM b1
    JOIN b2 ON b1.id < b2.id AND ST_Intersects(b1.geom, b2.geom)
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
LIMIT 100
''',
    'q10': '''
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(date_diff('second', t.t_pickuptime, t.t_dropofftime)) AS avg_duration,
   AVG(t.t_distance) AS avg_distance,
   COUNT(t.t_tripkey) AS num_trips
FROM hive.sf100.zone z
LEFT JOIN hive.sf100.trip t
  ON ST_Within(ST_GeomFromBinary(t.t_pickuploc), ST_GeomFromBinary(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC NULLS LAST, z.z_zonekey ASC
LIMIT 100
''',
    'q11': '''
SELECT COUNT(*) AS cross_zone_trip_count
FROM hive.sf100.trip t
JOIN hive.sf100.zone pickup_zone ON ST_Within(ST_GeomFromBinary(t.t_pickuploc), ST_GeomFromBinary(pickup_zone.z_boundary))
JOIN hive.sf100.zone dropoff_zone ON ST_Within(ST_GeomFromBinary(t.t_dropoffloc), ST_GeomFromBinary(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey <> dropoff_zone.z_zonekey
''',
    'q12': '''
WITH ranked_neighbors AS (
    SELECT
        t.t_tripkey,
        ST_Distance(ST_GeomFromBinary(t.t_pickuploc), ST_GeomFromBinary(b.b_boundary)) AS distance,
        ROW_NUMBER() OVER (
            PARTITION BY t.t_tripkey
            ORDER BY ST_Distance(ST_GeomFromBinary(t.t_pickuploc), ST_GeomFromBinary(b.b_boundary)) ASC
        ) AS rank_val
    FROM hive.sf100.trip t
    CROSS JOIN hive.sf100.building b
)
SELECT t_tripkey, AVG(distance) AS avg_distance_to_5_nearest
FROM ranked_neighbors
WHERE rank_val <= 5
GROUP BY t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t_tripkey ASC
LIMIT 100
''',
}

GEOMESA_QUERIES = {
    'q1': '''
SELECT
   t.t_tripkey,
   st_x(st_geomFromWKB(t.t_pickuploc)) AS pickup_lon,
   st_y(st_geomFromWKB(t.t_pickuploc)) AS pickup_lat,
   t.t_pickuptime,
   st_distance(st_geomFromWKB(t.t_pickuploc), st_point(-111.7610, 34.8697)) AS distance_to_center
FROM trip t
WHERE st_distance(st_geomFromWKB(t.t_pickuploc), st_point(-111.7610, 34.8697)) <= 0.45
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100
''',
    'q2': '''
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
WHERE st_intersects(st_geomFromWKB(t.t_pickuploc), (SELECT st_geomFromWKB(z_boundary) FROM zone WHERE z_name = 'Coconino County' LIMIT 1))
''',
    'q3': '''
SELECT
   date_trunc('month', t.t_pickuptime) AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(CAST(unix_timestamp(t.t_dropofftime) - unix_timestamp(t.t_pickuptime) AS DOUBLE)) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE st_distance(
    st_geomFromWKB(t.t_pickuploc),
    st_polygonFromText('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))')
) <= 0.045
GROUP BY date_trunc('month', t.t_pickuptime)
ORDER BY pickup_month
''',
    'q4': '''
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM zone z
JOIN (
    SELECT t.t_pickuploc
    FROM trip t
    ORDER BY t.t_tip DESC, t.t_tripkey ASC
    LIMIT 1000
) top_trips
  ON st_within(st_geomFromWKB(top_trips.t_pickuploc), st_geomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
''',
    'q5': '''
SELECT
   c.c_custkey, c.c_name AS customer_name,
   date_trunc('month', t.t_pickuptime) AS pickup_month,
   st_area(st_convexHull(st_geomFromWKT(CONCAT('MULTIPOINT(', CONCAT_WS(',', COLLECT_LIST(CONCAT('(', st_x(st_geomFromWKB(t.t_dropoffloc)), ' ', st_y(st_geomFromWKB(t.t_dropoffloc)), ')'))), ')')))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, date_trunc('month', t.t_pickuptime)
HAVING COUNT(*) > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
''',
    'q6': '''
WITH filtered_zones AS (
    SELECT z_zonekey, z_name, st_geomFromWKB(z_boundary) AS boundary
    FROM zone
    WHERE st_intersects(
        st_polygonFromText('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'),
        st_geomFromWKB(z_boundary)
    )
)
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups,
   AVG(t.t_distance) AS avg_distance,
   AVG(CAST(unix_timestamp(t.t_dropofftime) - unix_timestamp(t.t_pickuptime) AS DOUBLE)) AS avg_duration
FROM trip t
JOIN filtered_zones z ON st_within(st_geomFromWKB(t.t_pickuploc), z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
''',
    'q7': '''
WITH trip_lengths AS (
    SELECT
        t.t_tripkey,
        t.t_distance AS reported_distance_m,
        st_distance(st_geomFromWKB(t.t_pickuploc), st_geomFromWKB(t.t_dropoffloc)) / 0.000009 AS line_distance_m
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
''',
    'q8': '''
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b
  ON st_distance(st_geomFromWKB(t.t_pickuploc), st_geomFromWKB(b.b_boundary)) <= 0.0045
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100
''',
    'q9': '''
WITH b1 AS (
    SELECT b_buildingkey AS id, st_geomFromWKB(b_boundary) AS geom FROM building
),
b2 AS (
    SELECT b_buildingkey AS id, st_geomFromWKB(b_boundary) AS geom FROM building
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
LIMIT 100
''',
    'q10': '''
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(CAST(unix_timestamp(t.t_dropofftime) - unix_timestamp(t.t_pickuptime) AS DOUBLE)) AS avg_duration,
   AVG(t.t_distance) AS avg_distance,
   COUNT(t.t_tripkey) AS num_trips
FROM zone z
LEFT JOIN trip t ON st_within(st_geomFromWKB(t.t_pickuploc), st_geomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC NULLS LAST, z.z_zonekey ASC
LIMIT 100
''',
    'q11': '''
SELECT COUNT(*) AS cross_zone_trip_count
FROM trip t
JOIN zone pickup_zone ON st_within(st_geomFromWKB(t.t_pickuploc), st_geomFromWKB(pickup_zone.z_boundary))
JOIN zone dropoff_zone ON st_within(st_geomFromWKB(t.t_dropoffloc), st_geomFromWKB(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey <> dropoff_zone.z_zonekey
''',
    'q12': '''
WITH ranked_neighbors AS (
    SELECT
        t.t_tripkey,
        st_distance(st_geomFromWKB(t.t_pickuploc), st_geomFromWKB(b.b_boundary)) AS distance,
        ROW_NUMBER() OVER (
            PARTITION BY t.t_tripkey
            ORDER BY st_distance(st_geomFromWKB(t.t_pickuploc), st_geomFromWKB(b.b_boundary)) ASC
        ) AS rank_val
    FROM trip t
    CROSS JOIN building b
)
SELECT t_tripkey, AVG(distance) AS avg_distance_to_5_nearest
FROM ranked_neighbors
WHERE rank_val <= 5
GROUP BY t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t_tripkey ASC
LIMIT 100
''',
}

ASTERIXDB_QUERIES = {
    'q1': '''
USE spatialbench;
SELECT
   t.t_tripkey,
   st_x(st_geom_from_wkb(t.t_pickuploc)) AS pickup_lon,
   st_y(st_geom_from_wkb(t.t_pickuploc)) AS pickup_lat,
   t.t_pickuptime,
   st_distance(st_geom_from_wkb(t.t_pickuploc), st_make_point(-111.7610, 34.8697)) AS distance_to_center
FROM trip t
WHERE st_distance(st_geom_from_wkb(t.t_pickuploc), st_make_point(-111.7610, 34.8697)) <= 0.45
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100;
''',
    'q2': '''
USE spatialbench;
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
JOIN (SELECT z.z_name, st_geom_from_wkb(z.z_boundary) AS boundary FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1) z
  ON st_intersects(st_geom_from_wkb(t.t_pickuploc), z.boundary);
''',
    'q3': '''
USE spatialbench;
SELECT
   print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(unix_time_from_datetime_in_secs(datetime(t.t_dropofftime)) - unix_time_from_datetime_in_secs(datetime(t.t_pickuptime))) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE st_distance(
    st_geom_from_wkb(t.t_pickuploc),
    st_geom_from_text('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))')
) <= 0.045
GROUP BY print_datetime(datetime(t.t_pickuptime), "YYYY-MM") AS pickup_month
ORDER BY pickup_month;
''',
    'q4': '''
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
''',
    'q5': '''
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
''',
    'q6': '''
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
''',
    'q7': '''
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
''',
    'q8': '''
USE spatialbench;
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b
  ON st_distance(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(b.b_boundary)) <= 0.0045
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100;
''',
    'q9': '''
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
''',
    'q10': '''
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
''',
    'q11': '''
USE spatialbench;
SELECT COUNT(*) AS cross_zone_trip_count
FROM trip t
JOIN zone pickup_zone ON st_within(st_geom_from_wkb(t.t_pickuploc), st_geom_from_wkb(pickup_zone.z_boundary))
JOIN zone dropoff_zone ON st_within(st_geom_from_wkb(t.t_dropoffloc), st_geom_from_wkb(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey <> dropoff_zone.z_zonekey;
''',
    'q12': '''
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
''',
}
