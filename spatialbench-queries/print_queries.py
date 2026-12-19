#!/usr/bin/env python3
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
import inspect
import re
import sys


class SpatialBenchBenchmark:
    """A benchmark for the performance of analytical spatial queries on a spatial dataset.

    These queries are written in the Sedona/Spark SQL dialect. Because spatial functions are not as standardized as
    other analytical functions, many engines needs specific implementations of a couple of these queries where dialects
    vary slightly.

    To deal with these differences,  other engine-specific implementations of this benchmark subclass this class and
    override only the queries that need to be changed.

    The queries are written for the default output, which stores geometry columns as WKB binary. geoparquet_queries()
    rewrites them for --geoparquet output, which stores them as native geometry.
    """

    def queries(self) -> dict[str, str]:
        """
        Collects all methods of the subclass whose names start with 'q' followed by a number and have no arguments (other than self),
        and returns them as a dictionary of query functions, partially applied with the current instance.

        Returns:
            Dict[str, str]: A dictionary mapping query names to their corresponding functions.
        """

        queries = {}
        for name, method in inspect.getmembers(
                self.__class__, predicate=inspect.isfunction
        ):
            if re.fullmatch(r"q\d+", name):
                sig = inspect.signature(method)
                if len(sig.parameters) == 0:
                    queries[name] = method()
                else:
                    raise ValueError("Query methods must not take any arguments")

        # Sort queries numerically by extracting the number from the query name
        sorted_queries = dict(sorted(queries.items(), key=lambda x: int(x[0][1:])))

        return sorted_queries

    def geoparquet_queries(self) -> dict[str, str]:
        """Returns the queries for --geoparquet output, where geometry columns need no decoding and have a CRS."""
        queries = {}
        for name, query in self.queries().items():
            query = re.sub(r"ST_Geo[mg]FromWKB\(([\w.]+)\)", r"\1", query)
            # Literals need the CRS of the columns they are compared with. DuckDB accepts literals without one, and its
            # ST_GeomFromText takes no SRID.
            if self.dialect() != "DuckDB":
                query = re.sub(r"ST_GeomFromText\(('[^']*')\)", r"ST_GeomFromText(\1, 4326)", query)
            queries[name] = query
        return queries

    def dialect(self) -> str:
        """Return the dialect of the benchmark."""
        return "SedonaSpark"

    @staticmethod
    def q1() -> str:
        return """
-- Q1: Find trips starting within 50km of Sedona city center, ordered by distance
SELECT
   t.t_tripkey, ST_X(ST_GeomFromWKB(t.t_pickuploc)) AS pickup_lon, ST_Y(ST_GeomFromWKB(t.t_pickuploc)) AS pickup_lat, t.t_pickuptime,
   ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromText('POINT (-111.7610 34.8697)')) AS distance_to_center
FROM trip t
WHERE ST_DWithin(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromText('POINT (-111.7610 34.8697)'), 0.45) -- 50km radius around Sedona center
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100 -- Return only the 100 closest trips (bounded result set)
               """

    @staticmethod
    def q2() -> str:
        return """
-- Q2: Count trips starting within Coconino County (Arizona) zone
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
WHERE ST_Intersects(ST_GeomFromWKB(t.t_pickuploc), (SELECT ST_GeomFromWKB(z.z_boundary) FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1))
               """

    @staticmethod
    def q3() -> str:
        return """
-- Q3: Monthly trip statistics for a buffered box around Sedona city center
SELECT
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month, COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance, AVG(t.t_dropofftime - t.t_pickuptime) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE ST_DWithin(
             ST_GeomFromWKB(t.t_pickuploc),
             ST_GeomFromText('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))'), -- ~26.5 km E-W by ~30 km N-S box around Sedona; corners ~20 km out
             0.045 -- Additional 5km buffer
     )
GROUP BY pickup_month
ORDER BY pickup_month
"""

    @staticmethod
    def q4() -> str:
        return """
-- Q4: Zone distribution of top 1000 trips by tip amount
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM
   zone z
       JOIN (
       SELECT t.t_pickuploc
       FROM trip t
       ORDER BY t.t_tip DESC, t.t_tripkey ASC
           LIMIT 1000 -- Replace 1000 with x (how many top tips you want)
   ) top_trips ON ST_Within(ST_GeomFromWKB(top_trips.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
               """

    @staticmethod
    def q5() -> str:
        return """
-- Q5: Monthly travel patterns for repeat customers (convex hull of dropoff locations)
SELECT
   c.c_custkey, c.c_name AS customer_name,
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month,
   ST_Area(ST_ConvexHull(ST_Collect_Agg(ST_GeomFromWKB(t.t_dropoffloc)))) AS monthly_travel_hull_area,
   COUNT(*) as dropoff_count
FROM trip t JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5 -- Only include repeat customers for meaningful hulls
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100 -- Return only the top 100 repeat customer-months by travel-hull area (bounded result set)
            """

    @staticmethod
    def q6() -> str:
        return """
-- Q6: Zone statistics for trips intersecting a bounding box
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups, AVG(t.t_distance) AS avg_distance,
   AVG(t.t_dropofftime - t.t_pickuptime) AS avg_duration
FROM trip t, zone z
WHERE ST_Intersects(ST_GeomFromText('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'), ST_GeomFromWKB(z.z_boundary))
 AND ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
               """

    @staticmethod
    def q7() -> str:
        return """
-- Q7: Detect potential route detours by comparing reported vs. geometric distances
WITH trip_lengths AS (
   SELECT
       t.t_tripkey,
       t.t_distance AS reported_distance_m,
       ST_Length(
               ST_MakeLine(
                       ST_GeomFromWKB(t.t_pickuploc),
                       ST_GeomFromWKB(t.t_dropoffloc)
               )
       ) / 0.000009 AS line_distance_m -- 1 meter = 0.000009 degree
   FROM trip t
)
SELECT
   t.t_tripkey,
   t.reported_distance_m,
   t.line_distance_m,
   t.reported_distance_m / NULLIF(t.line_distance_m, 0) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC NULLS LAST, reported_distance_m DESC, t_tripkey ASC
LIMIT 100 -- Return only the top 100 highest-detour trips (bounded result set)
               """

    @staticmethod
    def q8() -> str:
        return """
-- Q8: Count nearby pickups for each building within 500m radius
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t JOIN building b ON ST_DWithin(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary), 0.0045) -- ~500m
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100 -- Return only the top 100 busiest buildings (bounded result set)
               """

    @staticmethod
    def q9() -> str:
        return """
-- Q9: Building Conflation (duplicate/overlap detection via IoU), deterministic order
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
LIMIT 100 -- Return only the top 100 most-overlapping building pairs (bounded result set)
               """

    @staticmethod
    def q10() -> str:
        return """
-- Q10: Zone statistics for trips starting within each zone
SELECT
   z.z_zonekey, z.z_name AS pickup_zone, AVG(t.t_dropofftime - t.t_pickuptime) AS avg_duration,
   AVG(t.t_distance) AS avg_distance, COUNT(t.t_tripkey) AS num_trips
FROM zone z LEFT JOIN trip t ON ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC NULLS LAST, z.z_zonekey ASC
LIMIT 100 -- Return only the top 100 zones by average trip duration (bounded result set)
               """

    @staticmethod
    def q11() -> str:
        return """
-- Q11: Count trips that cross between different zones
SELECT COUNT(*) AS cross_zone_trip_count
FROM
   trip t
       JOIN zone pickup_zone ON ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(pickup_zone.z_boundary))
       JOIN zone dropoff_zone ON ST_Within(ST_GeomFromWKB(t.t_dropoffloc), ST_GeomFromWKB(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey != dropoff_zone.z_zonekey
               """

    @staticmethod
    def q12() -> str:
        # There is some odd bug with missing columns in EMR. Using CTEs to work around it.
        return """
-- Q12: Rank trip pickups by the average distance to their 5 nearest buildings (KNN join).
-- The top results are the most isolated pickups (farthest from surrounding buildings).
WITH trip_with_geom AS (
   SELECT t_tripkey, ST_GeomFromWKB(t_pickuploc) as pickup_geom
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
LIMIT 100 -- Return only the top 100 most-isolated pickups (bounded result set)
               """


class DatabricksSpatialBenchBenchmark(SpatialBenchBenchmark):
    """A Databricks-specific implementation of the SpatialBench benchmark.

    This class is used to run the SpatialBench benchmark using Databricks' spatial functions. It varies only as
    needed from the base class.

    """

    def dialect(self) -> str:
        """Return the dialect of the benchmark."""
        return "Databricks"

    @staticmethod
    def q5() -> str:
        return """
-- Q5 (Databricks): NO ST_Collect_Agg function, using ST_Union_Agg instead. This is more expensive, but should give the same results.
SELECT
   c.c_custkey, c.c_name AS customer_name,
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month,
   ST_Area(ST_ConvexHull(ST_Union_Agg(ST_GeomFromWKB(t.t_dropoffloc)))) AS monthly_travel_hull_area,
   COUNT(*) as dropoff_count
FROM trip t JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5 -- Only include repeat customers for meaningful hulls
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100 -- Return only the top 100 repeat customer-months by travel-hull area (bounded result set)
               """

    @staticmethod
    def q7() -> str:
        return """
-- Q7 (Databricks): ST_MakeLine takes an array of points rather than varargs
WITH trip_lengths AS (
   SELECT
       t.t_tripkey,
       t.t_distance AS reported_distance_m,
       ST_Length(
               ST_MakeLine(
                       Array(
                               ST_GeomFromWKB(t.t_pickuploc),
                               ST_GeomFromWKB(t.t_dropoffloc)
                       )
               )
       ) / 0.000009 AS line_distance_m -- 1 meter = 0.000009 degree
   FROM trip t
)
SELECT
   t.t_tripkey,
   t.reported_distance_m,
   t.line_distance_m,
   t.reported_distance_m / NULLIF(t.line_distance_m, 0) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC NULLS LAST, reported_distance_m DESC, t_tripkey ASC
LIMIT 100 -- Return only the top 100 highest-detour trips (bounded result set)
               """

    @staticmethod
    def q12() -> str:
        return """
-- Q12 (Databricks): No KNN join, using cross join + ROW_NUMBER() window function instead.
-- Note: Databricks doesn't have  cross join lateral support.
-- Ranks trip pickups by the average distance to their 5 nearest buildings.
SELECT
   t_tripkey,
   AVG(distance_to_building) AS avg_distance_to_5_nearest
FROM (
        SELECT
            t.t_tripkey,
            ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary)) AS distance_to_building,
            ROW_NUMBER() OVER (
        PARTITION BY t.t_tripkey
        ORDER BY ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary)) ASC
    ) AS rn
        FROM trip t
                 JOIN building b
    ) AS ranked_buildings
WHERE rn <= 5
GROUP BY t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t_tripkey ASC
LIMIT 100 -- Return only the top 100 most-isolated pickups (bounded result set)
               """


class DuckDBSpatialBenchBenchmark(SpatialBenchBenchmark):
    """A DuckDB-specific implementation of the SpatialBench benchmark.

    This class is used to run the SpatialBench benchmark using DuckDB's spatial extension. It varies only as
    needed from the base class.
    """

    def dialect(self) -> str:
        """Return the dialect of the benchmark."""
        return "DuckDB"

    @staticmethod
    def q5() -> str:
        return """
-- Q5 (DuckDB): NO ST_Collect_Agg function. DuckDB spatial's ST_Collect is a scalar over a
-- GEOMETRY[], so the geometries are gathered with ARRAY_AGG first.
SELECT
   c.c_custkey, c.c_name AS customer_name,
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month,
   ST_Area(ST_ConvexHull(ST_Collect(ARRAY_AGG(ST_GeomFromWKB(t.t_dropoffloc))))) AS monthly_travel_hull_area,
   COUNT(*) as dropoff_count
FROM trip t JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5 -- Only include repeat customers for meaningful hulls
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100 -- Return only the top 100 repeat customer-months by travel-hull area (bounded result set)
               """

    @staticmethod
    def q12() -> str:
        return """
-- Q12 (DuckDB): No KNN join, using cross join lateral instead.
-- Ranks trip pickups by the average distance to their 5 nearest buildings.
SELECT
   t.t_tripkey,
   AVG(nb.distance_to_building) AS avg_distance_to_5_nearest
FROM trip t
        CROSS JOIN LATERAL (
   SELECT
       ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary)) AS distance_to_building
   FROM building b
   ORDER BY distance_to_building
       LIMIT 5
) AS nb
GROUP BY t.t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t.t_tripkey ASC
LIMIT 100 -- Return only the top 100 most-isolated pickups (bounded result set)
               """


class PostGISSpatialBenchBenchmark(SpatialBenchBenchmark):
    """A PostGIS-specific implementation of the SpatialBench benchmark."""

    def dialect(self) -> str:
        """Return the dialect of the benchmark."""
        return "PostGIS"

    @staticmethod
    def q5() -> str:
        return """
-- Q5 (PostGIS): Native ST_Collect aggregate and HAVING COUNT(*) > 5
SELECT
   c.c_custkey, c.c_name AS customer_name,
   DATE_TRUNC('month', t.t_pickuptime) AS pickup_month,
   ST_Area(ST_ConvexHull(ST_Collect(ST_GeomFromWKB(t.t_dropoffloc)))) AS monthly_travel_hull_area,
   COUNT(*) as dropoff_count
FROM trip t JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING COUNT(*) > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
               """

    @staticmethod
    def q12() -> str:
        return """
-- Q12 (PostGIS): Cross join lateral KNN search
SELECT
   t.t_tripkey,
   AVG(nb.distance_to_building) AS avg_distance_to_5_nearest
FROM trip t
CROSS JOIN LATERAL (
   SELECT
       ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary)) AS distance_to_building
   FROM building b
   ORDER BY distance_to_building ASC
   LIMIT 5
) AS nb
GROUP BY t.t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t.t_tripkey ASC
LIMIT 100
               """


class ClickHouseSpatialBenchBenchmark(SpatialBenchBenchmark):
    """A ClickHouse-specific implementation of the SpatialBench benchmark."""

    def dialect(self) -> str:
        """Return the dialect of the benchmark."""
        return "ClickHouse"

    @staticmethod
    def q1() -> str:
        return """
-- Q1 (ClickHouse): Find trips starting within 50km of Sedona city center
SELECT
   t.t_tripkey,
   readWKBPoint(t.t_pickuploc).1 AS pickup_lon,
   readWKBPoint(t.t_pickuploc).2 AS pickup_lat,
   t.t_pickuptime,
   L2Distance(readWKBPoint(t.t_pickuploc), (-111.7610, 34.8697)) AS distance_to_center
FROM trip t
WHERE L2Distance(readWKBPoint(t.t_pickuploc), (-111.7610, 34.8697)) <= 0.45
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100
"""

    @staticmethod
    def q2() -> str:
        return """
-- Q2 (ClickHouse): Count trips starting within Coconino County zone
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
WHERE pointInPolygon(
    readWKBPoint(t.t_pickuploc),
    (SELECT readWKBPolygon(z_boundary) FROM zone WHERE z_name = 'Coconino County' LIMIT 1)
)
"""

    @staticmethod
    def q3() -> str:
        return """
-- Q3 (ClickHouse): Monthly trip statistics for a buffered box around Sedona
SELECT
   toStartOfMonth(t.t_pickuptime) AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(dateDiff('second', t.t_pickuptime, t.t_dropofftime)) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE polygonsDistanceCartesian(
    [[(-111.9060, 34.7347), (-111.6160, 34.7347), (-111.6160, 35.0047), (-111.9060, 35.0047), (-111.9060, 34.7347)]],
    [[readWKBPoint(t.t_pickuploc)]]
) <= 0.045
GROUP BY pickup_month
ORDER BY pickup_month
"""

    @staticmethod
    def q4() -> str:
        return """
-- Q4 (ClickHouse): Zone distribution of top 1000 trips by tip amount
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM (SELECT z_zonekey, z_name, readWKB(z_boundary) AS boundary FROM zone) z
JOIN (
    SELECT readWKB(t_pickuploc) AS pt
    FROM trip
    ORDER BY t_tip DESC, t_tripkey ASC
    LIMIT 1000
) top_trips ON geometryIntersectCartesian(top_trips.pt, z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
"""

    @staticmethod
    def q5() -> str:
        return """
-- Q5 (ClickHouse): Monthly travel patterns for repeat customers (convex hull of dropoffs)
SELECT
   c.c_custkey,
   c.c_name AS customer_name,
   toStartOfMonth(t.t_pickuptime) AS pickup_month,
   abs(polygonAreaCartesian(polygonConvexHullCartesian(groupArray(readWKBPoint(t.t_dropoffloc))))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
"""

    @staticmethod
    def q6() -> str:
        return """
-- Q6 (ClickHouse): Zone statistics for trips intersecting a bounding box
WITH filtered_zones AS (
    SELECT z_zonekey, z_name, readWKB(z_boundary) AS boundary
    FROM zone
    WHERE geometryIntersectCartesian(
        readWKT('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'),
        readWKB(z_boundary)
    )
)
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups,
   AVG(t.t_distance) AS avg_distance,
   AVG(dateDiff('second', t.t_pickuptime, t.t_dropofftime)) AS avg_duration
FROM trip t
JOIN filtered_zones z ON geometryIntersectCartesian(readWKB(t.t_pickuploc), z.boundary)
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
"""

    @staticmethod
    def q7() -> str:
        return """
-- Q7 (ClickHouse): Route detours by comparing reported vs geometric distance
WITH trip_lengths AS (
   SELECT
       t.t_tripkey,
       t.t_distance AS reported_distance_m,
       L2Distance(readWKBPoint(t.t_pickuploc), readWKBPoint(t.t_dropoffloc)) / 0.000009 AS line_distance_m
   FROM trip t
)
SELECT
   t.t_tripkey,
   t.reported_distance_m,
   t.line_distance_m,
   if(t.line_distance_m = 0, NULL, t.reported_distance_m / t.line_distance_m) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC NULLS LAST, reported_distance_m DESC, t_tripkey ASC
LIMIT 100
"""

    @staticmethod
    def q8() -> str:
        return """
-- Q8 (ClickHouse): Nearby pickups for each building within 500m
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b ON polygonsDistanceCartesian(readWKBPolygon(b.b_boundary), [[readWKBPoint(t.t_pickuploc)]]) <= 0.0045
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100
"""

    @staticmethod
    def q9() -> str:
        return """
-- Q9 (ClickHouse): Building Conflation (duplicate/overlap detection via IoU)
WITH b1 AS (
   SELECT b_buildingkey AS id, readWKBPolygon(b_boundary) AS geom
   FROM building
),
b2 AS (
   SELECT b_buildingkey AS id, readWKBPolygon(b_boundary) AS geom
   FROM building
),
pairs AS (
   SELECT
       b1.id AS building_1,
       b2.id AS building_2,
       abs(polygonAreaCartesian(b1.geom)) AS area1,
       abs(polygonAreaCartesian(b2.geom)) AS area2,
       abs(polygonAreaCartesian(polygonsIntersectionCartesian(b1.geom, b2.geom))) AS overlap_area
   FROM b1
   JOIN b2 ON b1.id < b2.id AND polygonsIntersectCartesian(b1.geom, b2.geom)
)
SELECT
   building_1,
   building_2,
   area1,
   area2,
   overlap_area,
   if((area1 + area2 - overlap_area) = 0, 0.0, overlap_area / (area1 + area2 - overlap_area)) AS iou
FROM pairs
ORDER BY iou DESC, building_1 ASC, building_2 ASC
LIMIT 100
"""

    @staticmethod
    def q10() -> str:
        return """
-- Q10 (ClickHouse): Zone statistics for trips starting within each zone
SELECT
   z.z_zonekey,
   z.z_name AS pickup_zone,
   AVG(dateDiff('second', t.t_pickuptime, t.t_dropofftime)) AS avg_duration,
   AVG(t.t_distance) AS avg_distance,
   COUNT(t.t_tripkey) AS num_trips
FROM zone z
LEFT JOIN trip t ON geometryIntersectCartesian(readWKB(t.t_pickuploc), readWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC NULLS LAST, z.z_zonekey ASC
LIMIT 100
"""

    @staticmethod
    def q11() -> str:
        return """
-- Q11 (ClickHouse): Count trips that cross between different zones
SELECT COUNT(*) AS cross_zone_trip_count
FROM trip t
JOIN zone pickup_zone ON geometryIntersectCartesian(readWKB(t.t_pickuploc), readWKB(pickup_zone.z_boundary))
JOIN zone dropoff_zone ON geometryIntersectCartesian(readWKB(t.t_dropoffloc), readWKB(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey != dropoff_zone.z_zonekey
"""

    @staticmethod
    def q12() -> str:
        return """
-- Q12 (ClickHouse): Nearest buildings to trip pickups (KNN join)
WITH trip_sampled AS (
   SELECT t_tripkey, readWKBPoint(t_pickuploc) AS pt
   FROM trip
),
buildings AS (
   SELECT b_buildingkey, readWKBPolygon(b_boundary) AS boundary
   FROM building
)
SELECT
   t.t_tripkey,
   AVG(b.dist) AS avg_distance_to_5_nearest
FROM (
   SELECT
       t.t_tripkey,
       polygonsDistanceCartesian(b.boundary, [[t.pt]]) AS dist,
       row_number() OVER (PARTITION BY t.t_tripkey ORDER BY dist ASC) AS rn
   FROM trip_sampled t
   CROSS JOIN buildings b
) ranked
WHERE rn <= 5
GROUP BY t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t_tripkey ASC
LIMIT 100
"""


class SpatiaLiteSpatialBenchBenchmark(SpatialBenchBenchmark):
    """A SpatiaLite-specific implementation of the SpatialBench benchmark."""

    def dialect(self) -> str:
        return "SpatiaLite"

    @staticmethod
    def q1() -> str:
        return """
-- Q1 (SpatiaLite): Find trips starting within 50km of Sedona city center
SELECT
   t.t_tripkey,
   ST_X(GeomFromWKB(t.t_pickuploc, 4326)) AS pickup_lon,
   ST_Y(GeomFromWKB(t.t_pickuploc, 4326)) AS pickup_lat,
   t.t_pickuptime,
   ST_Distance(GeomFromWKB(t.t_pickuploc, 4326), MakePoint(-111.7610, 34.8697, 4326)) AS distance_to_center
FROM trip t
WHERE ST_Distance(GeomFromWKB(t.t_pickuploc, 4326), MakePoint(-111.7610, 34.8697, 4326)) <= 0.45
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100
"""

    @staticmethod
    def q2() -> str:
        return """
-- Q2 (SpatiaLite): Count trips starting within Coconino County zone
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
WHERE ST_Intersects(GeomFromWKB(t.t_pickuploc, 4326), (SELECT GeomFromWKB(z.z_boundary, 4326) FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1))
"""

    @staticmethod
    def q3() -> str:
        return """
-- Q3 (SpatiaLite): Monthly trip statistics for a buffered box around Sedona
SELECT
   strftime('%Y-%m-01', t.t_pickuptime) AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(strftime('%s', t.t_dropofftime) - strftime('%s', t.t_pickuptime)) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE ST_Distance(
   GeomFromWKB(t.t_pickuploc, 4326),
   GeomFromText('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))', 4326)
) <= 0.045
GROUP BY pickup_month
ORDER BY pickup_month
"""

    @staticmethod
    def q4() -> str:
        return """
-- Q4 (SpatiaLite): Zone distribution of top 1000 trips by tip amount
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM zone z
JOIN (
   SELECT t.t_pickuploc
   FROM trip t
   ORDER BY t.t_tip DESC, t.t_tripkey ASC
   LIMIT 1000
) top_trips ON ST_Within(GeomFromWKB(top_trips.t_pickuploc, 4326), GeomFromWKB(z.z_boundary, 4326))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
"""

    @staticmethod
    def q5() -> str:
        return """
-- Q5 (SpatiaLite): Monthly travel patterns for repeat customers
SELECT
   c.c_custkey,
   c.c_name AS customer_name,
   strftime('%Y-%m-01', t.t_pickuptime) AS pickup_month,
   ST_Area(ST_ConvexHull(Collect(GeomFromWKB(t.t_dropoffloc, 4326)))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
"""

    @staticmethod
    def q6() -> str:
        return """
-- Q6 (SpatiaLite): Zone statistics for trips intersecting a bounding box
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups,
   AVG(t.t_distance) AS avg_distance,
   AVG(strftime('%s', t.t_dropofftime) - strftime('%s', t.t_pickuptime)) AS avg_duration
FROM trip t, zone z
WHERE ST_Intersects(GeomFromText('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))', 4326), GeomFromWKB(z.z_boundary, 4326))
  AND ST_Within(GeomFromWKB(t.t_pickuploc, 4326), GeomFromWKB(z.z_boundary, 4326))
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
"""

    @staticmethod
    def q7() -> str:
        return """
-- Q7 (SpatiaLite): Detect route detours
WITH trip_lengths AS (
   SELECT
       t.t_tripkey,
       CAST(t.t_distance AS REAL) AS reported_distance_m,
       ST_Length(MakeLine(GeomFromWKB(t.t_pickuploc, 4326), GeomFromWKB(t.t_dropoffloc, 4326))) / 0.000009 AS line_distance_m
   FROM trip t
)
SELECT
   t.t_tripkey,
   t.reported_distance_m,
   t.line_distance_m,
   t.reported_distance_m / NULLIF(t.line_distance_m, 0) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC, reported_distance_m DESC, t_tripkey ASC
LIMIT 100
"""

    @staticmethod
    def q8() -> str:
        return """
-- Q8 (SpatiaLite): Nearby pickups within 500m of buildings
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b ON ST_Distance(GeomFromWKB(t.t_pickuploc, 4326), GeomFromWKB(b.b_boundary, 4326)) <= 0.0045
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100
"""

    @staticmethod
    def q9() -> str:
        return """
-- Q9 (SpatiaLite): Building Conflation via IoU
WITH pairs AS (
   SELECT
       b1.b_buildingkey AS building_1,
       b2.b_buildingkey AS building_2,
       ST_Area(GeomFromWKB(b1.b_boundary, 4326)) AS area1,
       ST_Area(GeomFromWKB(b2.b_boundary, 4326)) AS area2,
       ST_Area(ST_Intersection(GeomFromWKB(b1.b_boundary, 4326), GeomFromWKB(b2.b_boundary, 4326))) AS overlap_area
   FROM building b1
   JOIN building b2 ON b1.b_buildingkey < b2.b_buildingkey
                   AND ST_Intersects(GeomFromWKB(b1.b_boundary, 4326), GeomFromWKB(b2.b_boundary, 4326))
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
"""

    @staticmethod
    def q10() -> str:
        return """
-- Q10 (SpatiaLite): Zone stats for trips starting within each zone
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(strftime('%s', t.t_dropofftime) - strftime('%s', t.t_pickuptime)) AS avg_duration,
   AVG(t.t_distance) AS avg_distance,
   COUNT(t.t_tripkey) AS num_trips
FROM zone z
LEFT JOIN trip t ON ST_Within(GeomFromWKB(t.t_pickuploc, 4326), GeomFromWKB(z.z_boundary, 4326))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC, z.z_zonekey ASC
LIMIT 100
"""

    @staticmethod
    def q11() -> str:
        return """
-- Q11 (SpatiaLite): Count trips that cross between different zones
SELECT COUNT(*) AS cross_zone_trip_count
FROM trip t
JOIN zone pickup_zone ON ST_Within(GeomFromWKB(t.t_pickuploc, 4326), GeomFromWKB(pickup_zone.z_boundary, 4326))
JOIN zone dropoff_zone ON ST_Within(GeomFromWKB(t.t_dropoffloc, 4326), GeomFromWKB(dropoff_zone.z_boundary, 4326))
WHERE pickup_zone.z_zonekey != dropoff_zone.z_zonekey
"""

    @staticmethod
    def q12() -> str:
        return """
-- Q12 (SpatiaLite): Rank trip pickups by average distance to their 5 nearest buildings
SELECT
   t.t_tripkey,
   (
       SELECT AVG(nb.distance_to_building)
       FROM (
           SELECT ST_Distance(GeomFromWKB(t.t_pickuploc, 4326), GeomFromWKB(b.b_boundary, 4326)) AS distance_to_building
           FROM building b
           ORDER BY distance_to_building ASC
           LIMIT 5
       ) nb
   ) AS avg_distance_to_5_nearest
FROM trip t
ORDER BY avg_distance_to_5_nearest DESC, t.t_tripkey ASC
LIMIT 100
"""


class MySQLSpatialBenchBenchmark(SpatialBenchBenchmark):
    """A MySQL 8.0-specific implementation of the SpatialBench benchmark."""

    def dialect(self) -> str:
        return "MySQL"

    @staticmethod
    def q1() -> str:
        return """
-- Q1 (MySQL): Find trips starting within 50km of Sedona city center
SELECT
   t.t_tripkey,
   ST_X(ST_GeomFromWKB(t.t_pickuploc)) AS pickup_lon,
   ST_Y(ST_GeomFromWKB(t.t_pickuploc)) AS pickup_lat,
   t.t_pickuptime,
   ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_PointFromText('POINT(-111.7610 34.8697)')) AS distance_to_center
FROM trip t
WHERE ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_PointFromText('POINT(-111.7610 34.8697)')) <= 0.45
ORDER BY distance_to_center ASC, t.t_tripkey ASC
LIMIT 100
"""

    @staticmethod
    def q2() -> str:
        return """
-- Q2 (MySQL): Count trips starting within Coconino County zone
SELECT COUNT(*) AS trip_count_in_coconino_county
FROM trip t
WHERE ST_Intersects(ST_GeomFromWKB(t.t_pickuploc), (SELECT ST_GeomFromWKB(z.z_boundary) FROM zone z WHERE z.z_name = 'Coconino County' LIMIT 1))
"""

    @staticmethod
    def q3() -> str:
        return """
-- Q3 (MySQL): Monthly trip statistics for a buffered box around Sedona
SELECT
   DATE_FORMAT(t.t_pickuptime, '%Y-%m-01') AS pickup_month,
   COUNT(t.t_tripkey) AS total_trips,
   AVG(t.t_distance) AS avg_distance,
   AVG(TIMESTAMPDIFF(SECOND, t.t_pickuptime, t.t_dropofftime)) AS avg_duration,
   AVG(t.t_fare) AS avg_fare
FROM trip t
WHERE ST_Distance(
   ST_GeomFromWKB(t.t_pickuploc),
   ST_GeomFromText('POLYGON((-111.9060 34.7347, -111.6160 34.7347, -111.6160 35.0047, -111.9060 35.0047, -111.9060 34.7347))')
) <= 0.045
GROUP BY pickup_month
ORDER BY pickup_month
"""

    @staticmethod
    def q4() -> str:
        return """
-- Q4 (MySQL): Zone distribution of top 1000 trips by tip amount
SELECT z.z_zonekey, z.z_name, COUNT(*) AS trip_count
FROM zone z
JOIN (
   SELECT t.t_pickuploc
   FROM trip t
   ORDER BY t.t_tip DESC, t.t_tripkey ASC
   LIMIT 1000
) top_trips ON ST_Within(ST_GeomFromWKB(top_trips.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY trip_count DESC, z.z_zonekey ASC
"""

    @staticmethod
    def q5() -> str:
        return """
-- Q5 (MySQL): Monthly travel patterns for repeat customers
SELECT
   c.c_custkey,
   c.c_name AS customer_name,
   DATE_FORMAT(t.t_pickuptime, '%Y-%m-01') AS pickup_month,
   ST_Area(ST_ConvexHull(ST_GeomFromText(CONCAT('MULTIPOINT(', GROUP_CONCAT(CONCAT(ST_X(ST_GeomFromWKB(t.t_dropoffloc)), ' ', ST_Y(ST_GeomFromWKB(t.t_dropoffloc))) SEPARATOR ','), ')')))) AS monthly_travel_hull_area,
   COUNT(*) AS dropoff_count
FROM trip t
JOIN customer c ON t.t_custkey = c.c_custkey
GROUP BY c.c_custkey, c.c_name, pickup_month
HAVING dropoff_count > 5
ORDER BY monthly_travel_hull_area DESC, c.c_custkey ASC, pickup_month ASC
LIMIT 100
"""

    @staticmethod
    def q6() -> str:
        return """
-- Q6 (MySQL): Zone statistics for trips intersecting a bounding box
SELECT
   z.z_zonekey, z.z_name,
   COUNT(t.t_tripkey) AS total_pickups,
   AVG(t.t_distance) AS avg_distance,
   AVG(TIMESTAMPDIFF(SECOND, t.t_pickuptime, t.t_dropofftime)) AS avg_duration
FROM trip t, zone z
WHERE ST_Intersects(ST_GeomFromText('POLYGON((-112.2110 34.4197, -111.3110 34.4197, -111.3110 35.3197, -112.2110 35.3197, -112.2110 34.4197))'), ST_GeomFromWKB(z.z_boundary))
  AND ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY total_pickups DESC, z.z_zonekey ASC
"""

    @staticmethod
    def q7() -> str:
        return """
-- Q7 (MySQL): Detect route detours
WITH trip_lengths AS (
   SELECT
       t.t_tripkey,
       CAST(t.t_distance AS DOUBLE) AS reported_distance_m,
       ST_Length(LineString(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(t.t_dropoffloc))) / 0.000009 AS line_distance_m
   FROM trip t
)
SELECT
   t.t_tripkey,
   t.reported_distance_m,
   t.line_distance_m,
   t.reported_distance_m / NULLIF(t.line_distance_m, 0) AS detour_ratio
FROM trip_lengths t
ORDER BY detour_ratio DESC, reported_distance_m DESC, t_tripkey ASC
LIMIT 100
"""

    @staticmethod
    def q8() -> str:
        return """
-- Q8 (MySQL): Nearby pickups within 500m of buildings
SELECT b.b_buildingkey, b.b_name, COUNT(*) AS nearby_pickup_count
FROM trip t
JOIN building b ON ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary)) <= 0.0045
GROUP BY b.b_buildingkey, b.b_name
ORDER BY nearby_pickup_count DESC, b.b_buildingkey ASC
LIMIT 100
"""

    @staticmethod
    def q9() -> str:
        return """
-- Q9 (MySQL): Building Conflation via IoU
WITH pairs AS (
   SELECT
       b1.b_buildingkey AS building_1,
       b2.b_buildingkey AS building_2,
       ST_Area(ST_GeomFromWKB(b1.b_boundary)) AS area1,
       ST_Area(ST_GeomFromWKB(b2.b_boundary)) AS area2,
       ST_Area(ST_Intersection(ST_GeomFromWKB(b1.b_boundary), ST_GeomFromWKB(b2.b_boundary))) AS overlap_area
   FROM building b1
   JOIN building b2 ON b1.b_buildingkey < b2.b_buildingkey
                   AND ST_Intersects(ST_GeomFromWKB(b1.b_boundary), ST_GeomFromWKB(b2.b_boundary))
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
"""

    @staticmethod
    def q10() -> str:
        return """
-- Q10 (MySQL): Zone stats for trips starting within each zone
SELECT
   z.z_zonekey, z.z_name AS pickup_zone,
   AVG(TIMESTAMPDIFF(SECOND, t.t_pickuptime, t.t_dropofftime)) AS avg_duration,
   AVG(t.t_distance) AS avg_distance,
   COUNT(t.t_tripkey) AS num_trips
FROM zone z
LEFT JOIN trip t ON ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(z.z_boundary))
GROUP BY z.z_zonekey, z.z_name
ORDER BY avg_duration DESC, z.z_zonekey ASC
LIMIT 100
"""

    @staticmethod
    def q11() -> str:
        return """
-- Q11 (MySQL): Count trips that cross between different zones
SELECT COUNT(*) AS cross_zone_trip_count
FROM trip t
JOIN zone pickup_zone ON ST_Within(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(pickup_zone.z_boundary))
JOIN zone dropoff_zone ON ST_Within(ST_GeomFromWKB(t.t_dropoffloc), ST_GeomFromWKB(dropoff_zone.z_boundary))
WHERE pickup_zone.z_zonekey != dropoff_zone.z_zonekey
"""

    @staticmethod
    def q12() -> str:
        return """
-- Q12 (MySQL): Rank trip pickups by average distance to their 5 nearest buildings
SELECT
   t.t_tripkey,
   AVG(nb.distance_to_building) AS avg_distance_to_5_nearest
FROM trip t
CROSS JOIN LATERAL (
   SELECT ST_Distance(ST_GeomFromWKB(t.t_pickuploc), ST_GeomFromWKB(b.b_boundary)) AS distance_to_building
   FROM building b
   ORDER BY distance_to_building ASC
   LIMIT 5
) AS nb
GROUP BY t.t_tripkey
ORDER BY avg_distance_to_5_nearest DESC, t.t_tripkey ASC
LIMIT 100
"""


def main():
    query_classes = {
        "SedonaSpark": SpatialBenchBenchmark,
        "Databricks": DatabricksSpatialBenchBenchmark,
        "DuckDB": DuckDBSpatialBenchBenchmark,
        "SedonaDB": SpatialBenchBenchmark,
        "PostGIS": PostGISSpatialBenchBenchmark,
        "ClickHouse": ClickHouseSpatialBenchBenchmark,
        "SpatiaLite": SpatiaLiteSpatialBenchBenchmark,
        "MySQL": MySQLSpatialBenchBenchmark,
        "Geopandas": None,  # Special case, we will catch this below,
        "Dask-GeoPandas": None,  # Special case
        "Spatial Polars": None,  # Special case, we will catch this below,
        "PyCanopy": None,  # Special case, we will catch this below,
    }

    if len(sys.argv) < 2 or sys.argv[2:] not in ([], ["--geoparquet"]):
        print(f"Usage: {sys.argv[0]} <dialect> [--geoparquet]")
        print(f"Available dialects: {', '.join(query_classes.keys())}")
        print("--geoparquet prints the queries for data generated with spatialbench-cli --geoparquet")
        sys.exit(1)

    dialect_arg = sys.argv[1]

    non_sql_scripts = {
        "Geopandas": "geopandas_queries.py",
        "Spatial Polars": "spatial_polars.py",
        "PyCanopy": "pycanopy_queries.py",
    }

    if dialect_arg in non_sql_scripts:
        print(f"{dialect_arg} does not support SQL queries directly. Please use the provided Python script {non_sql_scripts[dialect_arg]}.")
        sys.exit(0)

    if dialect_arg not in query_classes:
        print(f"Unknown dialect: {dialect_arg}")
        print(f"Available dialects: {', '.join(query_classes.keys())}")
        sys.exit(1)

    benchmark = query_classes[dialect_arg]()
    queries = benchmark.geoparquet_queries() if "--geoparquet" in sys.argv else benchmark.queries()

    for query in queries.values():
        print(query)


if __name__ == "__main__":
    main()
