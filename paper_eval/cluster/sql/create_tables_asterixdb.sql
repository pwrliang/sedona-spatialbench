CREATE DATAVERSE spatialbench IF NOT EXISTS;
USE spatialbench;
CREATE TYPE AnyType IF NOT EXISTS AS { };

DROP DATASET building IF EXISTS;
DROP DATASET customer IF EXISTS;
DROP DATASET driver IF EXISTS;
DROP DATASET vehicle IF EXISTS;
DROP DATASET zone IF EXISTS;
DROP DATASET trip IF EXISTS;

CREATE EXTERNAL DATASET building(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="/data/sf100/building"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);

CREATE EXTERNAL DATASET customer(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="/data/sf100/customer"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);

CREATE EXTERNAL DATASET driver(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="/data/sf100/driver"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);

CREATE EXTERNAL DATASET vehicle(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="/data/sf100/vehicle"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);

CREATE EXTERNAL DATASET zone(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="/data/sf100/zone"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);

CREATE EXTERNAL DATASET trip(AnyType) USING hdfs (
  ("hdfs"="hdfs://master:9000"),
  ("path"="/data/sf100/trip"),
  ("input-format"="parquet-input-format"),
  ("decimal-to-double"="true")
);
