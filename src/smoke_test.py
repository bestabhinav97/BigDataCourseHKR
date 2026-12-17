"""
Smoke test: checks that Spark can write to and read from HDFS.

Run it from the project folder (CMD):
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/smoke_test.py
"""
from pyspark.sql import SparkSession

HDFS_PATH = "hdfs://namenode:9000/tmp/smoke"

spark = SparkSession.builder.appName("smoke-test").getOrCreate()

# 1. Create 1,000 rows (numbers 0-999) and write them to HDFS as Parquet
df = spark.range(1000)
df.write.mode("overwrite").parquet(HDFS_PATH)
print(f"Wrote {df.count()} rows to {HDFS_PATH}")

# 2. Read them back from HDFS and count them
back = spark.read.parquet(HDFS_PATH)
print(f"Read back {back.count()} rows from HDFS")

spark.stop()
