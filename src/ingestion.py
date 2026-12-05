"""
ingestion.py
Loads all monthly Yellow Taxi Parquet files into a single unified Spark DataFrame.
"""

from pyspark.sql import SparkSession
import os

def get_spark_session():
    spark = (
        SparkSession.builder
        .appName("NYCTaxiIngestion")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.jars", "jars/mysql-connector-j-8.4.0.jar")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_raw_trips(spark, raw_dir="data/raw"):
    path_pattern = os.path.join(raw_dir, "yellow_tripdata_*.parquet")
    df = spark.read.parquet(path_pattern)
    return df


if __name__ == "__main__":
    spark = get_spark_session()
    df = load_raw_trips(spark)
    print("\n=== SCHEMA ===")
    df.printSchema()
    print("\n=== ROW COUNT ===")
    print(f"Total rows: {df.count():,}")
    spark.stop()
