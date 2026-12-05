"""
profiling.py
Explores the raw, unmodified dataset to discover data-quality issues
BEFORE any cleaning happens.
"""

from pyspark.sql import functions as F
from ingestion import get_spark_session, load_raw_trips


def profile_nulls(df):
    print("\n=== NULL COUNTS PER COLUMN ===")
    total = df.count()
    null_counts = df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns
    ]).collect()[0].asDict()
    for col, cnt in null_counts.items():
        pct = (cnt / total) * 100
        if cnt > 0:
            print(f"{col}: {cnt:,} nulls ({pct:.2f}%)")


def profile_duplicates(df):
    print("\n=== DUPLICATE ROWS (sampled check) ===")
    total = df.count()
    distinct = df.distinct().count()
    print(f"Total rows: {total:,}")
    print(f"Distinct rows: {distinct:,}")
    print(f"Duplicate rows: {total - distinct:,}")


def profile_date_range(df):
    print("\n=== PICKUP / DROPOFF DATE RANGE ===")
    df.select(
        F.min("tpep_pickup_datetime").alias("min_pickup"),
        F.max("tpep_pickup_datetime").alias("max_pickup"),
        F.min("tpep_dropoff_datetime").alias("min_dropoff"),
        F.max("tpep_dropoff_datetime").alias("max_dropoff"),
    ).show(truncate=False)


def profile_numeric_stats(df):
    print("\n=== NUMERIC COLUMN STATS ===")
    df.select("trip_distance", "fare_amount", "total_amount", "tip_amount", "passenger_count") \
      .describe().show()


def profile_categoricals(df):
    print("\n=== PAYMENT TYPE DISTRIBUTION ===")
    df.groupBy("payment_type").count().orderBy(F.desc("count")).show()

    print("\n=== PASSENGER COUNT DISTRIBUTION ===")
    df.groupBy("passenger_count").count().orderBy(F.desc("count")).show(20)

    print("\n=== VENDOR DISTRIBUTION ===")
    df.groupBy("VendorID").count().orderBy(F.desc("count")).show()

    print("\n=== RATECODE DISTRIBUTION ===")
    df.groupBy("RatecodeID").count().orderBy(F.desc("count")).show()


def profile_suspicious_values(df):
    print("\n=== SUSPICIOUS VALUE COUNTS ===")
    checks = {
        "zero_distance_trips": df.filter(F.col("trip_distance") == 0).count(),
        "negative_distance_trips": df.filter(F.col("trip_distance") < 0).count(),
        "zero_fare_trips": df.filter(F.col("fare_amount") == 0).count(),
        "negative_fare_trips": df.filter(F.col("fare_amount") < 0).count(),
        "zero_passenger_trips": df.filter(F.col("passenger_count") == 0).count(),
        "null_passenger_trips": df.filter(F.col("passenger_count").isNull()).count(),
        "dropoff_before_pickup": df.filter(
            F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime")
        ).count(),
        "out_of_range_dates": df.filter(
            (F.col("tpep_pickup_datetime") < "2025-01-01") |
            (F.col("tpep_pickup_datetime") >= "2025-07-01")
        ).count(),
    }
    for name, cnt in checks.items():
        print(f"{name}: {cnt:,}")


if __name__ == "__main__":
    spark = get_spark_session()
    df = load_raw_trips(spark)

    profile_nulls(df)
    profile_duplicates(df)
    profile_date_range(df)
    profile_numeric_stats(df)
    profile_categoricals(df)
    profile_suspicious_values(df)

    spark.stop()