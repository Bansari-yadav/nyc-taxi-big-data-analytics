"""
transformations.py
Adds analytical features to the cleaned dataset and joins the Taxi Zone
Lookup reference table so PULocationID/DOLocationID become meaningful
borough/zone names.
"""

from pyspark.sql import functions as F
from ingestion import get_spark_session


def load_cleaned_trips(spark, path="data/processed/trips_cleaned.parquet"):
    return spark.read.parquet(path)


def load_zone_lookup(spark, path="data/raw/taxi_zone_lookup.csv"):
    return spark.read.option("header", True).option("inferSchema", True).csv(path)


def add_time_features(df):
    df = df.withColumn(
        "trip_duration_minutes",
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60.0
    )
    df = df.withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    df = df.withColumn("pickup_day", F.dayofmonth("tpep_pickup_datetime"))
    df = df.withColumn("pickup_day_of_week", F.date_format("tpep_pickup_datetime", "EEEE"))
    df = df.withColumn("pickup_month", F.month("tpep_pickup_datetime"))
    df = df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    df = df.withColumn(
        "is_weekend",
        F.dayofweek("tpep_pickup_datetime").isin([1, 7])
    )
    df = df.withColumn(
        "is_rush_hour",
        F.col("pickup_hour").between(7, 9) | F.col("pickup_hour").between(16, 19)
    )
    df = df.withColumn(
        "time_of_day",
        F.when(F.col("pickup_hour").between(5, 11), "Morning")
         .when(F.col("pickup_hour").between(12, 16), "Afternoon")
         .when(F.col("pickup_hour").between(17, 20), "Evening")
         .otherwise("Night")
    )
    return df

def add_trip_metrics(df):
    # Guard against divide-by-zero using NULLIF-style conditional checks
    df = df.withColumn(
        "average_speed_mph",
        F.when(F.col("trip_duration_minutes") > 0,
               F.col("trip_distance") / (F.col("trip_duration_minutes") / 60.0))
         .otherwise(None)
    )
    df = df.withColumn(
        "fare_per_mile",
        F.when(F.col("trip_distance") > 0, F.col("fare_amount") / F.col("trip_distance"))
         .otherwise(None)
    )
    df = df.withColumn(
        "tip_percentage",
        F.when(F.col("fare_amount") > 0, (F.col("tip_amount") / F.col("fare_amount")) * 100)
         .otherwise(None)
    )
    df = df.withColumn("total_trip_cost", F.col("total_amount"))
    return df


def join_zone_lookup(df, zones):
    pu_zones = zones.select(
        F.col("LocationID").alias("PULocationID"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
        F.col("service_zone").alias("pickup_service_zone"),
    )
    do_zones = zones.select(
        F.col("LocationID").alias("DOLocationID"),
        F.col("Borough").alias("dropoff_borough"),
        F.col("Zone").alias("dropoff_zone"),
        F.col("service_zone").alias("dropoff_service_zone"),
    )
    # LEFT JOIN: keep all trips even if a location ID doesn't match the
    # lookup table (a handful of unknown/out-of-service zone codes exist)
    df = df.join(F.broadcast(pu_zones), on="PULocationID", how="left")
    df = df.join(F.broadcast(do_zones), on="DOLocationID", how="left")
    return df


if __name__ == "__main__":
    spark = get_spark_session()

    df = load_cleaned_trips(spark)
    zones = load_zone_lookup(spark)

    print(f"Cleaned trips loaded: {df.count():,} rows")
    print(f"Zone lookup loaded: {zones.count():,} rows")

    df = add_time_features(df)
    df = add_trip_metrics(df)
    df = join_zone_lookup(df, zones)

    print("\n=== FINAL SCHEMA AFTER FEATURE ENGINEERING ===")
    df.printSchema()

    print("\n=== SAMPLE ENRICHED ROWS ===")
    df.select(
        "tpep_pickup_datetime", "pickup_hour", "time_of_day", "is_weekend",
        "trip_duration_minutes", "average_speed_mph", "fare_per_mile",
        "tip_percentage", "pickup_borough", "dropoff_borough"
    ).show(5, truncate=False)

    print("\n=== WRITING ENRICHED DATA ===")
    df.write.mode("overwrite").parquet("data/processed/trips_enriched.parquet")
    print("Done.")

    spark.stop()