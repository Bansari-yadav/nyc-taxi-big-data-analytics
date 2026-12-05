"""
mysql_export.py
Builds small, aggregated analytical summary tables from the enriched
23M-row dataset, then writes them to MySQL via JDBC. We deliberately do
NOT write the raw 23M trips to MySQL - only business-ready summaries,
each a few hundred to a few thousand rows.
"""

import os
from dotenv import load_dotenv
from pyspark.sql import functions as F
from ingestion import get_spark_session

load_dotenv("config/.env")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "nyc_taxi_analytics")

JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"

JDBC_PROPERTIES = {
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
    "driver": "com.mysql.cj.jdbc.Driver",
}


def load_enriched(spark, path="data/processed/trips_enriched.parquet"):
    return spark.read.parquet(path)


def write_to_mysql(df, table_name):
    """
    Spark opens a JDBC connection to MySQL using the driver we configured,
    serializes each partition of the small summary DataFrame, and sends
    it over as INSERT statements - this is the Spark -> JDBC -> MySQL
    bridge the project set out to demonstrate.
    """
    df.write.format("jdbc") \
        .option("url", JDBC_URL) \
        .option("dbtable", table_name) \
        .option("user", JDBC_PROPERTIES["user"]) \
        .option("password", JDBC_PROPERTIES["password"]) \
        .option("driver", JDBC_PROPERTIES["driver"]) \
        .mode("overwrite") \
        .save()
    print(f"Written table: {table_name} ({df.count():,} rows)")


def build_monthly_summary(df):
    return df.filter(~F.col("is_fare_adjustment")).groupBy("pickup_month").agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    ).orderBy("pickup_month")


def build_hourly_summary(df):
    return df.filter(~F.col("is_fare_adjustment")).groupBy("pickup_hour").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"),
    ).orderBy("pickup_hour")


def build_borough_summary(df):
    return df.filter(~F.col("is_fare_adjustment") & F.col("pickup_borough").isNotNull()) \
        .groupBy("pickup_borough").agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
        ).orderBy(F.desc("total_revenue"))


def build_zone_summary(df):
    return df.filter(~F.col("is_fare_adjustment") & F.col("pickup_zone").isNotNull()) \
        .groupBy("pickup_zone", "pickup_borough").agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        ).orderBy(F.desc("trip_count"))


def build_payment_summary(df):
    return df.groupBy("payment_type").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("tip_percentage"), 2).alias("avg_tip_pct"),
    ).orderBy(F.desc("trip_count"))


def build_route_summary(df):
    return df.filter(
        ~F.col("is_fare_adjustment") &
        F.col("pickup_borough").isNotNull() &
        F.col("dropoff_borough").isNotNull()
    ).groupBy("pickup_borough", "dropoff_borough").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    ).orderBy(F.desc("trip_count"))


if __name__ == "__main__":
    spark = get_spark_session()
    df = load_enriched(spark)
    print(f"Enriched trips loaded: {df.count():,} rows")

    tables = {
        "monthly_trip_summary": build_monthly_summary(df),
        "hourly_demand_summary": build_hourly_summary(df),
        "borough_summary": build_borough_summary(df),
        "zone_summary": build_zone_summary(df),
        "payment_summary": build_payment_summary(df),
        "route_summary": build_route_summary(df),
    }

    for name, table_df in tables.items():
        write_to_mysql(table_df, name)

    spark.stop()