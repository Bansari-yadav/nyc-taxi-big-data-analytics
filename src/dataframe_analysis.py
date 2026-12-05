"""
dataframe_analysis.py
Answers real business questions about NYC taxi demand, revenue, and
behavior using Spark DataFrame operations on the enriched dataset.
"""

from pyspark.sql import functions as F
from ingestion import get_spark_session


def load_enriched(spark, path="data/processed/trips_enriched.parquet"):
    return spark.read.parquet(path)


def run_analyses(df):

    print("\n--- 1. Trips by hour (demand pattern) ---")
    df.groupBy("pickup_hour").count().orderBy("pickup_hour").show(24)

    print("\n--- 2. Trips by day of week ---")
    df.groupBy("pickup_day_of_week").count().orderBy(F.desc("count")).show()

    print("\n--- 3. Trips by month ---")
    df.groupBy("pickup_month").count().orderBy("pickup_month").show()

    print("\n--- 4. Average trip distance & duration ---")
    df.select(
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
        F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_min")
    ).show()

    print("\n--- 5. Average fare & tip (excluding fare_adjustment rows) ---")
    df.filter(~F.col("is_fare_adjustment")).select(
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
        F.round(F.avg("tip_percentage"), 2).alias("avg_tip_pct")
    ).show()

    print("\n--- 6. Revenue by pickup borough ---")
    df.filter(~F.col("is_fare_adjustment")).groupBy("pickup_borough") \
      .agg(F.round(F.sum("total_amount"), 2).alias("total_revenue"),
           F.count("*").alias("trip_count")) \
      .orderBy(F.desc("total_revenue")).show()

    print("\n--- 7. Top 10 busiest pickup zones ---")
    df.groupBy("pickup_zone").count().orderBy(F.desc("count")).show(10, truncate=False)

    print("\n--- 8. Trips by payment type ---")
    df.groupBy("payment_type").count().orderBy(F.desc("count")).show()

    print("\n--- 9. Weekend vs weekday demand ---")
    df.groupBy("is_weekend").count().show()

    print("\n--- 10. Rush hour vs non-rush hour ---")
    df.groupBy("is_rush_hour").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration"),
        F.round(F.avg("average_speed_mph"), 2).alias("avg_speed_mph")
    ).show()

    print("\n--- 11. Most common pickup -> dropoff borough pairs ---")
    df.groupBy("pickup_borough", "dropoff_borough").count() \
      .orderBy(F.desc("count")).show(10)

    print("\n--- 12. Passenger count patterns ---")
    df.groupBy("passenger_count").count().orderBy("passenger_count").show()

    print("\n--- 13. Most profitable hours (avg fare per trip by hour) ---")
    df.filter(~F.col("is_fare_adjustment")).groupBy("pickup_hour") \
      .agg(F.round(F.avg("total_amount"), 2).alias("avg_revenue_per_trip")) \
      .orderBy(F.desc("avg_revenue_per_trip")).show(24)

    print("\n--- 14. Longest average routes (by pickup borough) ---")
    df.groupBy("pickup_borough") \
      .agg(F.round(F.avg("trip_distance"), 2).alias("avg_distance")) \
      .orderBy(F.desc("avg_distance")).show()

    print("\n--- 15. Time-of-day category breakdown ---")
    df.groupBy("time_of_day").count().orderBy(F.desc("count")).show()


if __name__ == "__main__":
    spark = get_spark_session()
    df = load_enriched(spark)
    print(f"Enriched trips loaded: {df.count():,} rows")
    run_analyses(df)
    spark.stop()