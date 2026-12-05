"""
rdd_analysis.py
Demonstrates low-level Spark RDD operations on a few selected analyses,
then compares the RDD approach against DataFrame and SQL for the same
question - RDDs are NOT used for the whole project, just here, to show
understanding of Spark's original API.
"""

from ingestion import get_spark_session
from pyspark.sql import functions as F
import time


def load_enriched(spark, path="data/processed/trips_enriched.parquet"):
    return spark.read.parquet(path)


def rdd_trip_counts_by_payment_type(df):
    print("\n--- RDD Analysis 1: Trip counts by payment_type ---")
    # Convert only the columns we need to an RDD of plain Python tuples
    rdd = df.select("payment_type").rdd.map(lambda row: (row["payment_type"], 1))

    # map: already done above (payment_type -> 1)
    # reduceByKey: sum up the 1s per payment_type key
    counts = rdd.reduceByKey(lambda a, b: a + b)

    # sortBy: order results by count, descending
    sorted_counts = counts.sortBy(lambda pair: -pair[1])

    # take: pull first N results back to the driver
    result = sorted_counts.take(10)
    for payment_type, count in result:
        print(f"payment_type={payment_type}: {count:,} trips")


def rdd_avg_fare_by_hour(df):
    print("\n--- RDD Analysis 2: Average fare by pickup_hour ---")
    rdd = df.select("pickup_hour", "fare_amount").rdd.map(
        lambda row: (row["pickup_hour"], (row["fare_amount"], 1))
    )

    # reduceByKey: accumulate (sum_of_fares, count_of_trips) per hour
    summed = rdd.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))

    # mapValues: turn (sum, count) into an average
    averages = summed.mapValues(lambda pair: round(pair[0] / pair[1], 2))

    sorted_avgs = averages.sortBy(lambda pair: pair[0])
    for hour, avg_fare in sorted_avgs.collect():
        print(f"hour={hour}: avg_fare=${avg_fare}")


def rdd_high_tip_trips_by_borough(df):
    print("\n--- RDD Analysis 3: Count of high-tip (>25%) trips by pickup_borough ---")
    rdd = df.select("pickup_borough", "tip_percentage").rdd

    # filter: keep only trips with tip_percentage > 25
    high_tip = rdd.filter(
        lambda row: row["tip_percentage"] is not None and row["tip_percentage"] > 25
    )

    # map: (borough, 1)
    mapped = high_tip.map(lambda row: (row["pickup_borough"], 1))

    # reduceByKey: sum per borough
    counts = mapped.reduceByKey(lambda a, b: a + b)

    sorted_counts = counts.sortBy(lambda pair: -pair[1])
    for borough, count in sorted_counts.take(10):
        print(f"{borough}: {count:,} high-tip trips")


def compare_approaches(df):
    print("\n--- RDD vs DataFrame vs SQL: same question, timed ---")
    print("Question: trip counts by payment_type\n")

    # RDD approach
    t0 = time.time()
    rdd = df.select("payment_type").rdd.map(lambda row: (row["payment_type"], 1))
    rdd.reduceByKey(lambda a, b: a + b).collect()
    t1 = time.time()
    print(f"RDD approach:       {t1 - t0:.2f} seconds")

    # DataFrame approach
    t0 = time.time()
    df.groupBy("payment_type").count().collect()
    t1 = time.time()
    print(f"DataFrame approach: {t1 - t0:.2f} seconds")

    # SQL approach
    t0 = time.time()
    df.createOrReplaceTempView("trips_for_compare")
    df.sparkSession.sql(
        "SELECT payment_type, COUNT(*) AS count FROM trips_for_compare GROUP BY payment_type"
    ).collect()
    t1 = time.time()
    print(f"SQL approach:       {t1 - t0:.2f} seconds")


if __name__ == "__main__":
    spark = get_spark_session()
    df = load_enriched(spark)
    print(f"Enriched trips loaded: {df.count():,} rows")

    rdd_trip_counts_by_payment_type(df)
    rdd_avg_fare_by_hour(df)
    rdd_high_tip_trips_by_borough(df)
    compare_approaches(df)

    spark.stop()