"""
sql_analysis.py
Registers the enriched dataset as a Spark SQL temp view and answers
business questions using SQL - including window functions, CTEs,
CASE WHEN, JOIN, and HAVING, going beyond what the DataFrame API
analysis already covered.
"""

from ingestion import get_spark_session


def load_enriched(spark, path="data/processed/trips_enriched.parquet"):
    return spark.read.parquet(path)


def load_zone_lookup(spark, path="data/raw/taxi_zone_lookup.csv"):
    return spark.read.option("header", True).option("inferSchema", True).csv(path)


if __name__ == "__main__":
    spark = get_spark_session()

    df = load_enriched(spark)
    zones = load_zone_lookup(spark)

    df.createOrReplaceTempView("taxi_trips")
    zones.createOrReplaceTempView("zone_lookup")

    print(f"Registered taxi_trips view: {df.count():,} rows")

    # --- Query 1: Top 3 busiest pickup zones PER borough (window function) ---
    print("\n--- Query 1: Top 3 busiest pickup zones per borough (RANK window function) ---")
    spark.sql("""
        SELECT pickup_borough, pickup_zone, trip_count, zone_rank
        FROM (
            SELECT
                pickup_borough,
                pickup_zone,
                COUNT(*) AS trip_count,
                RANK() OVER (PARTITION BY pickup_borough ORDER BY COUNT(*) DESC) AS zone_rank
            FROM taxi_trips
            WHERE pickup_borough IS NOT NULL
            GROUP BY pickup_borough, pickup_zone
        )
        WHERE zone_rank <= 3
        ORDER BY pickup_borough, zone_rank
    """).show(30, truncate=False)

    # --- Query 2: Month-over-month trip growth (LAG window function) ---
    print("\n--- Query 2: Month-over-month trip growth ---")
    spark.sql("""
        WITH monthly AS (
            SELECT pickup_month, COUNT(*) AS trip_count
            FROM taxi_trips
            GROUP BY pickup_month
        )
        SELECT
            pickup_month,
            trip_count,
            LAG(trip_count) OVER (ORDER BY pickup_month) AS prev_month_count,
            ROUND(
                (trip_count - LAG(trip_count) OVER (ORDER BY pickup_month)) * 100.0
                / LAG(trip_count) OVER (ORDER BY pickup_month), 2
            ) AS pct_change
        FROM monthly
        ORDER BY pickup_month
    """).show()

    # --- Query 3: Trip-distance buckets (CASE WHEN) and revenue per bucket ---
    print("\n--- Query 3: Revenue by trip-distance category (CASE WHEN) ---")
    spark.sql("""
        SELECT
            CASE
                WHEN trip_distance < 2 THEN 'Short (<2mi)'
                WHEN trip_distance BETWEEN 2 AND 7 THEN 'Medium (2-7mi)'
                ELSE 'Long (>7mi)'
            END AS distance_category,
            COUNT(*) AS trip_count,
            ROUND(AVG(total_amount), 2) AS avg_fare,
            ROUND(SUM(total_amount), 2) AS total_revenue
        FROM taxi_trips
        WHERE is_fare_adjustment = false
        GROUP BY
            CASE
                WHEN trip_distance < 2 THEN 'Short (<2mi)'
                WHEN trip_distance BETWEEN 2 AND 7 THEN 'Medium (2-7mi)'
                ELSE 'Long (>7mi)'
            END
        ORDER BY total_revenue DESC
    """).show()

    # --- Query 4: CTE + HAVING - hours with above-average revenue per trip ---
    print("\n--- Query 4: Hours with above-average revenue per trip (CTE + HAVING) ---")
    spark.sql("""
        WITH hourly_revenue AS (
            SELECT pickup_hour, AVG(total_amount) AS avg_rev
            FROM taxi_trips
            WHERE is_fare_adjustment = false
            GROUP BY pickup_hour
        )
        SELECT pickup_hour, ROUND(avg_rev, 2) AS avg_revenue_per_trip
        FROM hourly_revenue
        GROUP BY pickup_hour, avg_rev
        HAVING avg_rev > (SELECT AVG(total_amount) FROM taxi_trips WHERE is_fare_adjustment = false)
        ORDER BY avg_rev DESC
    """).show(24)

    # --- Query 5: Payment type labeling via CASE WHEN + aggregation ---
    print("\n--- Query 5: Payment method breakdown with readable labels ---")
    spark.sql("""
        SELECT
            CASE payment_type
                WHEN 1 THEN 'Credit Card'
                WHEN 2 THEN 'Cash'
                WHEN 3 THEN 'No Charge'
                WHEN 4 THEN 'Dispute'
                WHEN 0 THEN 'Unknown/Unreported'
                ELSE 'Other'
            END AS payment_method,
            COUNT(*) AS trip_count,
            ROUND(AVG(tip_percentage), 2) AS avg_tip_pct
        FROM taxi_trips
        GROUP BY payment_type
        ORDER BY trip_count DESC
    """).show()

    # --- Query 6: Explicit JOIN - verify zone_lookup join matches our pre-joined columns ---
    print("\n--- Query 6: Top pickup zones via explicit JOIN against zone_lookup ---")
    spark.sql("""
        SELECT z.Zone AS pickup_zone, z.Borough, COUNT(*) AS trip_count
        FROM taxi_trips t
        JOIN zone_lookup z ON t.PULocationID = z.LocationID
        GROUP BY z.Zone, z.Borough
        ORDER BY trip_count DESC
        LIMIT 10
    """).show(truncate=False)

    # --- Query 7: Running cumulative revenue by day (window function) ---
    print("\n--- Query 7: Cumulative daily revenue (running total, window function) ---")
    spark.sql("""
        WITH daily AS (
            SELECT pickup_date, SUM(total_amount) AS daily_revenue
            FROM taxi_trips
            WHERE is_fare_adjustment = false
            GROUP BY pickup_date
        )
        SELECT
            pickup_date,
            ROUND(daily_revenue, 2) AS daily_revenue,
            ROUND(SUM(daily_revenue) OVER (ORDER BY pickup_date), 2) AS cumulative_revenue
        FROM daily
        ORDER BY pickup_date
        LIMIT 15
    """).show(truncate=False)

    # --- Query 8: Boroughs with high volume AND high average fare (HAVING, multiple conditions) ---
    print("\n--- Query 8: High-volume, high-fare boroughs (HAVING with multiple conditions) ---")
    spark.sql("""
        SELECT
            pickup_borough,
            COUNT(*) AS trip_count,
            ROUND(AVG(total_amount), 2) AS avg_fare
        FROM taxi_trips
        WHERE is_fare_adjustment = false AND pickup_borough IS NOT NULL
        GROUP BY pickup_borough
        HAVING COUNT(*) > 100000 AND AVG(total_amount) > 20
        ORDER BY avg_fare DESC
    """).show()

    spark.stop()