"""
cleaning.py
Applies justified cleaning rules to the raw dataset, based on real
data-quality issues found during profiling. Every rule is explained
with Problem / Decision / Reason, and row counts are tracked at each step.
"""

from pyspark.sql import functions as F
from ingestion import get_spark_session, load_raw_trips


def clean_trips(df):
    counts = {}
    counts["0_raw"] = df.count()
    print(f"Starting rows: {counts['0_raw']:,}")

    # ── Rule 1: Drop corrupted/out-of-range pickup dates ──
    # Problem: profiling found pickups as early as 2007 and a few past our
    # Jan-Jun 2025 window (24 rows) - these are corrupted timestamps.
    # Decision: remove rows outside [2025-01-01, 2025-07-01).
    # Reason: our dataset is explicitly 6 months of 2025; anything else is
    # a parsing/entry error, not real data.
    df = df.filter(
        (F.col("tpep_pickup_datetime") >= "2025-01-01") &
        (F.col("tpep_pickup_datetime") < "2025-07-01")
    )
    counts["1_after_date_range"] = df.count()

    # ── Rule 2: Drop dropoff-before-pickup trips ──
    # Problem: 793 rows have dropoff time earlier than pickup time -
    # logically impossible.
    # Decision: remove them outright.
    df = df.filter(F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime"))
    counts["2_after_time_logic"] = df.count()

    # ── Rule 3: Fix invalid passenger_count ──
    # Problem: 138,981 rows have passenger_count = 0 (invalid - a trip
    # needs at least 1 person). Separately, 5,418,601 rows have NULL
    # passenger_count, correlated with a whole block of missing fields
    # (likely a vendor/trip-type that doesn't report this data) - these
    # are NOT necessarily bad trips, just incomplete metadata.
    # Decision: remove the 0-passenger rows (genuinely invalid);
    # fill NULLs with 1 (the dataset's overwhelming mode - 14.8M of
    # 18.6M non-null trips have exactly 1 passenger) rather than
    # dropping 22.5% of the dataset.
    # Reason: dropping 5.4M rows over one missing field would destroy
    # most of our fare/distance/revenue analysis for no good reason.
    df = df.filter((F.col("passenger_count").isNull()) | (F.col("passenger_count") > 0))
    df = df.fillna({"passenger_count": 1})
    counts["3_after_passenger_fix"] = df.count()

    # ── Rule 4: Fix missing RatecodeID ──
    # Problem: RatecodeID is NULL in the same 5.4M-row block.
    # Decision: fill with 99, which is TLC's OWN official code for
    # "Null/unknown" rate type - we're not inventing a value, just
    # making an implicit null explicit using the dataset's own convention.
    df = df.fillna({"RatecodeID": 99})
    counts["4_after_ratecode_fix"] = df.count()

    # ── Rule 5: Remove zero/invalid distance trips ──
    # Problem: 661,842 rows have trip_distance = 0, which can't support
    # fare_per_mile or speed calculations in Phase 6, and (no negative
    # distances existed, profiling confirmed 0 negative).
    # Decision: remove trip_distance <= 0.
    # Reason: a real taxi trip covers some distance; 0 is a recording
    # error, not a valid short trip.
    df = df.filter(F.col("trip_distance") > 0)
    counts["5_after_distance_fix"] = df.count()

    # ── Rule 6: Remove zero-fare trips ──
    # Problem: 10,015 rows have fare_amount = 0.
    # Decision: remove them.
    # Reason: a tiny fraction (0.04%) of the dataset; likely test/void
    # trips, not worth the complexity of flagging separately.
    df = df.filter(F.col("fare_amount") != 0)
    counts["6_after_zero_fare"] = df.count()

    # ── Rule 7: Flag (not remove) negative fares ──
    # Problem: 1,323,048 rows (~5.5%) have negative fare_amount -
    # likely legitimate refunds/corrections in TLC's billing system,
    # not pure errors.
    # Decision: keep the rows, add an `is_fare_adjustment` flag.
    # Reason: deleting 5.5% of real data risks losing legitimate trips;
    # instead we exclude flagged rows from revenue/fare averages later
    # while keeping them for trip-count/geographic analysis.
    df = df.withColumn("is_fare_adjustment", F.col("fare_amount") < 0)
    counts["7_after_fare_flag"] = df.count()  # unchanged - no rows removed

    # ── Rule 8: Cap extreme outliers in distance and fare ──
    # Problem: trip_distance max was 386,088 miles; fare_amount max was
    # $863,372 - both physically impossible for an NYC taxi trip.
    # Decision: remove trips with trip_distance > 100 miles or
    # fare_amount (absolute value) > $500.
    # Reason: NYC's largest plausible taxi trip (e.g. JFK to far upstate)
    # is nowhere near 100 miles; these are corrupted/erroneous values
    # distorting every average we'll compute.
    df = df.filter(
        (F.col("trip_distance") <= 100) &
        (F.abs(F.col("fare_amount")) <= 500)
    )
    counts["8_after_outlier_cap"] = df.count()

    # ── Rule 9: Drop invalid payment_type (code 5 - not an official TLC code) ──
    # Problem: payment_type = 5 appears in only 3 rows; valid TLC codes
    # are 0-6 but 5 isn't defined in the official data dictionary.
    # Decision: remove (negligible volume).
    df = df.filter(F.col("payment_type") != 5)
    counts["9_after_payment_fix"] = df.count()

    return df, counts


def print_cleaning_summary(counts):
    print("\n=== CLEANING SUMMARY ===")
    steps = list(counts.items())
    for i in range(1, len(steps)):
        prev_name, prev_val = steps[i - 1]
        name, val = steps[i]
        removed = prev_val - val
        pct = (removed / prev_val * 100) if prev_val else 0
        print(f"{name}: {val:,} rows (removed {removed:,}, {pct:.3f}%)")

    total_removed = steps[0][1] - steps[-1][1]
    total_pct = (total_removed / steps[0][1]) * 100
    print(f"\nTOTAL: {steps[0][1]:,} -> {steps[-1][1]:,} "
          f"(removed {total_removed:,}, {total_pct:.2f}%)")


if __name__ == "__main__":
    spark = get_spark_session()
    df = load_raw_trips(spark)

    cleaned_df, counts = clean_trips(df)
    print_cleaning_summary(counts)

    print("\n=== WRITING CLEANED DATA TO data/processed/ ===")
    cleaned_df.write.mode("overwrite").parquet("data/processed/trips_cleaned.parquet")
    print("Done.")

    spark.stop()