# NYC Taxi Big Data Analytics Pipeline

An end-to-end big data analytics project built on **24+ million real NYC Yellow Taxi trip records**, using Apache Spark (PySpark), Spark SQL, RDDs, and MySQL via JDBC — covering the full pipeline from raw data to business insights.

![Trips by Hour](outputs/charts/trips_by_hour.png)

## Project Overview

This project simulates the real workflow of a Data Analyst / Data Engineer: ingesting large-scale raw data, profiling and cleaning it with evidence-based rules, engineering analytical features, answering business questions with Spark DataFrames/SQL/RDDs, and persisting summarized results in a relational database via JDBC.

## Business Problem

NYC taxi operators need to answer practical operational questions: When is demand highest? Which boroughs and zones generate the most revenue? How does payment behavior vary? Where should drivers be positioned for the best return? This project answers these questions using real trip-level data rather than assumptions.

## Architecture

```
NYC TLC Trip Data (Parquet)
        ↓
Raw Data Layer (data/raw/)
        ↓
PySpark Ingestion
        ↓
Data Profiling
        ↓
Data Cleaning (evidence-based rules)
        ↓
Feature Engineering + Zone Lookup Join
        ↓
Spark DataFrame Analysis  |  Spark SQL Analysis  |  RDD Analysis
        ↓
Aggregated Analytical Tables
        ↓
JDBC
        ↓
MySQL (nyc_taxi_analytics)
        ↓
Visualizations & Business Insights
```

## Dataset

| Attribute | Detail |
|---|---|
| Source | [NYC Taxi & Limousine Commission (TLC) Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) |
| Dataset | Yellow Taxi Trip Records, January–June 2025 (6 monthly Parquet files) |
| Reference data | NYC Taxi Zone Lookup Table (265 zones, boroughs, service zones) |
| Raw size | ~390 MB across 6 Parquet files |
| Total records | 24,083,384 trips, 20 columns |
| After cleaning | 23,279,855 trips (3.34% removed, each rule justified) |

## Technology Stack

- **Apache Spark / PySpark 3.5.3** — distributed data processing
- **Spark DataFrames & Spark SQL** — structured analysis
- **Spark RDDs** — low-level distributed operations, used selectively for comparison
- **MySQL 8.4** — relational storage for aggregated analytical tables
- **JDBC** — Spark-to-MySQL connectivity (MySQL Connector/J 8.4.0)
- **Python 3.11**, **pandas**, **matplotlib** — supporting tooling and visualization
- **WSL2 (Ubuntu 26.04)**, **VS Code**, **Git/GitHub** — development environment

## Pipeline

1. **Ingestion** — loaded all 6 monthly Parquet files as one unified Spark DataFrame using wildcard paths
2. **Profiling** — scanned the raw data for nulls, duplicates, outliers, and logical inconsistencies before any cleaning
3. **Cleaning** — applied 9 evidence-based rules (see below)
4. **Feature Engineering** — derived 15+ analytical columns and joined the Taxi Zone Lookup table via a broadcast join
5. **Analysis** — answered business questions three ways: DataFrame API, Spark SQL, and RDDs
6. **MySQL Export** — wrote 6 aggregated summary tables to MySQL via JDBC
7. **Visualization** — read summaries back out of MySQL to generate charts

## Data Cleaning

| Rule | Rows Removed | Reason |
|---|---|---|
| Corrupted/out-of-range pickup dates | 24 | Dates outside Jan–Jun 2025 (one as old as 2007) |
| Dropoff before pickup | 793 | Logically impossible |
| Zero passenger count | 138,977 | Invalid; NULLs filled with mode (1) instead of dropped |
| Zero/invalid trip distance | 656,253 | Can't support derived speed/fare-per-mile features |
| Zero fare | 5,839 | Negligible volume, likely void transactions |
| Outlier trip distance/fare (>100mi or >$500) | 1,642 | Physically impossible values (max raw distance was 386,088 miles) |
| Invalid payment_type code | 1 | Code 5 isn't an official TLC payment type |

**Negative fares (1,323,048 rows, ~5.5%) were deliberately NOT deleted** — flagged with an `is_fare_adjustment` column instead, since they likely represent legitimate refunds/corrections, and are excluded only from revenue/fare averages, not from the dataset.

**Result: 24,083,384 → 23,279,855 rows (3.34% removed)**

## Feature Engineering

`trip_duration_minutes`, `pickup_hour`, `pickup_day_of_week`, `pickup_month`, `is_weekend`, `is_rush_hour`, `time_of_day` (Morning/Afternoon/Evening/Night), `average_speed_mph`, `fare_per_mile`, `tip_percentage`, plus pickup/dropoff `borough`, `zone`, and `service_zone` via a broadcast join against the Taxi Zone Lookup table.

## Analysis Questions

15 business questions answered via Spark DataFrames, including demand by hour/day/month, revenue by borough, busiest pickup zones, payment method distribution, rush-hour speed impact, and borough-to-borough trip flows.

## Spark SQL

8 SQL queries using window functions (`RANK()`, `LAG()`, running totals), CTEs, `CASE WHEN`, explicit `JOIN`s, and `HAVING` clauses — including per-borough zone rankings and month-over-month growth analysis.

## RDD Analysis

3 RDD-based analyses using `map`, `filter`, `reduceByKey`, `mapValues`, and `sortBy`, benchmarked directly against equivalent DataFrame and SQL implementations on the same question (trip counts by payment type):

| Approach | Time |
|---|---|
| RDD | 60.23 seconds |
| DataFrame | 2.13 seconds |
| Spark SQL | 1.65 seconds |

RDDs were **~28-36x slower** than DataFrame/SQL, because DataFrames and SQL let Spark's Catalyst optimizer plan the full query in advance (column pruning, predicate pushdown), while RDDs operate on opaque Python objects with no such optimization. RDDs remain useful for custom logic that doesn't map cleanly to SQL; DataFrames/SQL are preferred for standard structured analysis.

## MySQL Integration

6 aggregated summary tables (not raw trip data) were written from Spark to MySQL via JDBC:

- `monthly_trip_summary`, `hourly_demand_summary`, `borough_summary`, `zone_summary`, `payment_summary`, `route_summary`

Raw 23M-row data was deliberately kept out of MySQL — only business-ready summaries (a few rows to a few hundred rows each) were persisted, since MySQL is meant to serve fast downstream queries, not replace Spark's distributed processing.

## Key Findings

1. **Manhattan dominates volume, Queens dominates value per trip** — Manhattan: 19.2M trips, $15.82 avg fare; Queens: 2M trips, $49.73 avg fare (driven by airport trips averaging 11.37 miles vs Manhattan's 2.44 miles).
2. **Demand peaks in the evening** — 6PM is the busiest hour (1,598,220 trips), while 4AM is the quietest.
3. **Rush hour measurably slows trips** — average speed drops from 12.05 mph (off-peak) to 10.52 mph during rush hour.
4. **Early morning trips are the most valuable per trip** — 5AM averages $34.60/trip, higher than any evening hour, due to longer airport/outer-borough runs with less competing short-hop traffic.
5. **Credit card is the dominant payment method** (66%), with recorded tips averaging 25.84% — cash trips show 0% recorded tips, likely a data-capture limitation rather than true behavior.
6. **JFK Airport is the 3rd busiest pickup zone citywide**, despite competing against dozens of individual Manhattan zones.
7. **24% of the raw dataset came from vendors/trip types missing several fields together** (passenger count, rate code, etc.) — handled via imputation rather than deletion to preserve data volume.
8. **Zero exact duplicate records** were found in the raw 24M-row dataset.
9. **RDDs were 28-36x slower** than equivalent DataFrame/SQL operations on identical questions — direct, measured evidence of Spark's query optimizer value.
10. **Month-over-month demand is volatile, not steadily growing** — March (+16.3%) and May (+14.8%) saw strong growth, while April (-4.1%) and June (-5.9%) declined.

## Project Structure

```
nyc-taxi-big-data-analytics/
├── data/
│   ├── raw/                  # Original downloaded Parquet files (not in repo)
│   └── processed/            # Cleaned & enriched Parquet output (not in repo)
├── src/
│   ├── ingestion.py          # Loads raw Parquet files into Spark
│   ├── profiling.py          # Data quality profiling
│   ├── cleaning.py           # Evidence-based cleaning rules
│   ├── transformations.py    # Feature engineering + zone join
│   ├── dataframe_analysis.py # 15 DataFrame-based business analyses
│   ├── sql_analysis.py       # 8 Spark SQL queries
│   ├── rdd_analysis.py       # RDD analysis + performance comparison
│   ├── mysql_export.py       # Spark → JDBC → MySQL writer
│   └── visualizations.py     # MySQL → pandas → matplotlib charts
├── outputs/charts/            # Generated visualizations
├── config/
│   └── config.example.env    # Template for DB credentials (no real secrets)
├── requirements.txt
└── README.md
```

## How to Run

```bash
# Environment: WSL2 Ubuntu, Python 3.11, Java 17, MySQL 8.4
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Place a config/.env with real MySQL credentials (see config.example.env)

python3 src/ingestion.py
python3 src/profiling.py
python3 src/cleaning.py
python3 src/transformations.py
python3 src/dataframe_analysis.py
python3 src/sql_analysis.py
python3 src/rdd_analysis.py
python3 src/mysql_export.py
python3 src/visualizations.py
```

## Sample Results

![Revenue by Borough](outputs/charts/revenue_by_borough.png)
![Payment Method Distribution](outputs/charts/payment_distribution.png)
![Top Pickup Zones](outputs/charts/top_pickup_zones.png)

## Skills Demonstrated

Distributed data processing (Apache Spark/PySpark), data profiling and evidence-based cleaning, feature engineering, Spark SQL (window functions, CTEs, joins), RDD transformations and performance benchmarking, relational database design, JDBC integration, Python data visualization, and Linux/WSL environment troubleshooting.

## Potential Improvements

- Incorporate additional months/years of data to analyze longer-term seasonality
- Add a lightweight BI dashboard (e.g., Streamlit) reading directly from MySQL
- Automate the pipeline with Airflow or a similar orchestrator
- Deploy on a real multi-node Spark cluster to validate distributed scaling beyond local mode