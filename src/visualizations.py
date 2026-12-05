"""
visualizations.py
Reads the small aggregated summary tables back OUT of MySQL (not from
Spark) and creates charts - demonstrating the full loop:
Spark computes -> MySQL stores -> downstream reporting reads it back.
"""

import os
import pandas as pd
import mysql.connector
import matplotlib
matplotlib.use("Agg")  # no display needed, just save files
import matplotlib.pyplot as plt
from dotenv import load_dotenv

load_dotenv("config/.env")

conn = mysql.connector.connect(
    host=os.getenv("MYSQL_HOST", "localhost"),
    port=int(os.getenv("MYSQL_PORT", 3306)),
    user=os.getenv("MYSQL_USER", "root"),
    password=os.getenv("MYSQL_PASSWORD"),
    database=os.getenv("MYSQL_DATABASE", "nyc_taxi_analytics"),
)

os.makedirs("outputs/charts", exist_ok=True)

def read_table(table_name):
    return pd.read_sql(f"SELECT * FROM {table_name}", conn)


# --- Chart 1: Trips by hour ---
hourly = read_table("hourly_demand_summary").sort_values("pickup_hour")
plt.figure(figsize=(10, 5))
plt.bar(hourly["pickup_hour"], hourly["trip_count"], color="#2563eb")
plt.title("NYC Taxi Trips by Hour of Day")
plt.xlabel("Hour (0-23)")
plt.ylabel("Trip Count")
plt.xticks(range(0, 24))
plt.tight_layout()
plt.savefig("outputs/charts/trips_by_hour.png", dpi=150)
plt.close()
print("Saved: trips_by_hour.png")

# --- Chart 2: Trips by month ---
monthly = read_table("monthly_trip_summary").sort_values("pickup_month")
plt.figure(figsize=(8, 5))
plt.plot(monthly["pickup_month"], monthly["trip_count"], marker="o", color="#16a34a")
plt.title("NYC Taxi Trips by Month (Jan-Jun 2025)")
plt.xlabel("Month")
plt.ylabel("Trip Count")
plt.xticks(monthly["pickup_month"])
plt.tight_layout()
plt.savefig("outputs/charts/trips_by_month.png", dpi=150)
plt.close()
print("Saved: trips_by_month.png")

# --- Chart 3: Revenue by borough ---
borough = read_table("borough_summary").sort_values("total_revenue", ascending=False)
plt.figure(figsize=(9, 5))
plt.bar(borough["pickup_borough"], borough["total_revenue"], color="#dc2626")
plt.title("Total Revenue by Pickup Borough")
plt.xlabel("Borough")
plt.ylabel("Total Revenue ($)")
plt.xticks(rotation=30, ha="right")
plt.tight_layout()
plt.savefig("outputs/charts/revenue_by_borough.png", dpi=150)
plt.close()
print("Saved: revenue_by_borough.png")

# --- Chart 4: Average fare by borough ---
plt.figure(figsize=(9, 5))
plt.bar(borough["pickup_borough"], borough["avg_fare"], color="#9333ea")
plt.title("Average Fare by Pickup Borough")
plt.xlabel("Borough")
plt.ylabel("Average Fare ($)")
plt.xticks(rotation=30, ha="right")
plt.tight_layout()
plt.savefig("outputs/charts/avg_fare_by_borough.png", dpi=150)
plt.close()
print("Saved: avg_fare_by_borough.png")

# --- Chart 5: Payment type distribution (pie chart) ---
payment = read_table("payment_summary")
labels_map = {0: "Unknown", 1: "Credit Card", 2: "Cash", 3: "No Charge", 4: "Dispute"}
payment["label"] = payment["payment_type"].map(labels_map).fillna("Other")
payment = payment.sort_values("trip_count", ascending=False)

plt.figure(figsize=(8, 7))
colors = plt.cm.tab10.colors
wedges, _, autotexts = plt.pie(
    payment["trip_count"],
    autopct="%1.1f%%",
    startangle=90,
    pctdistance=0.8,
    colors=colors,
)
plt.legend(
    wedges,
    payment["label"],
    title="Payment Method",
    loc="center left",
    bbox_to_anchor=(1, 0.5),
)
plt.title("Payment Method Distribution")
plt.tight_layout()
plt.savefig("outputs/charts/payment_distribution.png", dpi=150, bbox_inches="tight")
plt.close()
print("Saved: payment_distribution.png")

# --- Chart 6: Top 10 busiest pickup zones ---
zones = read_table("zone_summary").sort_values("trip_count", ascending=False).head(10)
plt.figure(figsize=(10, 6))
plt.barh(zones["pickup_zone"], zones["trip_count"], color="#0d9488")
plt.title("Top 10 Busiest Pickup Zones")
plt.xlabel("Trip Count")
plt.gca().invert_yaxis()
plt.tight_layout()
plt.savefig("outputs/charts/top_pickup_zones.png", dpi=150)
plt.close()
print("Saved: top_pickup_zones.png")

conn.close()
print("\nAll charts saved to outputs/charts/")