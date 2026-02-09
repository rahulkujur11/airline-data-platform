# ============================================================
# GOLD LAYER — RPM YIELD FACT
# ============================================================
# Grain : Passenger × Flight Segment
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sha2,
    current_timestamp
)

spark = (
    SparkSession.builder
        .appName("Gold_RPM_Yield_Pipeline")
        .getOrCreate()
)

CATALOG = "airline_prod"
SILVER = "silver"
GOLD = "gold"
WRITE_MODE = "overwrite"

# ------------------------------------------------------------
# Read Silver
# ------------------------------------------------------------
boarding_df = spark.table(f"{CATALOG}.{SILVER}.boarding_pass_events")
flight_df = spark.table(f"{CATALOG}.{SILVER}.flight_operations")
revenue_df = spark.table(f"{CATALOG}.{SILVER}.ticket_segment_revenue")
route_distance_df = spark.table(f"{CATALOG}.{SILVER}.route_distance")

dim_date = spark.table(f"{CATALOG}.{GOLD}.dim_date")
dim_airport = spark.table(f"{CATALOG}.{GOLD}.dim_airport")
dim_flight = spark.table(f"{CATALOG}.{GOLD}.dim_flight")

# ------------------------------------------------------------
# Build FACT
# ------------------------------------------------------------
fact_rpm_df = (
    boarding_df

    # Ensure valid operated flight legs
    .join(flight_df, "flight_leg_id", "inner")

    # Attach revenue (ticket × segment)
    .join(
        revenue_df.select(
            "ticket_number",
            "flight_leg_id",
            col("base_fare_amount").alias("base_fare_revenue")
        ),
        ["ticket_number", "flight_leg_id"],
        "inner"
    )

    # Join Date
    .join(
        dim_date,
        boarding_df.flight_date == dim_date.full_date,
        "left"
    )

    # Join Flight
    .join(dim_flight, "flight_number", "left")

    # Origin Airport
    .join(
        dim_airport
            .select(
                col("airport_key").alias("origin_airport_key"),
                col("airport_code").alias("origin_airport")
            ),
        "origin_airport",
        "left"
    )

    # Destination Airport
    .join(
        dim_airport
            .select(
                col("airport_key").alias("destination_airport_key"),
                col("airport_code").alias("destination_airport")
            ),
        "destination_airport",
        "left"
    )

    # Route distance
    .join(
        route_distance_df,
        ["origin_airport", "destination_airport"],
        "left"
    )

    # Final projection
    .select(
        col("date_key"),
        col("flight_key"),
        col("origin_airport_key"),
        col("destination_airport_key"),

        col("flight_leg_id"),
        col("passenger_id"),
        col("ticket_number"),

        col("base_fare_revenue"),

        # distance placeholder (see NOTE below)
        col("segment_distance_miles"),

        current_timestamp().alias("etl_loaded_ts")
    )
)

# ------------------------------------------------------------
# Write FACT
# ------------------------------------------------------------
fact_rpm_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD}.fact_passenger_segment_revenue")

print("✅ fact_passenger_segment_revenue created")
