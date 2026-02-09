# ============================================================
# GOLD LAYER PIPELINE — RASM (Revenue per Available Seat Mile)
# ============================================================
# Author  : Data Engineering
# Purpose : Tie Load Factor + RPM Yield into RASM
# Grain   : Flight Leg × Flight Date
# Formula : RASM = Revenue / ASM
# ASM     : Seat Capacity × Distance
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum,
    current_timestamp
)

# ------------------------------------------------------------
# Spark Session
# ------------------------------------------------------------
spark = (
    SparkSession.builder
        .appName("Gold_RASM_Pipeline")
        .getOrCreate()
)

print("🚀 Starting GOLD layer RASM pipeline")

# ------------------------------------------------------------
# Configuration
# ------------------------------------------------------------
CATALOG = "airline_prod"
GOLD_DB = "gold"
WRITE_MODE = "overwrite"   # Switch to MERGE later if needed

print(f"📌 Catalog    : {CATALOG}")
print(f"📌 Gold DB    : {GOLD_DB}")
print(f"📌 Write Mode : {WRITE_MODE}")

# ------------------------------------------------------------
# Read Gold Inputs
# ------------------------------------------------------------
print("📥 Reading Gold fact tables")

load_factor_df = spark.table(
    f"{CATALOG}.{GOLD_DB}.fact_flight_leg_load_factor"
)

rpm_passenger_df = spark.table(
    f"{CATALOG}.{GOLD_DB}.fact_passenger_segment_revenue"
)

print("✅ Gold tables loaded")

# ============================================================
# STEP 1: Aggregate Passenger Revenue to Flight Leg Grain
# ============================================================

print("🧮 Aggregating revenue to flight-leg grain")

rpm_leg_df = (
    rpm_passenger_df
        .groupBy("flight_leg_id")
        .agg(
            sum("base_fare_revenue").alias("total_base_fare_revenue"),
            sum("segment_distance_miles").alias("total_passenger_miles")
        )
)

print(f"✅ Revenue aggregated for {rpm_leg_df.count()} flight legs")

# ============================================================
# STEP 2: Build RASM Fact
# ============================================================

print("📊 Building fact_flight_leg_rasm")

fact_rasm_df = (
    load_factor_df

        # Join revenue aggregates
        .join(
            rpm_leg_df,
            on="flight_leg_id",
            how="inner"
        )

        # Available Seat Miles (ASM)
        # ASM = Seat Capacity × Distance
        .withColumn(
            "available_seat_miles",
            col("seat_capacity_total") * col("total_passenger_miles")
        )

        # RASM
        .withColumn(
            "rasm",
            col("total_base_fare_revenue") / col("available_seat_miles")
        )

        # Final projection
        .select(
            col("date_key"),
            col("origin_airport_key"),
            col("destination_airport_key"),
            col("flight_key"),
            col("aircraft_key"),

            col("flight_leg_id"),

            col("seat_capacity_total"),
            col("total_base_fare_revenue"),
            col("available_seat_miles"),
            col("rasm"),

            current_timestamp().alias("etl_loaded_ts")
        )
)

# ------------------------------------------------------------
# Write Gold Fact
# ------------------------------------------------------------
fact_rasm_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD_DB}.fact_flight_leg_rasm")

print(f"✅ fact_flight_leg_rasm created with {fact_rasm_df.count()} rows")

# ============================================================
# DATA QUALITY CHECKS (MANDATORY)
# ============================================================

print("🔍 Running RASM data quality checks")

# ------------------------------------------------------------
# CHECK 1: RASM must be >= 0
# ------------------------------------------------------------
negative_rasm_count = (
    fact_rasm_df
        .filter(col("rasm") < 0)
        .count()
)

if negative_rasm_count > 0:
    raise Exception(f"❌ Negative RASM values found: {negative_rasm_count}")

# ------------------------------------------------------------
# CHECK 2: No null foreign keys
# ------------------------------------------------------------
null_fk_count = (
    fact_rasm_df
        .filter(
            col("date_key").isNull() |
            col("origin_airport_key").isNull() |
            col("destination_airport_key").isNull() |
            col("flight_key").isNull() |
            col("aircraft_key").isNull()
        )
        .count()
)

if null_fk_count > 0:
    raise Exception(f"❌ Null foreign keys detected: {null_fk_count}")

# ------------------------------------------------------------
# CHECK 3: ASM must be > 0
# ------------------------------------------------------------
invalid_asm_count = (
    fact_rasm_df
        .filter(col("available_seat_miles") <= 0)
        .count()
)

if invalid_asm_count > 0:
    raise Exception(f"❌ Invalid ASM values detected: {invalid_asm_count}")

print("✅ RASM data quality checks passed")

# ============================================================
# PIPELINE COMPLETE
# ============================================================

print("🎉 GOLD layer RASM pipeline completed successfully")
