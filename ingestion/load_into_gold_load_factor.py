# ============================================================
# GOLD LAYER PIPELINE — LOAD FACTOR KPI
# ============================================================
# Author  : Data Engineering
# Purpose : Build star schema for Load Factor KPI
# Grain   : Flight leg × flight date
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sha2,
    current_timestamp
)

# ------------------------------------------------------------
# Spark Session
# ------------------------------------------------------------
spark = (
    SparkSession.builder
        .appName("Gold_Load_Factor_Pipeline")
        .getOrCreate()
)

print("🚀 Starting GOLD layer pipeline for Load Factor KPI")

# ------------------------------------------------------------
# Configuration
# ------------------------------------------------------------
CATALOG = "airline_prod"
SILVER_DB = "silver"
GOLD_DB = "gold"

WRITE_MODE = "overwrite"   # Change to MERGE for incremental later

print(f"📌 Catalog     : {CATALOG}")
print(f"📌 Silver DB   : {SILVER_DB}")
print(f"📌 Gold DB     : {GOLD_DB}")
print(f"📌 Write Mode  : {WRITE_MODE}")

# ------------------------------------------------------------
# Read Silver Tables
# ------------------------------------------------------------
print("📥 Reading Silver tables")

boarding_df = spark.table(f"{CATALOG}.{SILVER_DB}.boarding_pass_events")
flight_legs_df = spark.table(f"{CATALOG}.{SILVER_DB}.flight_operations")
aircraft_df = spark.table(f"{CATALOG}.{SILVER_DB}.aircraft_configuration")
airport_df = spark.table(f"{CATALOG}.{SILVER_DB}.airport_master")

print("✅ Silver tables loaded successfully")

# ============================================================
# DIMENSION TABLES
# ============================================================

# ------------------------------------------------------------
# DIM_DATE
# ------------------------------------------------------------
print("🧱 Building dim_date")

dim_date_df = (
    flight_legs_df
        .select(col("flight_date").alias("full_date"))
        .distinct()
        .withColumn(
            "date_key",
            sha2(col("full_date").cast("string"), 256)
        )
)

dim_date_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD_DB}.dim_date")

print(f"✅ dim_date created with {dim_date_df.count()} rows")

# ------------------------------------------------------------
# DIM_AIRPORT (Role-playing: Origin / Destination)
# ------------------------------------------------------------
print("🧱 Building dim_airport")

dim_airport_df = (
    airport_df
        .withColumn(
            "airport_key",
            sha2(col("airport_code"), 256)
        )
)

dim_airport_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD_DB}.dim_airport")

print(f"✅ dim_airport created with {dim_airport_df.count()} rows")

# ------------------------------------------------------------
# DIM_AIRCRAFT
# ------------------------------------------------------------
print("🧱 Building dim_aircraft")

dim_aircraft_df = (
    aircraft_df
        .withColumn(
            "aircraft_key",
            sha2(col("aircraft_tail_number"), 256)
        )
        .select(
            "aircraft_key",
            "aircraft_tail_number",
            "aircraft_type",
            "seat_capacity_total",
            "seat_capacity_economy",
            "seat_capacity_business",
            "seat_capacity_first"
        )
)

dim_aircraft_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD_DB}.dim_aircraft")

print(f"✅ dim_aircraft created with {dim_aircraft_df.count()} rows")

# ------------------------------------------------------------
# DIM_FLIGHT
# ------------------------------------------------------------
print("🧱 Building dim_flight")

dim_flight_df = (
    flight_legs_df
        .select("flight_number")
        .distinct()
        .withColumn(
            "flight_key",
            sha2(col("flight_number"), 256)
        )
)

dim_flight_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD_DB}.dim_flight")

print(f"✅ dim_flight created with {dim_flight_df.count()} rows")

# ============================================================
# FACT TABLE — LOAD FACTOR
# ============================================================

print("📊 Building fact_flight_leg_load_factor")

# ------------------------------------------------------------
# Aggregate boarded passengers per flight leg
# ------------------------------------------------------------
boarded_counts_df = (
    boarding_df
        .groupBy("flight_leg_id")
        .agg(count("*").alias("boarded_passenger_count"))
)

print("✅ Boarded passenger aggregation completed")

# ------------------------------------------------------------
# Build Fact Dataset (clean star schema joins)
# ------------------------------------------------------------
fact_df = (
    flight_legs_df

        # Attach boarded passenger counts
        .join(boarded_counts_df, "flight_leg_id", "left")
        .fillna({"boarded_passenger_count": 0})

        # Join date dimension
        .join(
            dim_date_df,
            col("flight_date") == col("full_date"),
            "left"
        )

        # Join flight dimension
        .join(
            dim_flight_df,
            "flight_number",
            "left"
        )

        # Join origin airport dimension
        .join(
            dim_airport_df
                .select(
                    col("airport_key").alias("origin_airport_key"),
                    col("airport_code").alias("origin_airport")
                ),
            "origin_airport",
            "left"
        )

        # Join destination airport dimension
        .join(
            dim_airport_df
                .select(
                    col("airport_key").alias("destination_airport_key"),
                    col("airport_code").alias("destination_airport")
                ),
            "destination_airport",
            "left"
        )

        # Join aircraft dimension (includes seat capacity)
        .join(
            dim_aircraft_df,
            "aircraft_tail_number",
            "left"
        )

        # Final projection (only ONE capacity column now)
        .select(
            col("date_key"),
            col("origin_airport_key"),
            col("destination_airport_key"),
            col("aircraft_key"),
            col("flight_key"),

            col("flight_leg_id"),

            col("boarded_passenger_count"),
            col("seat_capacity_total"),

            (col("boarded_passenger_count") / col("seat_capacity_total"))
                .alias("load_factor"),

            current_timestamp().alias("etl_loaded_ts")
        )
)

# ------------------------------------------------------------
# Write Fact Table
# ------------------------------------------------------------
fact_df.write \
    .format("delta") \
    .mode(WRITE_MODE) \
    .saveAsTable(f"{CATALOG}.{GOLD_DB}.fact_flight_leg_load_factor")

print(f"✅ fact_flight_leg_load_factor created with {fact_df.count()} rows")

# ============================================================
# DATA QUALITY CHECKS (MANDATORY)
# ============================================================

print("🔍 Running Gold data quality checks")

# Load factor must be between 0 and 1
invalid_lf_count = (
    fact_df
        .filter((col("load_factor") < 0) | (col("load_factor") > 1))
        .count()
)

if invalid_lf_count > 0:
    raise Exception(f"❌ Invalid load factor values found: {invalid_lf_count}")

# No null foreign keys
null_fk_count = (
    fact_df
        .filter(
            col("date_key").isNull() |
            col("origin_airport_key").isNull() |
            col("destination_airport_key").isNull() |
            col("aircraft_key").isNull() |
            col("flight_key").isNull()
        )
        .count()
)

if null_fk_count > 0:
    raise Exception(f"❌ Null foreign keys found: {null_fk_count}")

print("✅ Gold data quality checks passed")

# ============================================================
# PIPELINE COMPLETE
# ============================================================

print("🎉 GOLD layer Load Factor pipeline completed successfully")
