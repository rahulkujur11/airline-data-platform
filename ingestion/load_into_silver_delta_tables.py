from pyspark.sql.functions import (
    col, concat_ws, row_number
)
from pyspark.sql.window import Window


# ============================================================
# BOARDING PASS EVENTS — SILVER
# ============================================================

boarding_silver_df = (
    spark.table("airline_prod.bronze.boarding_pass_events")

    # Keep only successfully boarded passengers
    .filter(col("boarding_status") == "BOARDED")

    # Remove corrupt or incomplete records
    .filter(col("boarding_timestamp").isNotNull())

    # Create unique flight leg identifier
    .withColumn(
        "flight_leg_id",
        concat_ws("_", col("flight_number"), col("flight_date"), col("leg_sequence"))
    )

    # Ensure idempotent load
    .dropDuplicates(["boarding_pass_id"])
)

boarding_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_prod.silver.boarding_pass_events")


# ============================================================
# FLIGHT OPERATIONS — SILVER
# ============================================================

flight_legs_silver_df = (
    spark.table("airline_prod.bronze.flight_operations")

    # Only flights that actually flew
    .filter(col("flight_status") == "OPERATED")

    # Create consistent flight leg key
    .withColumn(
        "flight_leg_id",
        concat_ws("_", col("flight_number"), col("flight_date"), col("leg_sequence"))
    )

    # One row per flight leg
    .dropDuplicates(["flight_leg_id"])
)

flight_legs_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_prod.silver.flight_operations")


# ============================================================
# AIRCRAFT CONFIGURATION — SILVER
# ============================================================

window_aircraft = (
    Window.partitionBy("aircraft_tail_number")
          .orderBy(col("ingestion_timestamp").desc())
)

aircraft_configuration_silver_df = (
    spark.table("airline_prod.bronze.aircraft_configuration")

    # Remove invalid seat layouts
    .filter(col("seat_capacity_total") > 0)

    # Select latest configuration per aircraft
    .withColumn("rn", row_number().over(window_aircraft))
    .filter(col("rn") == 1)
    .drop("rn")
)

aircraft_configuration_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_prod.silver.aircraft_configuration")


# ============================================================
# SEAT INVENTORY SNAPSHOT — SILVER
# ============================================================

window_inventory = (
    Window.partitionBy("flight_number", "flight_date")
          .orderBy(col("snapshot_date").desc())
)

seat_inventory_silver_df = (
    spark.table("airline_prod.bronze.seat_inventory_snapshot")

    # Remove negative inventory artifacts
    .filter(col("seats_available_total") >= 0)

    # Keep most recent snapshot per flight/day
    .withColumn("rn", row_number().over(window_inventory))
    .filter(col("rn") == 1)
    .drop("rn")
)

seat_inventory_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_prod.silver.seat_inventory_snapshot")


# ============================================================
# TICKET SEGMENT REVENUE — SILVER
# ============================================================

ticket_revenue_silver_df = (
    spark.table("airline_prod.bronze.ticket_segment_revenue")

    # Only earned revenue
    .filter(col("coupon_status") == "FLOWN")

    # Create consistent flight leg key
    .withColumn(
        "flight_leg_id",
        concat_ws("_", col("flight_number"), col("flight_date"), col("leg_sequence"))
    )

    # Idempotency
    .dropDuplicates(["ticket_number", "flight_leg_id"])
)

ticket_revenue_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_prod.silver.ticket_segment_revenue")

print("✅ Silver ticket_segment_revenue created")



# ============================================================
# AIRPORT MASTER — SILVER
# ============================================================

airports_silver_df = (
    spark.table("airline_prod.bronze.airport_master")
        .dropDuplicates(["airport_code"])
)

airports_silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("airline_prod.silver.airport_master")


# ============================================================
# DATA QUALITY CHECKS
# ============================================================

# ------------------------------------------------------------
# CHECK 1: No boarded passengers on non-existent flight legs
# ------------------------------------------------------------

orphan_check = (
    boarding_silver_df
        .join(
            flight_legs_silver_df,
            on="flight_leg_id",
            how="left_anti"
        )
        .count()
)

assert orphan_check == 0, \
    f"❌ Orphan boarding events detected: {orphan_check}"


# ------------------------------------------------------------
# CHECK 2: Boarded passengers must not exceed aircraft capacity
# ------------------------------------------------------------

capacity_check = (
    boarding_silver_df

        # Count boarded passengers per flight leg
        .groupBy("flight_leg_id")
        .count()
        .withColumnRenamed("count", "boarded_passengers")

        # Attach aircraft tail number from flight operations
        .join(
            flight_legs_silver_df.select(
                "flight_leg_id",
                "aircraft_tail_number"
            ),
            on="flight_leg_id",
            how="left"
        )

        # Attach aircraft seat capacity
        .join(
            aircraft_configuration_silver_df.select(
                "aircraft_tail_number",
                "seat_capacity_total"
            ),
            on="aircraft_tail_number",
            how="left"
        )

        # Detect over-capacity situations
        .filter(col("boarded_passengers") > col("seat_capacity_total"))
        .count()
)

assert capacity_check == 0, \
    f"❌ Over-capacity flights detected: {capacity_check}"


# ============================================================
# PIPELINE SUCCESS
# ============================================================

print("✅ Silver layer built successfully with all data quality checks passed.")
