from pyspark.sql.functions import (
    current_timestamp,
    to_date,
    to_timestamp,
    col,
    lit
)

# ====================================================
# Schema casting logic (CRITICAL)
# ====================================================
def apply_schema_casting(df, source_name):

    if source_name == "flight_operations":
        return (
            df
            .withColumn("flight_date", to_date(col("flight_date")))
            .withColumn("leg_sequence", col("leg_sequence").cast("int"))
            .withColumn("scheduled_departure_time", to_timestamp(col("scheduled_departure_time")))
            .withColumn("actual_departure_time", to_timestamp(col("actual_departure_time")))
        )

    elif source_name == "boarding_pass_events":
        return (
            df
            .withColumn("flight_date", to_date(col("flight_date")))
            .withColumn("leg_sequence", col("leg_sequence").cast("int"))
            .withColumn("boarding_timestamp", to_timestamp(col("boarding_timestamp")))
        )

    elif source_name == "seat_inventory_snapshot":
        return (
            df
            .withColumn("flight_date", to_date(col("flight_date")))
            .withColumn("snapshot_date", to_date(col("snapshot_date")))
            .withColumn("days_to_departure", col("days_to_departure").cast("int"))
            .withColumn("seats_available_total", col("seats_available_total").cast("int"))
            .withColumn("seats_sold_total", col("seats_sold_total").cast("int"))
        )

    elif source_name == "aircraft_configuration":
        return (
            df
            .withColumn("seat_capacity_total", col("seat_capacity_total").cast("int"))
            .withColumn("seat_capacity_economy", col("seat_capacity_economy").cast("int"))
            .withColumn("seat_capacity_business", col("seat_capacity_business").cast("int"))
            .withColumn("seat_capacity_first", col("seat_capacity_first").cast("int"))
            .withColumn("effective_start_date", to_date(col("effective_start_date")))
            .withColumn("effective_end_date", to_date(col("effective_end_date")))
        )

    elif source_name == "ticket_segment_revenue":
        return (
            df
            .withColumn("flight_date", to_date(col("flight_date")))
            .withColumn("leg_sequence", col("leg_sequence").cast("int"))
            .withColumn("base_fare_amount", col("base_fare_amount").cast("double"))
        )

    elif source_name == "airport_master":
        return df

    return df


# ====================================================
# Read control table
# ====================================================
control_df = (
    spark.table("airline_prod.control.bronze_ingestion_config")
         .filter(col("active_flag") == True)
)

# ====================================================
# Ingestion loop
# ====================================================
for row in control_df.toLocalIterator():

    source_name = row["source_name"]
    source_path = row["source_path"]
    target_table = row["target_table"]
    file_format = row["file_format"]

    print(f"🚀 Ingesting source: {source_name}")

    # -------------------------------
    # Read raw file(s)
    # -------------------------------
    raw_df = (
        spark.read
        .format(file_format)
        .option("header", "true")
        .load(source_path)
    )

    # -------------------------------
    # Enforce schema (MOST IMPORTANT)
    # -------------------------------
    cast_df = apply_schema_casting(raw_df, source_name)

    # -------------------------------
    # Add Bronze metadata
    # -------------------------------
    bronze_df = (
        cast_df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", to_date(current_timestamp()))
        .withColumn("source_file_name", lit(source_path))
        .withColumn("source_name", lit(source_name))
    )

    # -------------------------------
    # Write to Delta Bronze
    # -------------------------------
    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .partitionBy("ingestion_date")
        .option('mergeSchema', 'true').saveAsTable(target_table)
    )

    print(f"✅ Successfully loaded {source_name} into {target_table}")
