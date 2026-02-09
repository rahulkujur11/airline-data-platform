from pyspark.sql.functions import (
    current_timestamp,
    to_date,
    input_file_name,
    col
)

# ----------------------------------------------------
# Source path (S3)
# ----------------------------------------------------
S3_SOURCE_PATH = "s3://airline-data-platform/boarding_pass_events/boarding_pass_events.csv"

# ----------------------------------------------------
# Target table (Unity Catalog)
# ----------------------------------------------------
TARGET_TABLE = "airline_prod.bronze.boarding_pass_events"

# ----------------------------------------------------
# Read CSV from S3 (raw ingest)
# ----------------------------------------------------
raw_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(S3_SOURCE_PATH)
)

# ----------------------------------------------------
# Add bronze ingestion metadata
# ----------------------------------------------------
bronze_df = (
    raw_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("ingestion_date", to_date(current_timestamp()))
    .withColumn("source_file_name", col("_metadata.file_path"))
)

# ----------------------------------------------------
# Write to Bronze Delta Table
# - Append only
# - Partitioned by ingestion_date
# - Schema evolution enabled
# ----------------------------------------------------
(
    bronze_df.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .partitionBy("ingestion_date")
    .saveAsTable(TARGET_TABLE)
)

print(f"✅ Loaded data into {TARGET_TABLE}")
