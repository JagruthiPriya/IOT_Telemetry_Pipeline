from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    lit,
    concat_ws,
    row_number,
    expr
)
from pyspark.sql.window import Window


# 1. Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_PATH = str(
    BASE_DIR / "storage" / "bronze" / "telemetry"
)

VALID_PATH = str(
    BASE_DIR / "storage" / "silver" / "valid"
)

REJECTED_PATH = str(
    BASE_DIR / "storage" / "silver" / "rejected"
)


# 2. Registered devices
VALID_DEVICES = [
    "DEV001",
    "DEV002",
    "DEV003",
    "DEV004"
]


# 3. Create SparkSession
spark = (
    SparkSession.builder
    .appName("IoT_Telemetry_Silver_Validation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def main():

    print("\nStarting Silver Data Validation")

    # 4. Read Bronze data
    df = spark.read.parquet(BRONZE_PATH)

    original_count = df.count()

    print("\nOriginal Bronze Records:", original_count)

    # 5. Convert timestamp safely
    df = df.withColumn(
        "parsed_timestamp",
        expr("try_to_timestamp(event_timestamp)")
    )

    # 6. Identify duplicate event IDs
    window_spec = (
        Window
        .partitionBy("event_id")
        .orderBy(col("ingestion_timestamp").asc())
    )

    df = df.withColumn(
        "duplicate_rank",
        row_number().over(window_spec)
    )

    # 7. Create validation reasons
    df = df.withColumn(
        "rejection_reason",
        concat_ws(
            " | ",

            when(
                col("event_id").isNull() |
                (col("event_id") == ""),
                lit("Missing event ID")
            ),

            when(
                col("device_id").isNull() |
                (col("device_id") == ""),
                lit("Missing device ID")
            ),

            when(
                ~col("device_id").isin(VALID_DEVICES) &
                col("device_id").isNotNull(),
                lit("Unregistered device ID")
            ),

            when(
                col("parsed_timestamp").isNull(),
                lit("Invalid timestamp")
            ),

            when(
                col("energy_kwh").isNull(),
                lit("Missing energy reading")
            ),

            when(
                col("energy_kwh") < 0,
                lit("Negative energy consumption")
            ),

            when(
                col("event_id").isNotNull() &
                (col("duplicate_rank") > 1),
                lit("Duplicate event ID")
            )
        )
    )

    # 8. Separate valid and rejected records
    valid_df = (
        df
        .filter(col("rejection_reason") == "")
        .drop("rejection_reason", "duplicate_rank")
        .withColumnRenamed(
            "parsed_timestamp",
            "event_time"
        )
    )

    rejected_df = (
        df
        .filter(col("rejection_reason") != "")
        .drop("duplicate_rank")
    )

    # 9. Calculate counts
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    print("\nDATA QUALITY SUMMARY")
    print("--------------------")
    print("Original Records:", original_count)
    print("Valid Records:", valid_count)
    print("Rejected Records:", rejected_count)

    # 10. Display valid records
    print("\nVALID RECORDS:")
    valid_df.show(10, truncate=False)

    # 11. Display rejected records
    print("\nREJECTED RECORDS:")
    rejected_df.select(
        "event_id",
        "device_id",
        "event_timestamp",
        "energy_kwh",
        "rejection_reason"
    ).show(20, truncate=False)

    # 12. Save valid records
    (
        valid_df.write
        .mode("overwrite")
        .parquet(VALID_PATH)
    )

    # 13. Save rejected records
    (
        rejected_df.write
        .mode("overwrite")
        .parquet(REJECTED_PATH)
    )

    # 14. Verify saved data
    saved_valid = spark.read.parquet(VALID_PATH)
    saved_rejected = spark.read.parquet(REJECTED_PATH)

    print("\nSAVED DATA VERIFICATION")
    print("-----------------------")
    print("Saved Valid Records:", saved_valid.count())
    print("Saved Rejected Records:", saved_rejected.count())

    print("\nSilver validation completed successfully!")

    spark.stop()


if __name__ == "__main__":
    main()
