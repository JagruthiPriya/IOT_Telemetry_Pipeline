from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    lit,
    round as spark_round,
    current_timestamp
)

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

SILVER_PATH = str(
    BASE_DIR / "storage" / "silver" / "valid"
)

ANOMALY_PATH = str(
    BASE_DIR / "storage" / "anomalies" / "energy_anomalies"
)

REPORT_PATH = str(
    BASE_DIR / "output" / "anomaly_report"
)

# Energy threshold
ENERGY_THRESHOLD = 10.0
CRITICAL_THRESHOLD = 12.0

# Create Spark session
spark = (
    SparkSession.builder
    .appName("IoT_Anomaly_Detection")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def main():

    print("\nStarting IoT Anomaly Detection")

    # Step 1: Read Silver data
    df = spark.read.parquet(SILVER_PATH)

    print("\nTotal Silver Records:", df.count())

    # Step 2: Identify abnormal energy readings
    anomaly_df = df.filter(
        col("energy_kwh") > ENERGY_THRESHOLD
    )

    # Step 3: Assign severity
    anomaly_df = (
        anomaly_df
        .withColumn(
            "severity",
            when(
                col("energy_kwh") >= CRITICAL_THRESHOLD,
                lit("CRITICAL")
            ).otherwise(lit("HIGH"))
        )
        .withColumn(
            "anomaly_reason",
            lit("Energy consumption exceeded threshold")
        )
        .withColumn(
            "detected_at",
            current_timestamp()
        )
        .withColumn(
            "energy_kwh",
            spark_round(col("energy_kwh"), 2)
        )
    )

    # Step 4: Select report columns
    anomaly_df = anomaly_df.select(
        "event_id",
        "device_id",
        "building_id",
        "event_time",
        "energy_kwh",
        "severity",
        "anomaly_reason",
        "detected_at"
    )

    # Step 5: Display anomalies
    print("\nDETECTED ENERGY ANOMALIES")
    print("-------------------------")

    anomaly_df.show(
        100,
        truncate=False
    )

    anomaly_count = anomaly_df.count()

    print("\nTotal Anomalies Detected:", anomaly_count)

    # Step 6: Save anomaly records as Parquet
    (
        anomaly_df.write
        .mode("overwrite")
        .parquet(ANOMALY_PATH)
    )

    print("\nAnomaly Parquet data saved successfully.")

    # Step 7: Save a CSV report
    (
        anomaly_df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(REPORT_PATH)
    )

    print("Anomaly CSV report saved successfully.")

    # Step 8: Verify saved data
    saved_df = spark.read.parquet(ANOMALY_PATH)

    print("\nANOMALY REPORT VERIFICATION")
    print("---------------------------")
    print("Saved Anomaly Records:", saved_df.count())

    saved_df.groupBy("severity").count().show()

    print("\nAnomaly detection completed successfully!")

    spark.stop()


if __name__ == "__main__":
    main()
