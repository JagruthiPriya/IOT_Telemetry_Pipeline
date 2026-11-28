from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    window,
    sum as spark_sum,
    avg,
    max as spark_max,
    min as spark_min,
    count
)


# 1. Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

SILVER_PATH = str(
    BASE_DIR / "storage" / "silver" / "valid"
)

GOLD_PATH = str(
    BASE_DIR / "storage" / "gold" / "hourly_energy"
)


# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("IoT_Hourly_Energy_Aggregation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def main():

    print("\nStarting Hourly Energy Aggregation")

    # 3. Read validated Silver data
    df = spark.read.parquet(SILVER_PATH)

    print("\nSilver Records:", df.count())

    # 4. Group readings into hourly windows
    hourly_df = (
        df
        .groupBy(
            window(col("event_time"), "1 hour"),
            col("device_id")
        )
        .agg(
            spark_sum("energy_kwh").alias(
                "total_energy_kwh"
            ),

            avg("energy_kwh").alias(
                "average_energy_kwh"
            ),

            spark_max("energy_kwh").alias(
                "max_energy_kwh"
            ),

            spark_min("energy_kwh").alias(
                "min_energy_kwh"
            ),

            count("event_id").alias(
                "reading_count"
            )
        )
    )

    # 5. Extract window start and end
    hourly_df = (
        hourly_df
        .withColumn(
            "window_start",
            col("window.start")
        )
        .withColumn(
            "window_end",
            col("window.end")
        )
        .drop("window")
    )

    # 6. Arrange output columns
    hourly_df = hourly_df.select(
        "device_id",
        "window_start",
        "window_end",
        "total_energy_kwh",
        "average_energy_kwh",
        "max_energy_kwh",
        "min_energy_kwh",
        "reading_count"
    )

    # 7. Sort output
    hourly_df = hourly_df.orderBy(
        "window_start",
        "device_id"
    )

    # 8. Display hourly aggregation
    print("\nHOURLY ENERGY AGGREGATION")
    print("-------------------------")

    hourly_df.show(100, truncate=False)

    # 9. Save Gold data
    (
        hourly_df.write
        .mode("overwrite")
        .parquet(GOLD_PATH)
    )

    # 10. Verify saved Gold data
    saved_df = spark.read.parquet(GOLD_PATH)

    print("\nGOLD TABLE VERIFICATION")
    print("-----------------------")

    print("Total Hourly Rows:", saved_df.count())

    saved_df.show(100, truncate=False)

    # 11. Register SQL view
    saved_df.createOrReplaceTempView(
        "hourly_energy"
    )

    # 12. Example SQL query
    print("\nDEVICE-WISE TOTAL ENERGY")

    spark.sql("""
        SELECT
            device_id,
            ROUND(SUM(total_energy_kwh), 2)
                AS total_consumption_kwh
        FROM hourly_energy
        GROUP BY device_id
        ORDER BY device_id
    """).show()

    print("\nHourly aggregation completed successfully!")

    spark.stop()


if __name__ == "__main__":
    main()
