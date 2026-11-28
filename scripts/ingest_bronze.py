from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)


# 1. Define project paths
BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_PATH = str(BASE_DIR / "data" / "input" / "telemetry_sample.jsonl")
BRONZE_PATH = str(BASE_DIR / "storage" / "bronze" / "telemetry")


# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("IoT_Telemetry_Bronze_Ingestion")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Define input schema
schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("energy_kwh", DoubleType(), True),
    StructField("building_id", StringType(), True)
])


def main():

    print("\nStarting Bronze Ingestion")

    # 4. Read incoming JSONL data
    df = (
        spark.read
        .schema(schema)
        .json(INPUT_PATH)
    )

    print("\nInput Schema:")
    df.printSchema()

    # 5. Add ingestion metadata
    bronze_df = (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
    )

    # 6. Display input records
    print("\nSample Bronze Records:")
    bronze_df.show(10, truncate=False)

    # 7. Count records
    total_records = bronze_df.count()

    print("\nTotal Bronze Records:", total_records)

    # 8. Save records in Parquet format
    (
        bronze_df.write
        .mode("overwrite")
        .parquet(BRONZE_PATH)
    )

    print("\nBronze data successfully saved!")
    print("Bronze location:", BRONZE_PATH)

    # 9. Read back Bronze data for verification
    saved_df = spark.read.parquet(BRONZE_PATH)

    print("\nSaved Bronze Record Count:", saved_df.count())

    print("\nBronze Data Verification:")
    saved_df.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
