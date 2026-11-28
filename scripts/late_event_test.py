import json
import shutil
from datetime import timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    window,
    sum as spark_sum,
    max as spark_max
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType
)


# 1. Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

SILVER_PATH = BASE_DIR / "storage" / "silver" / "valid"
LATE_FILE = BASE_DIR / "data" / "input" / "late_event_test.jsonl"

STREAM_INPUT = BASE_DIR / "data" / "streaming_input"
CHECKPOINT_PATH = BASE_DIR / "storage" / "streaming_checkpoint"


# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("IoT_Late_Event_Processing")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Define streaming schema
schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("energy_kwh", DoubleType(), True),
    StructField("building_id", StringType(), True)
])


def write_json_file(filename, records):
    """Write a JSON Lines file atomically."""

    temp_path = STREAM_INPUT / (filename + ".tmp")
    final_path = STREAM_INPUT / filename

    with open(temp_path, "w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")

    temp_path.replace(final_path)


def show_progress(query, stage):
    """Display streaming progress and watermark metrics."""

    progress = query.lastProgress

    print(f"\n--- {stage} ---")

    if progress is None:
        print("No streaming progress available yet.")
        return

    print("Input records:", progress.get("numInputRows"))

    event_time = progress.get("eventTime", {})
    print("Watermark:", event_time.get("watermark"))

    for operator in progress.get("stateOperators", []):
        print(
            "Rows dropped by watermark:",
            operator.get("numRowsDroppedByWatermark", 0)
        )


def main():

    print("\nStarting IoT Late Event Test")

    # 4. Reset test folders for a fresh demonstration
    for folder in [STREAM_INPUT, CHECKPOINT_PATH]:
        if folder.exists():
            shutil.rmtree(folder)

        folder.mkdir(parents=True, exist_ok=True)

    # 5. Read valid Silver records
    silver_df = spark.read.parquet(str(SILVER_PATH))

    base_df = silver_df.select(
        "event_id",
        "device_id",
        "event_time",
        "energy_kwh",
        "building_id"
    )

    # Find the latest event timestamp
    max_event_time = (
        base_df
        .select(spark_max("event_time").alias("latest"))
        .first()["latest"]
    )

    print("Latest Silver event time:", max_event_time)

    # 6. Prepare initial streaming file
    base_records = [
        json.loads(record)
        for record in base_df.toJSON().collect()
    ]

    write_json_file("batch_01_base.json", base_records)

    # 7. Start Spark Structured Streaming
    stream_df = (
        spark.readStream
        .schema(schema)
        .option("maxFilesPerTrigger", 1)
        .json(str(STREAM_INPUT))
    )

    # 8. Apply event-time watermark
    watermarked_df = stream_df.withWatermark(
        "event_time",
        "10 minutes"
    )

    # 9. Aggregate energy by device and hour
    hourly_df = (
        watermarked_df
        .groupBy(
            window(col("event_time"), "1 hour"),
            col("device_id")
        )
        .agg(
            spark_sum("energy_kwh").alias("hourly_energy_kwh")
        )
    )

    # 10. Start streaming query
    query = (
        hourly_df.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", str(CHECKPOINT_PATH))
        .trigger(processingTime="2 seconds")
        .start()
    )

    try:

        # Process initial records
        query.processAllAvailable()
        show_progress(query, "INITIAL BATCH")

        # 11. Add a future event to advance event time
        future_time_1 = max_event_time + timedelta(hours=2)

        progress_1 = [{
            "event_id": "EVT_PROGRESS_001",
            "device_id": "DEV001",
            "event_time": future_time_1.isoformat(),
            "energy_kwh": 0.1,
            "building_id": "BLD001"
        }]

        write_json_file("batch_02_progress.json", progress_1)

        query.processAllAvailable()
        show_progress(query, "FIRST PROGRESS BATCH")

        # 12. Add another future event
        future_time_2 = future_time_1 + timedelta(minutes=1)

        progress_2 = [{
            "event_id": "EVT_PROGRESS_002",
            "device_id": "DEV001",
            "event_time": future_time_2.isoformat(),
            "energy_kwh": 0.1,
            "building_id": "BLD001"
        }]

        write_json_file("batch_03_progress.json", progress_2)

        query.processAllAvailable()
        show_progress(query, "SECOND PROGRESS BATCH")

        # 13. Introduce the old late-arriving event
        with open(LATE_FILE, "r", encoding="utf-8") as file:
            late_record = json.loads(file.readline())

        late_record["event_time"] = late_record.pop(
            "event_timestamp"
        )

        write_json_file("batch_04_late.json", [late_record])

        query.processAllAvailable()
        show_progress(query, "LATE EVENT BATCH")

        print("\nLate event test completed.")

    finally:

        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
