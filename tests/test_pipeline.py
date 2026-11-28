from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_PATH = BASE_DIR / "storage/bronze/telemetry"
SILVER_VALID_PATH = BASE_DIR / "storage/silver/valid"
SILVER_REJECTED_PATH = BASE_DIR / "storage/silver/rejected"
GOLD_PATH = BASE_DIR / "storage/gold/hourly_energy"
ANOMALY_PATH = BASE_DIR / "storage/anomalies/energy_anomalies"

spark = (
    SparkSession.builder
    .appName("IoT_Pipeline_Tests")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def test_bronze_record_count():
    df = spark.read.parquet(str(BRONZE_PATH))

    assert df.count() == 54


def test_silver_valid_record_count():
    df = spark.read.parquet(str(SILVER_VALID_PATH))

    assert df.count() == 49


def test_silver_rejected_record_count():
    df = spark.read.parquet(str(SILVER_REJECTED_PATH))

    assert df.count() == 5


def test_no_duplicate_event_ids_in_silver():
    df = spark.read.parquet(str(SILVER_VALID_PATH))

    duplicate_count = (
        df.groupBy("event_id")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    assert duplicate_count == 0


def test_no_negative_energy_in_silver():
    df = spark.read.parquet(str(SILVER_VALID_PATH))

    negative_count = df.filter(
        col("energy_kwh") < 0
    ).count()

    assert negative_count == 0


def test_gold_hourly_record_count():
    df = spark.read.parquet(str(GOLD_PATH))

    assert df.count() == 8


def test_gold_has_required_columns():
    df = spark.read.parquet(str(GOLD_PATH))

    required_columns = {
        "device_id",
        "window_start",
        "window_end",
        "total_energy_kwh",
        "average_energy_kwh",
        "max_energy_kwh",
        "min_energy_kwh",
        "reading_count"
    }

    assert required_columns.issubset(set(df.columns))


def test_anomaly_detection():
    df = spark.read.parquet(str(ANOMALY_PATH))

    assert df.count() == 1

    anomaly = df.first()

    assert anomaly["device_id"] == "DEV003"
    assert anomaly["energy_kwh"] == 15.0
    assert anomaly["severity"] == "CRITICAL"


def test_anomaly_threshold():
    df = spark.read.parquet(str(ANOMALY_PATH))

    invalid_anomalies = df.filter(
        col("energy_kwh") <= 10.0
    ).count()

    assert invalid_anomalies == 0


def test_bronze_to_silver_record_reconciliation():
    bronze_count = spark.read.parquet(
        str(BRONZE_PATH)
    ).count()

    valid_count = spark.read.parquet(
        str(SILVER_VALID_PATH)
    ).count()

    rejected_count = spark.read.parquet(
        str(SILVER_REJECTED_PATH)
    ).count()

    assert bronze_count == valid_count + rejected_count
