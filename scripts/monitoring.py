from pathlib import Path
import logging
from datetime import datetime

from pyspark.sql import SparkSession

# Project directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Output paths
BRONZE_PATH = BASE_DIR / "storage/bronze/telemetry"
SILVER_VALID_PATH = BASE_DIR / "storage/silver/valid"
SILVER_REJECTED_PATH = BASE_DIR / "storage/silver/rejected"
GOLD_PATH = BASE_DIR / "storage/gold/hourly_energy"
ANOMALY_PATH = BASE_DIR / "storage/anomalies/energy_anomalies"
CHECKPOINT_PATH = BASE_DIR / "storage/streaming_checkpoint"

LOG_PATH = BASE_DIR / "logs/pipeline_monitoring.log"

# Create logs directory
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH),
        logging.StreamHandler()
    ],
    force=True
)

logger = logging.getLogger("IoT_Pipeline_Monitoring")

# Create Spark session
spark = (
    SparkSession.builder
    .appName("IoT_Pipeline_Monitoring")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def check_dataset(name, path):

    logger.info("Checking %s", name)

    if not path.exists():
        logger.error("%s output is missing: %s", name, path)
        return None

    try:
        df = spark.read.parquet(str(path))
        record_count = df.count()

        logger.info(
            "%s check PASSED | Records: %s",
            name,
            record_count
        )

        return record_count

    except Exception:
        logger.exception("%s check FAILED", name)
        return None


def main():

    logger.info("=" * 50)
    logger.info("IoT TELEMETRY PIPELINE MONITORING STARTED")
    logger.info("=" * 50)

    # Check data layers
    bronze_count = check_dataset("BRONZE", BRONZE_PATH)
    silver_valid_count = check_dataset(
        "SILVER VALID",
        SILVER_VALID_PATH
    )
    silver_rejected_count = check_dataset(
        "SILVER REJECTED",
        SILVER_REJECTED_PATH
    )
    gold_count = check_dataset("GOLD HOURLY", GOLD_PATH)
    anomaly_count = check_dataset("ANOMALIES", ANOMALY_PATH)

    # Check streaming checkpoint
    if CHECKPOINT_PATH.exists():
        logger.info("STREAMING CHECKPOINT check PASSED")
    else:
        logger.warning("STREAMING CHECKPOINT is missing")

    # Pipeline summary
    logger.info("=" * 50)
    logger.info("PIPELINE MONITORING SUMMARY")
    logger.info("Bronze records: %s", bronze_count)
    logger.info("Silver valid records: %s", silver_valid_count)
    logger.info("Silver rejected records: %s", silver_rejected_count)
    logger.info("Gold hourly records: %s", gold_count)
    logger.info("Detected anomalies: %s", anomaly_count)

    # Basic quality checks
    if (
        bronze_count is not None
        and silver_valid_count is not None
        and silver_rejected_count is not None
    ):
        if bronze_count == silver_valid_count + silver_rejected_count:
            logger.info("DATA QUALITY COUNT CHECK: PASSED")
        else:
            logger.warning("DATA QUALITY COUNT CHECK: FAILED")

    if anomaly_count is not None:
        logger.info(
            "ANOMALY MONITORING: %s anomalies detected",
            anomaly_count
        )

    logger.info("Monitoring completed.")
    logger.info("Log file: %s", LOG_PATH)

    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("Pipeline monitoring failed")
        raise
