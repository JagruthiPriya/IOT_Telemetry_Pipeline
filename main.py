from pathlib import Path
import subprocess
import sys

BASE_DIR = Path(__file__).resolve().parent


def run_step(description, command):
    print("\n" + "=" * 60, flush=True)
    print(f"STARTING: {description}", flush=True)
    print("=" * 60, flush=True)

    subprocess.run(
        command,
        cwd=BASE_DIR,
        check=True
    )

    print(f"COMPLETED: {description}", flush=True)


def main():

    steps = [
        (
            "Generate telemetry",
            [sys.executable, "scripts/telemetry_generator.py"]
        ),
        (
            "Bronze ingestion",
            [sys.executable, "scripts/ingest_bronze.py"]
        ),
        (
            "Silver validation",
            [sys.executable, "scripts/validate_silver.py"]
        ),
        (
            "Late event processing test",
            [sys.executable, "scripts/late_event_test.py"]
        ),
        (
            "Hourly Gold aggregation",
            [sys.executable, "scripts/hourly_aggregation.py"]
        ),
        (
            "Anomaly detection",
            [sys.executable, "scripts/anomaly_detection.py"]
        ),
        (
            "Pipeline monitoring",
            [sys.executable, "scripts/monitoring.py"]
        ),
        (
            "Automated testing",
            [
                sys.executable,
                "-m",
                "pytest",
                "tests/test_pipeline.py",
                "-v"
            ]
        )
    ]

    print("\nIoT TELEMETRY PIPELINE STARTED", flush=True)

    for description, command in steps:
        run_step(description, command)

    print("\n" + "=" * 60)
    print("ALL PIPELINE STAGES COMPLETED SUCCESSFULLY!")
    print("=" * 60)


if __name__ == "__main__":
    main()
