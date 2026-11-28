import json
import random
from datetime import datetime, timedelta
from pathlib import Path

# Project directory
BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_DIR = BASE_DIR / "data" / "input"
INPUT_DIR.mkdir(parents=True, exist_ok=True)

# Fixed random seed so that test data is reproducible
random.seed(42)

# Sample smart building devices
DEVICES = [
    "DEV001",
    "DEV002",
    "DEV003",
    "DEV004"
]

BUILDING_ID = "BLD001"


def generate_normal_readings():
    """Generate normal telemetry readings from smart devices."""

    records = []

    # Generate readings for two hours
    start_time = datetime.now().replace(
        minute=0, second=0, microsecond=0
    ) - timedelta(hours=2)

    event_number = 1

    for minute in range(0, 120, 10):

        for device in DEVICES:

            timestamp = start_time + timedelta(minutes=minute)

            energy = round(random.uniform(0.5, 4.0), 2)

            record = {
                "event_id": f"EVT{event_number:04d}",
                "device_id": device,
                "event_timestamp": timestamp.isoformat(),
                "energy_kwh": energy,
                "building_id": BUILDING_ID
            }

            records.append(record)
            event_number += 1

    return records


def add_test_records(records):
    """Add abnormal and invalid records for pipeline testing."""

    # 1. Abnormally high consumption
    records.append({
        "event_id": "EVT_ANOMALY",
        "device_id": "DEV003",
        "event_timestamp": records[-1]["event_timestamp"],
        "energy_kwh": 15.0,
        "building_id": BUILDING_ID
    })

    # 2. Invalid device ID
    records.append({
        "event_id": "EVT_INVALID_DEVICE",
        "device_id": "UNKNOWN_DEVICE",
        "event_timestamp": records[-1]["event_timestamp"],
        "energy_kwh": 2.5,
        "building_id": BUILDING_ID
    })

    # 3. Invalid timestamp
    records.append({
        "event_id": "EVT_INVALID_TIME",
        "device_id": "DEV001",
        "event_timestamp": "INVALID_TIMESTAMP",
        "energy_kwh": 2.0,
        "building_id": BUILDING_ID
    })

    # 4. Negative energy consumption
    records.append({
        "event_id": "EVT_NEGATIVE",
        "device_id": "DEV002",
        "event_timestamp": records[-1]["event_timestamp"],
        "energy_kwh": -5.0,
        "building_id": BUILDING_ID
    })

    # 5. Missing device ID
    records.append({
        "event_id": "EVT_MISSING_DEVICE",
        "device_id": None,
        "event_timestamp": records[-1]["event_timestamp"],
        "energy_kwh": 1.5,
        "building_id": BUILDING_ID
    })

    # 6. Duplicate event ID
    duplicate = records[0].copy()
    records.append(duplicate)

    return records


def generate_late_event():
    """Generate a reading that arrives significantly late."""

    start_time = datetime.now().replace(
        minute=0, second=0, microsecond=0
    ) - timedelta(hours=2)

    late_timestamp = start_time + timedelta(minutes=5)

    late_record = {
        "event_id": "EVT_LATE_001",
        "device_id": "DEV001",
        "event_timestamp": late_timestamp.isoformat(),
        "energy_kwh": 3.5,
        "building_id": BUILDING_ID
    }

    return late_record


def save_jsonl(filename, records):
    """Save records in JSON Lines format."""

    filepath = INPUT_DIR / filename

    with open(filepath, "w", encoding="utf-8") as file:

        for record in records:
            file.write(json.dumps(record) + "\n")

    print(f"File created: {filepath}")
    print(f"Total records: {len(records)}")


def main():

    print("Starting IoT Telemetry Generator")

    # Generate normal data
    records = generate_normal_readings()

    # Add invalid and abnormal records
    records = add_test_records(records)

    # Shuffle records to simulate out-of-order arrival
    random.shuffle(records)

    # Save main telemetry dataset
    save_jsonl("telemetry_sample.jsonl", records)

    # Generate a separate late-arriving event
    late_event = generate_late_event()

    save_jsonl("late_event_test.jsonl", [late_event])

    print("\nTelemetry generation completed!")


if __name__ == "__main__":
    main()