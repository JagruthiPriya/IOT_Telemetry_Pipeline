# IoT Telemetry Processing Pipeline

## 1. Project Overview

This project implements an IoT telemetry data processing pipeline for a smart building environment.

Smart building devices generate energy consumption readings at regular intervals. The pipeline ingests telemetry data, validates records, handles duplicate and late-arriving events, calculates hourly energy consumption, detects abnormal energy usage, and produces monitoring reports.

The project uses Python and Apache PySpark to implement a Medallion-style data architecture.

## 2. Business Problem

Smart buildings generate large volumes of telemetry data. Manually monitoring every device is difficult.

The business needs a solution that can:

- Collect telemetry from multiple devices.
- Validate device IDs and timestamps.
- Remove duplicate and invalid records.
- Handle out-of-order and late-arriving events.
- Calculate hourly energy consumption.
- Detect abnormal energy usage.
- Generate reports for analysts.
- Monitor pipeline execution and data quality.

## 3. Architecture

```text
IoT Devices
    |
    v
Telemetry Generator
    |
    v
Raw JSONL Data
    |
    v
Bronze Layer
    |
    v
Silver Layer
    |
    +---- Valid Records
    |
    +---- Rejected Records
    |
    v
Gold Layer
    |
    v
Hourly Energy Aggregation
    |
    +---- Anomaly Detection
    |
    +---- Monitoring and Logging
    |
    v
Reports and Analytics
```

Late-arriving event handling is tested separately using Spark Structured Streaming and event-time watermarks.

## 4. Technologies Used

- Python
- Apache PySpark
- Apache Spark Structured Streaming
- JSON / JSONL
- Parquet
- CSV
- Pytest
- Linux / WSL Ubuntu
- Visual Studio Code

## 5. Medallion Architecture

### Bronze Layer

Stores the ingested telemetry records in Parquet format.

Includes:
- Raw device readings.
- Event IDs.
- Device IDs.
- Event timestamps.
- Energy consumption.
- Ingestion timestamps.
- Source file information.

### Silver Layer

Cleans and validates telemetry records.

Validation includes:
- Missing event IDs.
- Missing device IDs.
- Unregistered devices.
- Invalid timestamps.
- Missing energy values.
- Negative energy values.
- Duplicate event IDs.

Valid and rejected records are stored separately.

### Gold Layer

Contains hourly energy consumption aggregates.

Metrics include:
- Total energy consumption.
- Average energy consumption.
- Maximum energy consumption.
- Minimum energy consumption.
- Number of readings.

## 6. Late Event Handling

Spark Structured Streaming is used to demonstrate event-time processing.

A 10-minute watermark is configured to manage late-arriving events.

The test confirms that an event arriving beyond the watermark is dropped.

## 7. Anomaly Detection

A threshold-based anomaly detection rule identifies energy readings above 10 kWh.

Severity:
- HIGH: Above 10 kWh.
- CRITICAL: 12 kWh or above.

Detected anomalies are stored in Parquet and CSV formats.

## 8. Monitoring and Logging

The monitoring script checks:

- Bronze record count.
- Silver valid record count.
- Silver rejected record count.
- Gold hourly record count.
- Anomaly record count.
- Streaming checkpoint directory.
- Bronze-to-Silver record reconciliation.

Execution details are stored in `logs/pipeline_monitoring.log`.

## 9. Project Results

| Metric | Result |
|---|---:|
| Bronze records | 54 |
| Silver valid records | 49 |
| Silver rejected records | 5 |
| Gold hourly records | 8 |
| Detected anomalies | 1 |
| Automated tests passed | 10 |

The detected abnormal reading:

- Device: DEV003
- Energy consumption: 15.0 kWh
- Severity: CRITICAL

## 10. Running the Project

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Generate sample telemetry:

```bash
python scripts/telemetry_generator.py
```

Run Bronze ingestion:

```bash
python scripts/ingest_bronze.py
```

Run Silver validation:

```bash
python scripts/validate_silver.py
```

Run late-event testing:

```bash
python scripts/late_event_test.py
```

Run hourly aggregation:

```bash
python scripts/hourly_aggregation.py
```

Run anomaly detection:

```bash
python scripts/anomaly_detection.py
```

Run monitoring:

```bash
python scripts/monitoring.py
```

Run automated tests:

```bash
python -m pytest tests/test_pipeline.py -v
```


### Run the complete pipeline

Instead of executing each script separately, run the entire pipeline using:

```bash
python main.py
```

This executes telemetry generation, Bronze ingestion, Silver validation, late-event testing, Gold aggregation, anomaly detection, monitoring, and automated tests in sequence.


## 11. Testing

The project contains 10 automated tests using Pytest.

All 10 tests passed during the recorded validation run.

Test results are saved in:

`output/test_results.txt`

## 12. Future Enhancements

- Integrate real IoT devices using MQTT.
- Ingest streaming telemetry using Kafka.
- Store processed data in cloud storage.
- Orchestrate scheduled processing using Apache Airflow.
- Implement device-specific anomaly thresholds.
- Build a dashboard using Power BI or Grafana.
- Add automated alerts for critical energy consumption.

## 13. Conclusion

This project demonstrates an end-to-end IoT telemetry processing workflow using Python and PySpark.

It covers data ingestion, data quality validation, Medallion architecture, event-time processing, hourly aggregation, anomaly detection, monitoring, and automated testing.