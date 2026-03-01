# Real-Time Fraud Detection Streaming Platform

## Overview

This project implements an end-to-end **event-driven real-time fraud detection platform**.
Financial transactions are generated, streamed through Kafka, analyzed by a stateful fraud detection service, persisted into an Operational Data Store (ODS), and periodically snapshotted by Airflow for reporting.

The system demonstrates how a modern data platform processes streaming data and combines **stream processing + batch orchestration + monitoring** in a single architecture.

---

## Architecture

```
Transaction Producer
        ↓
Kafka (tx.transactions topic)
        ↓
Fraud Detector (stateful consumer)
        ↓
Kafka (tx.fraud_scores topic)
        ↓
Sink Service
        ↓
PostgreSQL (ODS)
        ↓
Airflow DAG (scheduled snapshots)
        ↓
Analytics / Reporting
```

---

## Tech Stack

| Layer               | Technology                                      |
| ------------------- | ----------------------------------------------- |
| Event Streaming     | Apache Kafka                                    |
| Schema Management   | Confluent Schema Registry (Avro)                |
| Stream Processing   | Python Async Consumer (stateful sliding window) |
| API Framework       | FastAPI                                         |
| Data Storage        | PostgreSQL (Operational Data Store)             |
| Batch Orchestration | Apache Airflow                                  |
| Monitoring          | Prometheus + Grafana                            |
| Containerization    | Docker & Docker Compose                         |

---

## Features

### Real-Time Streaming

* Continuous transaction generation
* Kafka-based event streaming
* Avro serialization with schema registry

### Stateful Fraud Detection

* Sliding time window analysis
* Per-user behavior tracking
* Risk score calculation
* Rule-based anomaly detection

Detection rules include:

* High transaction amount
* Rapid transaction velocity
* Unusual spending pattern
* High total spending in short window
* Micro-transactions (card testing behavior)

### Reliability

* Dead Letter Queue (DLQ) for failed messages
* Consumer offset management
* Backpressure handling
* Idempotent processing

### Observability

* Prometheus metrics
* Grafana dashboards
* Health endpoints
* Consumer status monitoring

### Data Platform Integration

* ODS (Operational Data Store) persistence
* Scheduled Airflow snapshots
* Batch + streaming hybrid architecture

---

## Topics

| Topic             | Description                     |
| ----------------- | ------------------------------- |
| `tx.transactions` | Raw incoming transaction events |
| `tx.fraud_scores` | Fraud detection results         |
| `tx.dlq`          | Failed/invalid messages         |

---

## Project Structure

```
fraud-streaming-platform/
│
├── services/
│   ├── transaction-producer/
│   ├── fraud-detector/
│   ├── sink-service/
│   └── dlq-handler/
│
├── airflow/
│   └── dags/
│
├── schemas/
│   ├── transaction.avsc
│   └── fraud_score.avsc
│
├── prometheus/
├── grafana/
├── ods/
└── docker-compose.yml
```

---

## How Fraud Detection Works

The fraud detector keeps a **per-user sliding window** of recent transactions (60 seconds).

For each new transaction it calculates:

* number of transactions in window
* total amount spent
* average transaction size
* abnormal behavior patterns

A risk score between **0–100** is produced and written to `tx.fraud_scores`.

---

## Running the Project

### Requirements

* Docker Desktop (with WSL2 enabled)
* At least 8GB RAM recommended

### Start the platform

```
docker compose up -d --build
```

First startup takes a few minutes because Kafka and Schema Registry initialize.

---

## Access Interfaces

| Service          | URL                         |
| ---------------- | --------------------------- |
| Kafka UI         | http://localhost:8085       |
| Airflow          | http://localhost:8080       |
| Grafana          | http://localhost:3000       |
| Prometheus       | http://localhost:9090       |
| Sink Service API | http://localhost:8003/stats |

Airflow login:

```
username: admin
password: admin
```

Grafana login:

```
admin / admin
```

---

## Monitoring

The platform exposes Prometheus metrics:

* processed messages
* processing latency
* consumer health
* queue sizes
* fraud distribution

Grafana dashboards visualize system behavior in real time.

---

## Airflow DAG

`fraud_stats_to_ods_hourly`

This DAG:

1. Reads fraud statistics from the sink-service
2. Writes periodic snapshots into PostgreSQL ODS
3. Creates historical fraud activity tracking

Schedule: every 5 minutes.

---

## Example Fraud Score Event

```
{
  "transaction_id": "e12b-4c90",
  "user_id": "user_42",
  "amount": 2450.00,
  "risk_score": 72.5,
  "reason": "high_amount, high_velocity",
  "window_tx_count": 6,
  "window_total_amount": 6840.20
}
```

---

## What This Project Demonstrates

This project shows practical implementation of:

* Event-driven architecture
* Real-time data pipelines
* Stateful stream processing
* Operational Data Store pattern
* DLQ pattern
* Monitoring & observability
* Hybrid Lambda-style data platform

---

## Future Improvements

* Flink-based stream processing
* Machine learning fraud model
* Feature store integration
* Data warehouse layer
* Alerting system

---

## Author

Data Engineering / Streaming Systems Project
Built for learning and portfolio demonstration.
