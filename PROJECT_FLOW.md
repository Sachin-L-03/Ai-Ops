# AIOps Project Flow (End-to-End)

This document describes the full data flow of the AIOps platform from telemetry and logs ingestion to anomaly detection and root-cause analysis, including the major components and their responsibilities.

## 1) Data Sources

The platform ingests operational signals from multiple sources.

- System telemetry (CPU, memory, disk, network)
- Application logs (info, warning, error, critical)
- Optional custom metrics or business KPIs

Each data source is time-stamped and tagged with a machine or host identifier.

## 2) Ingestion and Stream Storage (Redis)

All real-time signals are pushed into Redis streams to support low-latency processing and fan-out.

Main streams:

- aiops:features
  - Feature telemetry samples
  - Example fields: machine_id, timestamp, cpu_percent, memory_percent, network_bytes_sent

- aiops:logs
  - Log events and log intelligence signals
  - Example fields: machine_id, timestamp, level, message

- aiops:anomalies
  - Anomaly events produced by the anomaly detector
  - Example fields: machine_id, timestamp, anomaly_type, anomaly_score, affected_metrics

- aiops:rca
  - Root-cause analysis output produced by the RCA service

Redis consumer groups are used so multiple workers can process data concurrently.

## 3) Feature Engineering and Monitoring (Features Service)

The features component aggregates raw system metrics into normalized feature vectors that can be used for anomaly detection and trend analysis.

Typical steps:

- Collect raw metrics at a fixed cadence
- Normalize or scale values
- Compute short-window statistics (min, max, avg, latest)
- Publish to aiops:features

This stream serves as a contextual source for the anomaly service and RCA service.

## 4) Log Collection and Intelligence (Logs Stream)

Log events are continuously ingested into aiops:logs. The RCA service later aggregates these logs over a short window (last 5 to 10 minutes) to detect signals like:

- Failed login attempts
- Error spikes
- Warning surges
- Critical events

## 5) Anomaly Detection (Anomaly Service)

The anomaly detection service consumes aiops:features and produces anomaly events.

Core responsibilities:

- Load trained models or rule-based detectors
- Evaluate incoming features in real time
- Detect significant deviations (spikes, drops, drift)
- Publish anomaly events to aiops:anomalies

An anomaly event includes metadata so downstream services can enrich it.

## 6) Context Enrichment (RCA Service)

The RCA service continuously consumes aiops:anomalies using Redis consumer groups. For each anomaly, it gathers contextual telemetry before reasoning.

Context windows used:

- Feature trends (last 30 minutes from aiops:features)
- Log intelligence (last 5 to 10 minutes from aiops:logs)
- Anomaly history (last 1 hour and last 24 hours for the same machine)

This context is summarized into compact signals that are safe and useful for AI reasoning.

## 7) AI Root Cause Analysis (Gemini)

The RCA service constructs a structured prompt that instructs the model to act as a senior Site Reliability Engineer. The model is required to return strict JSON only.

Expected output fields:

- probable_root_cause (string)
- affected_components (list of strings from: cpu, memory, network, application, security, disk)
- severity (integer 1 to 10)
- confidence (float 0 to 1)
- immediate_actions (list of actionable steps)
- escalate_to_human (boolean)

The service validates and sanitizes the response before publishing.

## 8) Validation and Publishing (RCA Output)

Before writing results to aiops:rca, the service performs strict validation:

- JSON parsing safety
- Field existence checks
- Value range enforcement
- Default values for missing fields
- Graceful handling of malformed responses

Published output includes:

- Original anomaly metadata
- Enriched RCA output
- Processing timestamp
- Model identifier

## 9) Downstream Consumption

Consumers can subscribe to aiops:rca for:

- Dashboards and alerting
- Incident creation workflows
- Ticketing and escalation
- Automated remediation

The stream-based architecture makes it easy to add new consumers without changing the pipeline.

## 10) Fault Tolerance and Production Behavior

Key production behaviors:

- Redis consumer groups ensure reliable processing and retries
- Gemini API failures use retry and backoff policies
- Unprocessable messages are not acknowledged and can be retried
- Logging and metrics support diagnosis and auditing

## 11) End-to-End Summary (Short Form)

1. Metrics and logs are ingested and stored in Redis streams.
2. Feature vectors are built and published to aiops:features.
3. Anomaly detection runs on features and writes to aiops:anomalies.
4. RCA service consumes anomalies, pulls context from features and logs.
5. Gemini generates structured RCA JSON.
6. RCA results are validated and published to aiops:rca.
7. Downstream systems consume RCA outputs for action and reporting.

## 12) Key Streams and Producers

- aiops:features
  - Producer: feature service
  - Consumers: anomaly service, RCA service

- aiops:logs
  - Producer: log collector
  - Consumers: RCA service

- aiops:anomalies
  - Producer: anomaly service
  - Consumers: RCA service

- aiops:rca
  - Producer: RCA service
  - Consumers: dashboards, alerts, ticketing

## 13) Configuration and Extensions

Core configuration settings control:

- Redis host and port
- Stream names
- Consumer group settings
- AI model and API key
- Context windows and retry policy

The architecture supports extension by adding new streams (for traces, security events, or business KPIs) without breaking existing services.
