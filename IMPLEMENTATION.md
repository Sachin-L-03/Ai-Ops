# AIOps Platform — Implementation & Workflow Guide

> Last updated: February 22, 2026  
> Status: All pipeline services running. Gemini API key needs replacement (see [Known Issues](#known-issues)).

---

## Table of Contents

1. [What This Project Is](#1-what-this-project-is)
2. [High-Level Architecture](#2-high-level-architecture)
3. [Components Implemented](#3-components-implemented)
4. [Redis Streams (Message Bus)](#4-redis-streams-message-bus)
5. [End-to-End Data Flow](#5-end-to-end-data-flow)
6. [Attack Simulation & Testing](#6-attack-simulation--testing)
7. [Directory Structure](#7-directory-structure)
8. [How to Start the Full Pipeline](#8-how-to-start-the-full-pipeline)
9. [Known Issues](#known-issues)

---

## 1. What This Project Is

An **AIOps (AI for IT Operations) platform** that monitors a Windows machine in real-time, detects anomalies in system behaviour, performs AI-powered root cause analysis using Google Gemini, and flags security threats — all in a fully stream-based, microservice architecture.

Core capabilities:
- Live collection of CPU, memory, disk, network and Windows Event Log telemetry
- Real-time feature engineering and ML-based anomaly detection (Isolation Forest)
- Rule-based network threat detection (port scans, brute force, sensitive port access)
- AI root cause analysis using Google Gemini LLM
- Port hardening/security advisor for exposed services
- Attack simulation tooling for demo and testing

---

## 2. High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         WINDOWS MACHINE                             │
│                                                                     │
│  ┌───────────────────────────────────┐                              │
│  │           AIOps Agent             │                              │
│  │  • psutil metrics (CPU/mem/disk)  │                              │
│  │  • Windows Event Log collector    │                              │
│  │  • Network security collector     │──────────────────────────┐  │
│  │  • SQLite buffer (fault-tolerant) │  HTTP POST               │  │
│  │  • Multi-threaded, 15s cadence    │  /api/v1/ingest/*        │  │
│  └───────────────────────────────────┘                          │  │
└─────────────────────────────────────────────────────────────────│──┘
                                                                   │
                                              ┌────────────────────▼──┐
                                              │    Backend Service     │
                                              │    (FastAPI :8000)     │
                                              │  • API key auth        │
                                              │  • Pydantic validation │
                                              │  • Server timestamps   │
                                              └─────────┬─────────────┘
                                                        │ xadd
                    ┌───────────────────────────────────▼───────────────────────────┐
                    │                     Redis Streams (Message Bus)                │
                    │                                                                │
                    │  aiops:metrics  ──► aiops:features ──► aiops:anomalies        │
                    │  aiops:logs     ──►                                ▼           │
                    │  aiops:network  ──►                        aiops:rca           │
                    │                                                                │
                    │  aiops:network  ──► aiops:security_findings (security advisor) │
                    └────────────────────────────────────────────────────────────────┘
                              │              │                   │
              ┌───────────────▼──┐   ┌──────▼──────┐  ┌────────▼──────────┐
              │ Feature Service  │   │ Anomaly Svc │  │   Security Advisor │
              │  (consumer group)│   │  Isolation  │  │  (port hardening)  │
              │  • Rolling stats │   │  Forest     │  │  • exposed ports   │
              │  • Rate of change│   │  per machine│  │  • vuln services   │
              │  • Log counters  │   │  • explain  │  └────────────────────┘
              └──────────────────┘   └──────┬──────┘
                                            │
                                   ┌────────▼──────────┐
                                   │    RCA Service     │
                                   │  • Context gather  │
                                   │  • Gemini LLM call │
                                   │  • JSON validation │
                                   │  • Publish result  │
                                   └────────────────────┘
```

---

## 3. Components Implemented

### 3.1 Agent (`agent/`)

**File:** `agent/agent.py` (1094 lines)  
**File:** `agent/network_collector.py` (271 lines)

The Windows monitoring agent. Runs as a multi-threaded daemon and sends all telemetry to the backend over HTTP.

| Sub-component | What it does |
|---|---|
| MetricsCollector thread | Collects CPU %, memory %, disk %, network bytes via `psutil` every 15 seconds |
| LogCollector thread | Reads Windows Event Logs (Security, System, Application) using `pywin32` |
| NetworkSecurityCollector thread | Tracks listening ports, active connections, sensitive port access, connection state changes |
| SQLitePersistence | Buffers payloads locally when backend is unreachable; replays on reconnect |
| BatchSender thread | Drains the internal queue and POSTs batches to backend, with retry/backoff |

**Key config (`agent/config.json`):**
- `backend_url`: `http://<host>:8000`
- `api_key`: shared secret for auth
- `collection_interval`: 15 seconds
- `enable_event_logs`: Windows Event Log on/off
- `enable_network_monitoring`: network telemetry on/off

---

### 3.2 Backend Service (`backend/`)

**File:** `backend/main.py` (821 lines)  
**File:** `backend/config.py`

A FastAPI service that is the single ingestion gateway. Agents POST to it; it validates and fans data into Redis Streams.

| Endpoint | Method | Description |
|---|---|---|
| `/` | GET | Service info |
| `/health` | GET | Health check (Redis ping) |
| `/api/v1/ingest/metrics` | POST | Accept metric payloads → `aiops:metrics` |
| `/api/v1/ingest/logs` | POST | Accept log payloads → `aiops:logs` |
| `/api/v1/ingest/network` | POST | Accept network events → `aiops:network` |
| `/api/v1/streams/info` | GET | Stream lengths and stats |

**Security:** All POST endpoints require `X-API-Key` header matching the configured key.  
**Validation:** Pydantic models enforce field types and value ranges before writing to Redis.

---

### 3.3 Feature Engineering Service (`features/`)

**File:** `features/feature_service.py` (967 lines)

Consumes `aiops:metrics`, `aiops:logs`, and `aiops:network` via Redis consumer group `feature-engineering`. Produces enriched feature vectors into `aiops:features`.

**Features computed per machine (rolling 5-minute window):**

| Category | Feature Names |
|---|---|
| CPU | `cpu_mean`, `cpu_max`, `cpu_std`, `cpu_rate_of_change` |
| Memory | `memory_mean`, `memory_max`, `memory_std` |
| Disk | `disk_latest` |
| Network I/O | `net_sent_rate`, `net_recv_rate` |
| System pressure | `high_cpu_ratio`, `high_memory_ratio` |
| Log intelligence | `error_count`, `warning_count`, `critical_count`, `failed_login_count` |
| Network security | `unique_ports_contacted`, `failed_connection_ratio`, `sequential_port_score`, `sensitive_port_access_count`, `connection_burst_score` |

---

### 3.4 Anomaly Detection Service (`models/`)

**File:** `models/anomaly_service.py` (1019 lines)  
**Model file:** `models/models_data/test-demo_model.joblib`

Consumes `aiops:features` via consumer group `anomaly-detection`. Runs ML-based and rule-based detection per machine.

**How it works:**

1. **Cold-start buffer:** Accumulates N samples (configurable) before training the first model.
2. **Per-machine Isolation Forest:** Separate `sklearn.ensemble.IsolationForest` instance per `machine_id`, trained on its own historical feature vectors.
3. **Sliding window retraining:** Periodically retrains on recent data for continuous adaptation.
4. **Rule-based overlay:** Hard rules for specific threat patterns that don't need ML:
   - `network_scan`: high `unique_ports_contacted` + high `sequential_port_score`
   - `connection_burst`: high `connection_burst_score`
   - `brute_force`: high `failed_connection_ratio` above threshold
   - `sensitive_port_access`: high `sensitive_port_access_count`
5. **Explainability:** Reports `top_deviating_features` in every anomaly event.
6. **Model persistence:** Saves/loads `.joblib` files for crash recovery.

**Output to `aiops:anomalies`:**
```json
{
  "machine_id": "windows-machine-01",
  "timestamp": 1771739452.128,
  "anomaly_score": 1.0,
  "is_anomaly": true,
  "anomaly_type": "network_scan",
  "model_version": "rule-based",
  "top_deviating_features": {
    "unique_ports_contacted": 19.0,
    "failed_connection_ratio": 0.39,
    "sequential_port_score": 0.22,
    "sensitive_port_access_count": 14.0
  }
}
```

---

### 3.5 Security Advisor (`models/security_advisor.py`)

**File:** `models/security_advisor.py` (447 lines)

An independent lightweight service that monitors `aiops:network` for listening-port events and publishes structured security findings to `aiops:security_findings`.

**Detections:**
- Databases exposed on `0.0.0.0` (Redis, MySQL, PostgreSQL, MongoDB, Elasticsearch, etc.)
- Admin/management services on default ports (RDP :3389, WinRM :5985/:5986, SMB :445)
- Uncommon high-number ports that may indicate backdoors or rogue services
- Sensitive services accessible without host restriction

**Output to `aiops:security_findings`:**
```json
{
  "machine_id": "windows-machine-01",
  "timestamp": "...",
  "port": 3306,
  "severity": 8,
  "service": "MySQL",
  "finding": "Database port exposed on 0.0.0.0"
}
```

---

### 3.6 RCA Service (`models/rca_service/`)

**File:** `models/rca_service/rca_service.py`

Consumes `aiops:anomalies` via consumer group `rca-workers`. For each anomaly, it gathers multi-source context and calls **Google Gemini** to produce a structured root cause analysis.

**Context windows gathered:**
- Feature trends: last 30 minutes from `aiops:features`
- Log intelligence: last 5–10 minutes from `aiops:logs`
- Anomaly history: last 1 hour and last 24 hours for the same machine

**Gemini prompt design:** Instructs the model to act as a senior Site Reliability Engineer, returning strict JSON only.

**Output schema (validated before publishing to `aiops:rca`):**
```json
{
  "probable_root_cause": "...",
  "affected_components": ["cpu", "network", "security"],
  "severity": 8,
  "confidence": 0.85,
  "immediate_actions": ["...", "..."],
  "escalate_to_human": false
}
```

**Validation & fault tolerance:**
- JSON parse safety with fallback defaults
- Field existence and value range enforcement
- `severity` clamped 1–10, `confidence` clamped 0–1
- Retry + exponential backoff on Gemini API failures
- Messages that fail validation are not ACKed (can be retried)

---

### 3.7 Attack Simulator (`simulate_attack.py`)

**File:** `simulate_attack.py` (336 lines)

A demo/testing tool that injects synthetic attack telemetry directly into `aiops:network` — no real network traffic needed.

| Scenario | What it injects |
|---|---|
| `port_scan` | Sequential probes of ports 20–1024 from a single attacker IP |
| `connection_burst` | High-rate connection attempts to one target port |
| `brute_force` | Repeated failed connections (SSH/RDP simulation) |
| `sensitive_port` | Access to Redis, MySQL, MongoDB, RDP, etc. |
| `all` | All scenarios with short delays between them |

Events are batched in groups of 50 per Redis stream entry (maxlen=10000 with approximate trimming).

---

## 4. Redis Streams (Message Bus)

Redis is the backbone of the entire pipeline. All services communicate exclusively through streams using consumer groups.

| Stream | Producer | Consumer(s) | Purpose |
|---|---|---|---|
| `aiops:metrics` | Backend | Feature Service | Raw system metrics |
| `aiops:logs` | Backend | Feature Service, RCA | Application + system logs |
| `aiops:network` | Backend, Attack Sim | Feature Service, Security Advisor | Network connection events |
| `aiops:features` | Feature Service | Anomaly Service, RCA | Enriched feature vectors |
| `aiops:anomalies` | Anomaly Service | RCA Service | Detected anomaly events |
| `aiops:rca` | RCA Service | (dashboards / alerts) | AI root cause analysis output |
| `aiops:security_findings` | Security Advisor | (dashboards / alerts) | Port hardening findings |

**Consumer groups ensure:**
- Exactly-once processing per group
- Automatic pending message retry
- Multiple workers can scale horizontally

---

## 5. End-to-End Data Flow

```
Step 1 — Telemetry Collection
  Agent (every 15s):
    → POST /api/v1/ingest/metrics  { cpu_percent, memory_percent, ... }
    → POST /api/v1/ingest/logs     { level, message, source, ... }
    → POST /api/v1/ingest/network  { network_events: [ connections, ports, ... ] }

Step 2 — Ingestion & Validation
  Backend validates payload with Pydantic → attaches server timestamp
  → xadd aiops:metrics  { payload: <json> }
  → xadd aiops:logs     { payload: <json> }
  → xadd aiops:network  { payload: <json> }

Step 3 — Feature Engineering
  Feature Service reads aiops:metrics + aiops:logs + aiops:network
  → Maintains 5-min rolling window per machine
  → Computes 20+ derived features (rates, stats, security scores)
  → xadd aiops:features { payload: <feature_vector_json> }

Step 4 — Anomaly Detection
  Anomaly Service reads aiops:features
  → Scores against per-machine Isolation Forest model
  → Applies rule-based overlays for network threats
  → If anomaly: xadd aiops:anomalies { payload: <anomaly_json> }

Step 5 — Root Cause Analysis
  RCA Service reads aiops:anomalies
  → Pulls context: features (30 min) + logs (10 min) + anomaly history
  → Builds structured prompt for Gemini
  → Calls Gemini API → parses + validates JSON response
  → xadd aiops:rca { anomaly_id, rca_output, severity, ... }

Step 6 — Security Advisory (parallel to steps 3-5)
  Security Advisor reads aiops:network
  → Checks each listening-port event against risk rules
  → If risky: xadd aiops:security_findings { port, severity, finding, ... }
```

---

## 6. Attack Simulation & Testing

### Running a port scan simulation

```bash
cd c:\Users\sachi\Desktop\AICops
python simulate_attack.py --scenario port_scan
```

### What happens end-to-end

1. Simulator injects ~1005 connection events (in batches of 50) into `aiops:network`
2. Feature Service processes the batch → computes elevated `unique_ports_contacted`, `sequential_port_score`, `sensitive_port_access_count`
3. Anomaly Service rule triggers → publishes `anomaly_type: network_scan` with `anomaly_score: 1.0`
4. RCA Service picks up the anomaly → gathers context → calls Gemini → publishes RCA result
5. Security Advisor independently flags any sensitive-port exposures from the same traffic

### Other scenarios

```bash
python simulate_attack.py --scenario connection_burst
python simulate_attack.py --scenario brute_force
python simulate_attack.py --scenario sensitive_port
python simulate_attack.py --scenario all          # runs all 4
python simulate_attack.py --list                  # list available scenarios
python simulate_attack.py --scenario port_scan --dry-run  # preview without publishing
```

---

## 7. Directory Structure

```
AICops/
├── agent/                        # Windows monitoring agent
│   ├── agent.py                  # Main agent: metrics, logs, batch sender
│   ├── network_collector.py      # Network security telemetry collector
│   ├── config.json               # Agent config (backend URL, API key, intervals)
│   └── requirements.txt
│
├── backend/                      # FastAPI ingestion gateway
│   ├── main.py                   # API routes, Pydantic models, Redis writer
│   ├── config.py                 # Pydantic settings (port, Redis, API key)
│   └── requirements.txt
│
├── features/                     # Feature engineering service
│   ├── feature_service.py        # Rolling window aggregation, feature computation
│   ├── config.json               # Stream names, consumer group, Redis config
│   └── requirements.txt
│
├── models/                       # ML services
│   ├── anomaly_service.py        # Isolation Forest anomaly detector
│   ├── security_advisor.py       # Port hardening / exposure advisor
│   ├── model_utils.py            # Shared model helpers
│   ├── config.json               # Anomaly service config
│   ├── security_advisor_config.json
│   ├── models_data/
│   │   └── test-demo_model.joblib  # Persisted Isolation Forest model
│   └── rca_service/
│       ├── rca_service.py        # Gemini-powered root cause analysis
│       ├── config.json           # RCA config (Gemini key, context windows)
│       └── requirements.txt
│
├── simulate_attack.py            # Attack scenario injector (port scan, brute force, etc.)
├── PROJECT_FLOW.md               # Short architectural flow reference
├── IMPLEMENTATION.md             # This file
│
├── check_status.py               # Quick status check script
├── check_streams.py              # Stream inspection utility
├── detailed_status.py            # Detailed pipeline status
├── monitor_live.py               # Live stream monitor
└── show_detailed_logs.py         # Log viewer utility
```

---

## 8. How to Start the Full Pipeline

Ensure Redis (Memurai on Windows) is running first, then start each service:

```powershell
# 1. Backend (FastAPI, port 8000)
Start-Process python -ArgumentList "main.py" -WorkingDirectory ".\backend" -WindowStyle Hidden

# 2. Feature Engineering Service
Start-Process python -ArgumentList "feature_service.py" -WorkingDirectory ".\features" -WindowStyle Hidden

# 3. Anomaly Detection Service
Start-Process python -ArgumentList "anomaly_service.py" -WorkingDirectory ".\models" -WindowStyle Hidden

# 4. Security Advisor
Start-Process python -ArgumentList "security_advisor.py" -WorkingDirectory ".\models" -WindowStyle Hidden

# 5. RCA Service
Start-Process python -ArgumentList "rca_service.py" -WorkingDirectory ".\models\rca_service" -WindowStyle Hidden

# 6. Agent (collect & send live telemetry)
Start-Process python -ArgumentList "agent.py" -WorkingDirectory ".\agent" -WindowStyle Hidden
```

### Verify pipeline is healthy

```powershell
python -c "
import redis
r = redis.Redis(decode_responses=True)
for s in ['aiops:metrics','aiops:logs','aiops:network','aiops:features','aiops:anomalies','aiops:rca','aiops:security_findings']:
    print(s, r.xlen(s))
"
```

---

## Known Issues

### Gemini API Key Leaked
The Google Gemini API key configured in `models/rca_service/config.json` has been flagged by Google as leaked (`403 PERMISSION_DENIED`). The RCA service handles this gracefully — it publishes a fallback response with `severity: 7` and `escalate_to_human: true` — but actual AI root cause analysis is disabled until the key is replaced.

**Fix:** Generate a new key at [https://aistudio.google.com/apikey](https://aistudio.google.com/apikey) and update `models/rca_service/config.json`.

---

## Pipeline Health Summary (as of Feb 22, 2026)

| Component | Status | Notes |
|---|---|---|
| Redis (Memurai) | ✅ Running | Port 6379 |
| Backend (FastAPI) | ✅ Running | Port 8000 |
| Agent | ✅ Running | Sending metrics + logs + network |
| Feature Service | ✅ Running | Consumer group active, 0 pending |
| Anomaly Service | ✅ Running | Isolation Forest trained, detecting |
| Security Advisor | ✅ Running | 14 findings generated |
| RCA Service | ⚠️ Degraded | Running but Gemini API key blocked |
| Port Scan Detection | ✅ Verified | `network_scan`, score=1.0, features confirmed |
