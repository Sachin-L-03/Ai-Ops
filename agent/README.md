# AIOps Windows Monitoring Agent

A **production-grade Windows monitoring agent** that runs as a lightweight background service, continuously collecting system telemetry and streaming it securely to a central FastAPI backend.

## 🎯 Features

### Core Capabilities
- **Multi-threaded Architecture**: Separate worker threads for metrics, logs, process/network monitoring, and data transmission
- **System Metrics Collection**: CPU (overall + per-core), memory, disk, network I/O, uptime, load indicators
- **Process Monitoring**: Snapshots of running processes (PID, name, CPU%, memory%, status)
- **Network Monitoring**: Active network connections tracking
- **Windows Event Logs**: Monitors Security, System, and Application logs for critical events
- **Thread-safe Queue**: Internal queue for high-throughput data buffering
- **Fault Tolerance**: SQLite-based local buffer for when backend is unreachable
- **Auto-retry Logic**: Automatically retries failed transmissions
- **Low CPU Overhead**: Efficient collection with configurable intervals
- **Graceful Shutdown**: Clean termination with data preservation
- **Structured Logging**: Comprehensive logging for monitoring and debugging

### Monitored Windows Event IDs
- **4624**: Successful Login
- **4625**: Failed Login (security concern)
- **4688**: Process Creation
- **4689**: Process Termination
- **4672**: Special Privileges Assigned
- **1074**: System Shutdown
- **7045**: Service Installed

## 📋 Prerequisites

- **OS**: Windows 10/11 or Windows Server 2016+
- **Python**: 3.8 or higher
- **Admin Rights**: Required for Windows Event Log access (Security logs)
- **Network**: Access to backend API endpoint

## 🚀 Quick Start

### 1. Install Dependencies

```powershell
cd agent
pip install -r requirements.txt
```

**Note**: Installing `pywin32` may require administrator privileges.

### 2. Configure the Agent

Create `config.json` from the example:

```powershell
Copy-Item config.json.example config.json
```

Edit `config.json` with your settings:

```json
{
  "backend_url": "http://localhost:8000",
  "api_key": "demo_key_12345",
  "machine_id": "windows-machine-01",
  "collection_interval": 15,
  "batch_send_interval": 15
}
```

### 3. Run the Agent

**Standard Mode:**
```powershell
python agent.py
```

**Background Mode:**
```powershell
Start-Process python -ArgumentList "agent.py" -WindowStyle Hidden
```

**Run as Administrator** (required for Security event logs):
```powershell
Start-Process powershell -Verb RunAs -ArgumentList "cd '$PWD'; python agent.py"
```

### 4. Verify Operation

Check the agent log:
```powershell
Get-Content agent.log -Tail 20 -Wait
```

Expected output:
```
2026-02-21 10:30:00 - aiops.agent - INFO - Initializing AIOps Agent for machine: windows-machine-01
2026-02-21 10:30:00 - aiops.agent - INFO - Starting AIOps Agent...
2026-02-21 10:30:00 - aiops.agent - INFO - Started thread: MetricsCollector
2026-02-21 10:30:00 - aiops.agent - INFO - Started thread: LogCollector
2026-02-21 10:30:00 - aiops.agent - INFO - Agent started successfully. Collection interval: 15s
```

## ⚙️ Configuration Reference

### config.json Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `backend_url` | string | **required** | Backend API URL (e.g., `http://localhost:8000`) |
| `api_key` | string | **required** | API key for authentication |
| `machine_id` | string | **required** | Unique machine identifier (3-255 chars) |
| `collection_interval` | int | 15 | How often to collect metrics (seconds) |
| `batch_send_interval` | int | 15 | How often to send batched data (seconds) |
| `log_level` | string | INFO | Logging level (DEBUG, INFO, WARNING, ERROR) |
| `enable_event_logs` | bool | true | Enable Windows Event Log collection |
| `enable_process_monitoring` | bool | true | Enable process snapshot collection |
| `enable_network_monitoring` | bool | true | Enable network connection monitoring |
| `buffer_db_path` | string | agent_buffer.db | Path to SQLite buffer database |
| `max_buffer_size_mb` | int | 100 | Maximum buffer size before cleanup |
| `retry_interval` | int | 30 | How often to retry failed sends (seconds) |
| `max_batch_size` | int | 50 | Maximum items per batch |

### Recommended Settings

**High-Frequency Monitoring** (Production servers):
```json
{
  "collection_interval": 10,
  "batch_send_interval": 10,
  "max_batch_size": 100
}
```

**Low-Overhead Monitoring** (Workstations):
```json
{
  "collection_interval": 60,
  "batch_send_interval": 60,
  "max_batch_size": 20
}
```

## 🏗️ Architecture

### Multi-threaded Design

```
┌──────────────────────────────────────────────────────────┐
│                    Main Agent Process                     │
├──────────────────────────────────────────────────────────┤
│                                                           │
│  ┌─────────────────┐    ┌──────────────────────┐        │
│  │ Metrics Thread  │───▶│  Thread-Safe Queue   │        │
│  │ (Every 15s)     │    │  (Max 1000 items)   │        │
│  └─────────────────┘    └──────────────────────┘        │
│                                   │                       │
│  ┌─────────────────┐              │                      │
│  │ Logs Thread     │─────────────▶│                      │
│  │ (Event Logs)    │              │                      │
│  └─────────────────┘              ▼                      │
│                          ┌──────────────────┐            │
│  ┌─────────────────┐    │  Sender Thread   │            │
│  │ Process/Network │───▶│  (Batch & Send)  │───▶ Backend│
│  │ Monitor Thread  │    └──────────────────┘            │
│  └─────────────────┘              │                      │
│                                   │ (On Failure)         │
│  ┌─────────────────┐              ▼                      │
│  │ Stats Reporter  │    ┌──────────────────┐            │
│  │ (Every 60s)     │    │  SQLite Buffer   │            │
│  └─────────────────┘    │  (Fault Tolerant)│            │
│                          └──────────────────┘            │
└──────────────────────────────────────────────────────────┘
```

### Data Flow

1. **Collection**: Worker threads collect data at configured intervals
2. **Queuing**: Data pushed to thread-safe in-memory queue
3. **Batching**: Sender thread accumulates data into batches
4. **Transmission**: HTTP POST to backend with API key authentication
5. **Fault Handling**: On failure, data saved to SQLite for retry
6. **Retry**: Buffered data automatically retried at retry_interval

## 📊 Collected Data

### System Metrics (Every 15s)
```json
{
  "machine_id": "windows-machine-01",
  "timestamp": 1708531200.0,
  "metrics": {
    "cpu_percent": 45.2,
    "memory_percent": 67.8,
    "disk_percent": 52.3,
    "network_bytes_sent": 1024000,
    "network_bytes_recv": 2048000,
    "custom_metrics": {
      "cpu_per_core": [42.1, 48.3, 43.5, 47.0],
      "memory_details": {
        "total_gb": 16.0,
        "available_gb": 5.15,
        "used_gb": 10.85
      },
      "system_uptime": 345600.5
    }
  }
}
```

### Event Logs
```json
{
  "machine_id": "windows-machine-01",
  "timestamp": 1708531200.0,
  "logs": [
    {
      "level": "WARNING",
      "message": "[Failed Login] An account failed to log on",
      "source": "Security/Microsoft-Windows-Security-Auditing",
      "additional_data": {
        "event_id": 4625,
        "computer": "DESKTOP-ABC123",
        "time_generated": 1708531195.0
      }
    }
  ]
}
```

### Process Snapshots (Every 75s)
```json
{
  "logs": [{
    "level": "INFO",
    "message": "Process snapshot: 142 processes",
    "source": "ProcessMonitor",
    "additional_data": {
      "process_count": 142,
      "top_processes": [
        {"pid": 1234, "name": "chrome.exe", "cpu_percent": 5.2, "memory_percent": 12.3, "status": "running"},
        {"pid": 5678, "name": "python.exe", "cpu_percent": 2.1, "memory_percent": 3.5, "status": "running"}
      ]
    }
  }]
}
```

## 🔧 Troubleshooting

### Agent Won't Start

**Issue**: "Configuration file not found"
```
Solution: Copy config.json.example to config.json and edit it
```

**Issue**: "pywin32 not available"
```powershell
# Reinstall pywin32
pip uninstall pywin32
pip install pywin32
python C:\Python3XX\Scripts\pywin32_postinstall.py -install
```

### No Event Logs Collected

**Issue**: Security event logs require admin rights
```powershell
# Run as administrator
Start-Process powershell -Verb RunAs -ArgumentList "cd '$PWD'; python agent.py"
```

### Backend Connection Failed

**Issue**: "Network error sending metrics"
```
1. Check if backend is running: curl http://localhost:8000/health
2. Verify backend_url in config.json
3. Check firewall settings
4. Agent will buffer data in SQLite until backend is available
```

### Check Buffer Status

```powershell
# View buffer database
sqlite3 agent_buffer.db "SELECT COUNT(*), payload_type FROM buffer GROUP BY payload_type"
```

### High CPU Usage

**Issue**: Agent using too much CPU
```json
// Increase collection intervals in config.json
{
  "collection_interval": 30,
  "batch_send_interval": 30,
  "enable_process_monitoring": false
}
```

## 📈 Performance Characteristics

### Resource Usage (Typical)
- **CPU**: < 1% average (spikes to 2-3% during collection)
- **Memory**: 30-50 MB
- **Disk I/O**: Minimal (SQLite writes only on backend failure)
- **Network**: ~5-10 KB per transmission (compressed JSON)

### Scalability
- Tested with 100+ concurrent agents → single backend
- Buffer can hold 10,000+ events before cleanup
- Automatic throttling during backend overload

## 🔐 Security Best Practices

### API Key Management
- Store API keys in config.json (excluded from git)
- Rotate keys periodically
- Use different keys per environment (dev/staging/prod)

### Network Security
- Use HTTPS in production: `"backend_url": "https://backend.example.com"`
- Consider VPN or private network for agent-backend communication
- Implement rate limiting on backend

### Access Control
- Run agent with minimum required privileges
- Only run as Administrator when Event Log collection is needed
- Use dedicated service account in production

## 🚀 Production Deployment

### Windows Service Installation

Create a Windows Service using NSSM:

```powershell
# Download NSSM (Non-Sucking Service Manager)
# https://nssm.cc/download

# Install agent as service
nssm install AIOpsAgent "C:\Python3XX\python.exe" "C:\path\to\agent.py"
nssm set AIOpsAgent AppDirectory "C:\path\to\agent"
nssm set AIOpsAgent DisplayName "AIOps Monitoring Agent"
nssm set AIOpsAgent Description "Windows monitoring agent for AIOps platform"
nssm set AIOpsAgent Start SERVICE_AUTO_START

# Start the service
nssm start AIOpsAgent

# Check status
nssm status AIOpsAgent
```

### Scheduled Task (Alternative)

```powershell
# Create scheduled task to run at startup
$action = New-ScheduledTaskAction -Execute "python.exe" -Argument "C:\path\to\agent\agent.py" -WorkingDirectory "C:\path\to\agent"
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest
Register-ScheduledTask -TaskName "AIOpsAgent" -Action $action -Trigger $trigger -Principal $principal
```

### Monitoring the Agent

```powershell
# Check if running
Get-Process python | Where-Object {$_.Path -like "*agent*"}

# View recent logs
Get-Content agent.log -Tail 50

# Monitor in real-time
Get-Content agent.log -Tail 10 -Wait
```

## 📝 Logging

### Log Files
- **agent.log**: Main application log (rotates automatically)
- **Location**: Same directory as agent.py

### Log Levels
Set in config.json:
- `DEBUG`: Verbose output, every operation logged
- `INFO`: Normal operation (default)
- `WARNING`: Potential issues
- `ERROR`: Errors that don't stop the agent

### Log Format
```
2026-02-21 10:30:15 - aiops.agent.metrics - INFO - [MetricsCollector] - Successfully sent metrics payload
```

## 🧪 Testing

### Test Configuration

```powershell
# Validate config.json
python -c "import json; print(json.load(open('config.json')))"

# Test backend connectivity
python -c "import requests; print(requests.get('http://localhost:8000/health').json())"
```

### Manual Test Run

```powershell
# Run with debug logging
# Edit config.json: "log_level": "DEBUG"
python agent.py
```

### Verify Data Flow

1. Start agent
2. Check backend logs for incoming requests
3. Query Redis streams:
```bash
redis-cli
XLEN aiops:metrics
XLEN aiops:logs
```

## 🔄 Updating the Agent

```powershell
# Stop the agent
Stop-Process -Name python -Force

# Update code
git pull

# Update dependencies
pip install -r requirements.txt --upgrade

# Restart
python agent.py
```

## 📚 API Reference

The agent sends data to these backend endpoints:

### POST /api/v1/ingest/metrics
Receives system metrics
- Headers: `X-API-Key: <api_key>`
- Content-Type: `application/json`

### POST /api/v1/ingest/logs
Receives log entries
- Headers: `X-API-Key: <api_key>`
- Content-Type: `application/json`

## 🤝 Contributing

When modifying the agent:
1. Test with different collection intervals
2. Verify graceful shutdown (Ctrl+C)
3. Test buffer recovery (stop backend, restart agent)
4. Check CPU usage over 24 hours
5. Validate Windows Event Log collection

## 📄 License

MIT License - See LICENSE file for details

---

## Quick Reference

**Start**: `python agent.py`
**Stop**: `Ctrl+C` or `Stop-Process -Name python`
**Logs**: `Get-Content agent.log -Tail 20 -Wait`
**Config**: `config.json`
**Buffer**: `agent_buffer.db` (SQLite)
**Backend**: http://localhost:8000
