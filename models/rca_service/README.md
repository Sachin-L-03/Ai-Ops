# Real-time AI Root Cause Analysis (RCA) Service

## Overview

The RCA Service is a production-grade, real-time AI-powered root cause analysis system for AIOps platforms. It continuously monitors anomaly events, gathers comprehensive contextual telemetry, and leverages Google Gemini AI to perform expert-level root cause reasoning.

## Architecture

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│ aiops:anomalies │────▶│   RCA Service    │────▶│   aiops:rca     │
│  Redis Stream   │     │                  │     │  Redis Stream   │
└─────────────────┘     │  1. Context      │     └─────────────────┘
                        │     Gathering     │
┌─────────────────┐     │  2. AI Analysis  │
│ aiops:features  │────▶│  3. Validation   │
│  Redis Stream   │     │  4. Publishing   │
└─────────────────┘     │                  │
                        └──────────────────┘
┌─────────────────┐              ▲
│   aiops:logs    │──────────────┘
│  Redis Stream   │
└─────────────────┘
```

## Features

### Core Capabilities
- ✅ **Real-time Processing**: Continuously consumes anomaly events using Redis consumer groups
- ✅ **Context Enrichment**: Automatically gathers telemetry from multiple data sources
- ✅ **AI-Powered Analysis**: Uses Google Gemini for intelligent root cause reasoning
- ✅ **Structured Output**: Returns validated, schema-compliant JSON results
- ✅ **Fault Tolerance**: Automatic retries, backoff strategies, and error handling
- ✅ **Production Ready**: Comprehensive logging, monitoring, and graceful degradation

### Context Gathering
The service automatically collects:

1. **Feature Trends** (configurable window, default 30 minutes)
   - CPU usage statistics (min, max, avg, latest)
   - Memory consumption patterns
   - Network activity metrics
   - System pressure indicators

2. **Log Intelligence** (configurable window, default 5-10 minutes)
   - Failed login attempt counts
   - Error log frequency
   - Warning log patterns
   - Critical event detection

3. **Anomaly History**
   - Recent anomaly count (last 1 hour)
   - Historical anomaly count (last 24 hours)
   - Machine-specific incident patterns

### AI Analysis Output Schema

```json
{
  "probable_root_cause": "Detailed explanation of the root cause",
  "affected_components": ["cpu", "memory", "network", "application", "security", "disk"],
  "severity": 8,
  "confidence": 0.85,
  "immediate_actions": [
    "Restart the affected service",
    "Check disk space availability",
    "Review application logs for errors"
  ],
  "escalate_to_human": true
}
```

## Setup and Installation

### Prerequisites
- Python 3.8 or higher
- Redis server running and accessible
- Google Gemini API key from [Google AI Studio](https://aistudio.google.com/)

### Step 1: Install Dependencies

Navigate to the RCA service directory:

```bash
cd models/rca_service
```

Install required packages:

```bash
pip install -r requirements.txt
```

### Step 2: Configure the Service

1. **Copy the example configuration:**
   ```bash
   cp config.json.example config.json
   ```

2. **Edit `config.json` and set your Gemini API key:**

   Open `config.json` and replace:
   ```json
   "api_key": "YOUR_GEMINI_API_KEY_HERE"
   ```
   
   With your actual API key:
   ```json
   "api_key": "AIzaSyD..."
   ```

   **🔑 WHERE TO PASTE YOUR GEMINI API KEY:**
   - Open: `models/rca_service/config.json`
   - Find the `gemini` section
   - Replace `YOUR_GEMINI_API_KEY_HERE` with your API key
   - Save the file

3. **Verify Redis Configuration:**
   Ensure Redis settings match your environment:
   ```json
   "redis": {
     "host": "localhost",
     "port": 6379,
     "db": 0
   }
   ```

### Step 3: Get Your Gemini API Key

1. Visit [Google AI Studio](https://aistudio.google.com/)
2. Sign in with your Google account
3. Click "Get API Key" in the top navigation
4. Click "Create API Key" 
5. Copy the generated API key
6. Paste it into `config.json` as described above

## Running the Service

### Start the RCA Service

```bash
python rca_service.py
```

### Expected Output

```
2026-02-21 10:30:00 - INFO - Configuration loaded from config.json
2026-02-21 10:30:00 - INFO - Configuration validated successfully
2026-02-21 10:30:00 - INFO - Redis connection established
2026-02-21 10:30:00 - INFO - Consumer group 'rca-workers' created
2026-02-21 10:30:00 - INFO - Gemini RCA Engine initialized with model: models/gemini-flash-latest
================================================================================
RCA Service Starting
Consuming from: aiops:anomalies
Publishing to: aiops:rca
Consumer Group: rca-workers
Consumer Name: rca-worker-1
================================================================================
```

### Running as a Background Service

#### Windows (PowerShell):
```powershell
Start-Process python -ArgumentList "rca_service.py" -WindowStyle Hidden
```

#### Linux/Mac:
```bash
nohup python rca_service.py > rca_service.log 2>&1 &
```

## Configuration Reference

### Redis Settings
```json
"redis": {
  "host": "localhost",           // Redis server hostname
  "port": 6379,                  // Redis server port
  "db": 0,                       // Redis database number
  "decode_responses": true       // Auto-decode bytes to strings
}
```

### Stream Names
```json
"streams": {
  "anomalies": "aiops:anomalies",    // Input: anomaly events
  "features": "aiops:features",      // Context: feature telemetry
  "logs": "aiops:logs",              // Context: log data
  "rca_output": "aiops:rca"          // Output: RCA results
}
```

### Consumer Group
```json
"consumer_group": {
  "name": "rca-workers",           // Consumer group name
  "consumer_name": "rca-worker-1"  // Unique consumer identifier
}
```

### Gemini AI Configuration
```json
"gemini": {
  "api_key": "YOUR_API_KEY",        // Your Gemini API key
  "model_name": "models/gemini-flash-latest", // Use full model path
  "temperature": 0.1,               // Low for deterministic output (0.0-1.0)
  "max_output_tokens": 2048,        // Maximum response length
  "timeout_seconds": 30             // API call timeout
}
```

**Recommended Models:**
- `models/gemini-flash-latest`: Fast, cost-effective, suitable for real-time operations
- `models/gemini-pro-latest`: More capable, higher cost, better for complex reasoning

### Context Windows
```json
"context_windows": {
  "features_minutes": 30,           // Feature trend lookback window
  "logs_minutes": 10,               // Log intelligence window
  "anomaly_history_hours": [1, 24]  // Historical anomaly windows
}
```

### Retry Policy
```json
"retry_policy": {
  "max_retries": 3,                 // Maximum retry attempts
  "initial_backoff_seconds": 2,     // Initial wait time
  "max_backoff_seconds": 60,        // Maximum wait time
  "backoff_multiplier": 2           // Exponential backoff factor
}
```

### Processing Settings
```json
"processing": {
  "block_ms": 5000,                 // Redis stream blocking timeout
  "batch_size": 1,                  // Messages per batch
  "max_processing_time_seconds": 120 // Maximum processing time
}
```

## Monitoring and Troubleshooting

### Logs
The service writes logs to:
- **Console**: Real-time output (stdout)
- **File**: `rca_service.log` in the service directory

### Common Issues

#### 1. API Key Error
```
ValueError: Please set your Gemini API key in config.json
```
**Solution:** Edit `config.json` and replace `YOUR_GEMINI_API_KEY_HERE` with your actual API key.

#### 2. Redis Connection Failed
```
redis.exceptions.ConnectionError: Error connecting to Redis
```
**Solution:** 
- Verify Redis is running: `redis-cli ping`
- Check host/port in `config.json`
- Ensure Redis is accessible from your network

#### 3. No Anomalies Being Processed
**Solution:**
- Check that anomalies are being published to `aiops:anomalies` stream
- Verify stream name in config matches your setup
- Check consumer group status: `redis-cli XINFO GROUPS aiops:anomalies`

#### 4. Gemini API Rate Limits
```
Error: Resource exhausted (rate limit)
```
**Solution:**
- Reduce processing rate in configuration
- Upgrade your Gemini API quota
- Implement additional backoff strategies

### Viewing RCA Results

You can monitor RCA results in real-time:

```bash
redis-cli XREAD COUNT 10 STREAMS aiops:rca 0
```

Or continuously:

```bash
redis-cli --csv XREAD BLOCK 0 STREAMS aiops:rca $
```

## Integration Example

### Publishing Test Anomaly

```python
import redis
import json
from datetime import datetime

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

anomaly = {
    'machine_id': 'server-01',
    'timestamp': datetime.now().isoformat(),
    'anomaly_type': 'cpu_spike',
    'anomaly_score': '0.95',
    'affected_metrics': json.dumps(['cpu_percent', 'memory_percent'])
}

entry_id = r.xadd('aiops:anomalies', anomaly)
print(f"Published anomaly: {entry_id}")
```

### Consuming RCA Results

```python
import redis
import json

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# Create consumer group
try:
    r.xgroup_create('aiops:rca', 'rca-consumers', id='0', mkstream=True)
except redis.ResponseError:
    pass

# Consume RCA results
while True:
    messages = r.xreadgroup(
        groupname='rca-consumers',
        consumername='consumer-1',
        streams={'aiops:rca': '>'},
        count=1,
        block=5000
    )
    
    if messages:
        for stream, entries in messages:
            for entry_id, data in entries:
                rca_result = json.loads(data['full_result'])
                print(f"RCA Result: {rca_result['rca']['probable_root_cause']}")
                print(f"Severity: {rca_result['rca']['severity']}/10")
                print(f"Actions: {rca_result['rca']['immediate_actions']}")
                
                r.xack('aiops:rca', 'rca-consumers', entry_id)
```

## Performance Characteristics

- **Latency**: Typically 2-5 seconds per anomaly (including API call)
- **Throughput**: ~10-20 anomalies per minute per worker
- **Concurrent Processing**: Supports multiple workers via consumer groups
- **Resource Usage**: ~50-100 MB RAM per worker

## Scaling

### Horizontal Scaling
Add more workers by changing the `consumer_name` in each instance:

```json
"consumer_group": {
  "name": "rca-workers",
  "consumer_name": "rca-worker-2"  // Different for each instance
}
```

Run multiple instances:
```bash
# Terminal 1
python rca_service.py

# Terminal 2 (with modified config.json)
python rca_service.py
```

### Optimization Tips
1. Use `gemini-1.5-flash` for faster processing
2. Reduce context windows for lower latency
3. Implement result caching for similar anomalies
4. Batch multiple anomalies when appropriate

## Security Best Practices

1. **API Key Management**
   - Never commit `config.json` with real API keys to version control
   - Use environment variables in production: `os.getenv('GEMINI_API_KEY')`
   - Rotate API keys regularly

2. **Redis Security**
   - Use Redis AUTH if exposed to network
   - Enable TLS for Redis connections in production
   - Restrict Redis network access

3. **Data Privacy**
   - Sanitize sensitive data before sending to Gemini
   - Review log output for PII exposure
   - Implement data retention policies

## License

Internal AIOps Platform Component

## Support

For issues or questions, contact the AIOps platform team.

---

**Version:** 1.0.0  
**Last Updated:** February 21, 2026
