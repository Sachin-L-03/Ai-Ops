# AIOps Backend Ingestion Service

This FastAPI backend service acts as the **central ingestion and routing layer** of the AIOps platform. It exposes secure HTTP endpoints that receive system metrics and log data from distributed monitoring agents running on multiple machines.

## Architecture Overview

```
Monitoring Agents → FastAPI Backend → Redis Streams → ML Pipeline
                    (This Service)
```

### Key Features

- **High-Throughput Gateway**: Handles concurrent requests from multiple agents
- **Strict API Key Authentication**: Validates machine credentials with comprehensive audit logging
- **Input Validation**: Prevents stream pollution with machine_id format checks, payload size limits, and data validation
- **Server-Side Timestamping**: Ensures consistent temporal ordering
- **Redis Streams**: Decouples ingestion from processing for scalability
- **Async Processing**: Non-blocking data flow for real-time responsiveness
- **Health Monitoring**: Built-in health checks for service availability
- **Security Logging**: All authentication failures and validation errors are logged for audit trails

## Prerequisites

- Python 3.9+
- Redis Server 6.0+

## Installation

### 1. Install Dependencies

```bash
cd backend
pip install -r requirements.txt
```

### 2. Configure Environment

Copy the example environment file and update with your configuration:

```bash
cp .env.example .env
```

Edit `.env` and set your values:

```env
API_KEYS=your_secure_key_1,your_secure_key_2
REDIS_HOST=localhost
REDIS_PORT=6379
```

### 3. Start Redis Server

Ensure Redis is running:

```bash
# Windows (if installed with MSI or Chocolatey)
redis-server

# Linux/Mac
redis-server

# Docker
docker run -d -p 6379:6379 redis:latest
```

### 4. Run the Backend Service

```bash
python main.py
```

Or with uvicorn directly:

```bash
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

The service will start on `http://localhost:8000`

## Security & Validation

The backend implements **strict validation** at multiple layers to prevent garbage data from polluting Redis streams and ensure only authorized agents can send data.

### API Key Authentication

- **Strict Validation**: All data ingestion endpoints require a valid API key via the `X-API-Key` header
- **Audit Logging**: Authentication failures are logged with client IP, timestamp, and masked key for security audits
- **Development Mode**: If no API keys are configured, the service logs a warning and allows all requests (not for production)
- **Key Management**: API keys are configured in `.env` as comma-separated values: `API_KEYS=key1,key2,key3`

### Input Validation Rules

Before data reaches Redis, the backend validates:

#### machine_id Validation
- **Must exist**: Cannot be empty or whitespace
- **Length**: Between 3-255 characters
- **Format**: Alphanumeric with allowed special characters (`.`, `_`, `-`)
- **Pattern**: Must start with an alphanumeric character
- **Example valid**: `server-prod-01`, `web.server_1`, `db001`
- **Example invalid**: `-server`, ``, `a`, `server@prod`

#### Metrics Validation
- **Data presence**: At least one metric field must be provided
- **Custom metrics limit**: Maximum 50 custom metrics per request
- **Value ranges**: CPU, memory, disk percentages validated (0-100)

#### Logs Validation
- **Non-empty**: Logs array must contain at least 1 entry
- **Batch size**: Maximum 100 log entries per request
- **Level validation**: Log level must be one of: DEBUG, INFO, WARNING, ERROR, CRITICAL

#### Payload Size Protection
- **Maximum size**: 1 MB per request
- **Purpose**: Prevents excessive memory usage and stream pollution
- **Response**: Returns HTTP 413 if payload exceeds limit

### Validation Responses

When validation fails, the service returns descriptive HTTP error codes:

- `401 Unauthorized`: Missing API key
- `403 Forbidden`: Invalid API key
- `413 Request Entity Too Large`: Payload exceeds size limit
- `422 Unprocessable Entity`: Validation errors (invalid machine_id, missing data, etc.)
- `500 Internal Server Error`: Redis connection or unexpected errors

All failures are logged with details for troubleshooting and security monitoring.

## API Endpoints

### Health Check
```bash
GET /health
```

Returns the service health status and Redis connectivity.

### Ingest Metrics
```bash
POST /api/v1/ingest/metrics
Headers:
  X-API-Key: your_api_key
  Content-Type: application/json

Body:
{
  "machine_id": "server-prod-01",
  "timestamp": 1708531200.0,
  "metrics": {
    "cpu_percent": 45.2,
    "memory_percent": 67.8,
    "disk_percent": 52.3,
    "network_bytes_sent": 1024000,
    "network_bytes_recv": 2048000
  }
}
```

### Ingest Logs
```bash
POST /api/v1/ingest/logs
Headers:
  X-API-Key: your_api_key
  Content-Type: application/json

Body:
{
  "machine_id": "server-prod-01",
  "timestamp": 1708531200.0,
  "logs": [
    {
      "level": "ERROR",
      "message": "Failed to connect to database",
      "source": "db_connector",
      "additional_data": {"retry_count": 3}
    }
  ]
}
```

### Stream Information
```bash
GET /api/v1/streams/info
Headers:
  X-API-Key: your_api_key
```

Returns information about Redis Streams (length, last ID, etc.)

## API Documentation

Once the service is running, access the interactive API documentation:

- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc

## Testing the Service

### Automated Validation Tests

Run the comprehensive test suite to verify all validation features:

```bash
# Install requests if not already installed
pip install requests

# Run the test suite
python test_validation.py
```

The test suite validates:
- ✓ Valid metrics and logs ingestion
- ✗ Missing/invalid API keys
- ✗ Invalid machine_id formats (empty, too short, special characters)
- ✗ Empty metrics/logs data
- ✗ Batch size limits
- ✓ Various valid machine_id formats

**Expected output**: All tests should pass with clear success/failure indicators showing how validation works.

### Using curl

```bash
# Health check
curl http://localhost:8000/health

# Ingest metrics
curl -X POST http://localhost:8000/api/v1/ingest/metrics \
  -H "X-API-Key: demo_key_12345" \
  -H "Content-Type: application/json" \
  -d '{
    "machine_id": "test-machine-01",
    "metrics": {
      "cpu_percent": 45.2,
      "memory_percent": 67.8,
      "disk_percent": 52.3
    }
  }'

# Ingest logs
curl -X POST http://localhost:8000/api/v1/ingest/logs \
  -H "X-API-Key: demo_key_12345" \
  -H "Content-Type: application/json" \
  -d '{
    "machine_id": "test-machine-01",
    "logs": [{
      "level": "INFO",
      "message": "Test log message",
      "source": "test_component"
    }]
  }'
```

### Using Python

```python
import requests

API_URL = "http://localhost:8000"
API_KEY = "demo_key_12345"
HEADERS = {"X-API-Key": API_KEY}

# Ingest metrics
response = requests.post(
    f"{API_URL}/api/v1/ingest/metrics",
    headers=HEADERS,
    json={
        "machine_id": "test-machine-01",
        "metrics": {
            "cpu_percent": 45.2,
            "memory_percent": 67.8,
            "disk_percent": 52.3
        }
    }
)
print(response.json())
```

## Redis Streams Structure

### Metrics Stream (`aiops:metrics`)
```json
{
  "machine_id": "server-prod-01",
  "client_timestamp": 1708531200.0,
  "server_timestamp": 1708531201.5,
  "metrics": {
    "cpu_percent": 45.2,
    "memory_percent": 67.8,
    "disk_percent": 52.3
  },
  "ingested_at": "2026-02-21T10:30:00.000000"
}
```

### Logs Stream (`aiops:logs`)
```json
{
  "machine_id": "server-prod-01",
  "client_timestamp": 1708531200.0,
  "server_timestamp": 1708531201.5,
  "logs": [
    {
      "level": "ERROR",
      "message": "Connection timeout",
      "source": "api_client"
    }
  ],
  "log_count": 1,
  "ingested_at": "2026-02-21T10:30:00.000000"
}
```

## Configuration Options

| Variable | Default | Description |
|----------|---------|-------------|
| `APP_NAME` | AIOps Ingestion Service | Application name |
| `HOST` | 0.0.0.0 | Bind host address |
| `PORT` | 8000 | Bind port |
| `DEBUG` | false | Enable debug mode |
| `API_KEYS` | - | Comma-separated valid API keys |
| `REDIS_HOST` | localhost | Redis server host |
| `REDIS_PORT` | 6379 | Redis server port |
| `REDIS_DB` | 0 | Redis database number |
| `REDIS_PASSWORD` | - | Redis password (optional) |
| `METRICS_STREAM_NAME` | aiops:metrics | Metrics stream name |
| `LOGS_STREAM_NAME` | aiops:logs | Logs stream name |
| `STREAM_MAXLEN` | 10000 | Max stream length |

## Production Deployment

### Security Considerations

1. **Use Strong API Keys**: Generate cryptographically secure keys (32+ characters, random)
   ```bash
   # Generate secure API keys
   python -c "import secrets; print(secrets.token_urlsafe(32))"
   ```
2. **REQUIRED: Configure API Keys**: Never run in production without API keys configured
3. **Monitor Logs**: Review authentication failure logs regularly for security incidents
4. **Enable HTTPS**: Use a reverse proxy (nginx, Caddy) with SSL/TLS
5. **Rate Limiting**: Implement rate limiting at reverse proxy level to prevent abuse
6. **Firewall Rules**: Restrict access to trusted networks/IP ranges
7. **Redis Security**: Enable Redis password authentication and bind to localhost
8. **Input Validation**: Built-in validation prevents stream pollution (machine_id format, payload size)
9. **Audit Trail**: All requests are logged with client IP, machine_id, and timestamps

### Running with Gunicorn

```bash
pip install gunicorn
gunicorn main:app -w 4 -k uvicorn.workers.UvicornWorker --bind 0.0.0.0:8000
```

### Docker Deployment

```dockerfile
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
```

## Monitoring Downstream Consumers

To consume data from Redis Streams (for ML pipeline or other processors):

```python
import redis
import json

r = redis.Redis(host='localhost', port=6379, decode_responses=False)

# Create consumer group (run once)
try:
    r.xgroup_create('aiops:metrics', 'ml-processor', id='0')
except:
    pass

# Consume messages
while True:
    messages = r.xreadgroup(
        'ml-processor',
        'consumer-1',
        {'aiops:metrics': '>'},
        count=10,
        block=1000
    )
    
    for stream, entries in messages:
        for entry_id, data in entries:
            payload = json.loads(data[b'payload'])
            print(f"Received: {payload}")
            
            # Process the data...
            
            # Acknowledge message
            r.xack('aiops:metrics', 'ml-processor', entry_id)
```

## Troubleshooting

### Redis Connection Failed
- Ensure Redis is running: `redis-cli ping`
- Check Redis host/port configuration
- Verify firewall settings

### API Key Errors
- Verify `API_KEYS` is set in `.env`
- Ensure the header is `X-API-Key` (case-sensitive)
- Check for extra spaces in key values

### High Latency
- Monitor Redis performance
- Check network connectivity
- Consider increasing Redis max memory
- Scale horizontally with multiple backend instances

## License

MIT License - See LICENSE file for details
