"""
AIOps Backend Service - Central Ingestion and Routing Layer

This FastAPI service acts as a high-throughput, low-latency gateway between
monitoring agents and the ML pipeline. It validates incoming data, attaches
server-side timestamps, and publishes to Redis Streams for async processing.
"""
import json
import time
import logging
import sys
import re
from datetime import datetime
from typing import Dict, Any, List, Optional
from contextlib import asynccontextmanager

import redis
from fastapi import FastAPI, HTTPException, Header, status, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, validator

from config import settings

# ============================================================================
# Logging Configuration
# ============================================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("aiops.backend")


# ============================================================================
# Pydantic Models for Request/Response Validation
# ============================================================================

class MetricData(BaseModel):
    """Schema for system metrics data."""
    cpu_percent: Optional[float] = Field(None, ge=0, le=100, description="CPU usage percentage")
    memory_percent: Optional[float] = Field(None, ge=0, le=100, description="Memory usage percentage")
    disk_percent: Optional[float] = Field(None, ge=0, le=100, description="Disk usage percentage")
    network_bytes_sent: Optional[int] = Field(None, ge=0, description="Network bytes sent")
    network_bytes_recv: Optional[int] = Field(None, ge=0, description="Network bytes received")
    custom_metrics: Optional[Dict[str, Any]] = Field(None, description="Additional custom metrics")
    
    class Config:
        json_schema_extra = {
            "example": {
                "cpu_percent": 45.2,
                "memory_percent": 67.8,
                "disk_percent": 52.3,
                "network_bytes_sent": 1024000,
                "network_bytes_recv": 2048000,
                "custom_metrics": {"temperature": 65.5}
            }
        }


class LogData(BaseModel):
    """Schema for log data."""
    level: str = Field(..., description="Log level (INFO, WARNING, ERROR, CRITICAL)")
    message: str = Field(..., min_length=1, max_length=10000, description="Log message")
    source: Optional[str] = Field(None, description="Log source/component")
    additional_data: Optional[Dict[str, Any]] = Field(None, description="Additional log context")
    
    @validator('level')
    def validate_level(cls, v):
        valid_levels = {'DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'}
        if v.upper() not in valid_levels:
            raise ValueError(f"Level must be one of {valid_levels}")
        return v.upper()
    
    class Config:
        json_schema_extra = {
            "example": {
                "level": "ERROR",
                "message": "Failed to connect to database",
                "source": "db_connector",
                "additional_data": {"retry_count": 3, "error_code": "CONN_TIMEOUT"}
            }
        }


class MetricsRequest(BaseModel):
    """Request schema for metrics ingestion."""
    machine_id: str = Field(..., min_length=1, max_length=255, description="Unique machine identifier")
    timestamp: Optional[float] = Field(None, description="Client-side timestamp (Unix epoch)")
    metrics: MetricData
    
    class Config:
        json_schema_extra = {
            "example": {
                "machine_id": "server-prod-01",
                "timestamp": 1708531200.0,
                "metrics": {
                    "cpu_percent": 45.2,
                    "memory_percent": 67.8,
                    "disk_percent": 52.3
                }
            }
        }


class LogsRequest(BaseModel):
    """Request schema for logs ingestion."""
    machine_id: str = Field(..., min_length=1, max_length=255, description="Unique machine identifier")
    timestamp: Optional[float] = Field(None, description="Client-side timestamp (Unix epoch)")
    logs: List[LogData] = Field(..., min_items=1, max_items=100, description="Batch of log entries")
    
    class Config:
        json_schema_extra = {
            "example": {
                "machine_id": "server-prod-01",
                "timestamp": 1708531200.0,
                "logs": [
                    {
                        "level": "ERROR",
                        "message": "Connection timeout",
                        "source": "api_client"
                    }
                ]
            }
        }


class NetworkRequest(BaseModel):
    """Request schema for network security event ingestion."""
    machine_id: str = Field(..., min_length=1, max_length=255)
    timestamp: Optional[float] = Field(None)
    network_events: List[Dict[str, Any]] = Field(default_factory=list)


class IngestionResponse(BaseModel):
    """Standard response for successful ingestion."""
    status: str = "success"
    message: str
    stream_id: str
    server_timestamp: float


# ============================================================================
# Redis Connection Management
# ============================================================================

class RedisManager:
    """Manages Redis connection and stream operations."""
    
    def __init__(self):
        self.client: Optional[redis.Redis] = None
    
    def connect(self):
        """Establish connection to Redis."""
        try:
            logger.info(f"Connecting to Redis at {settings.redis_host}:{settings.redis_port}...")
            self.client = redis.Redis(
                host=settings.redis_host,
                port=settings.redis_port,
                db=settings.redis_db,
                password=settings.redis_password if settings.redis_password else None,
                decode_responses=settings.redis_decode_responses,
                socket_connect_timeout=5,
                socket_keepalive=True,
                health_check_interval=30
            )
            # Test connection
            self.client.ping()
            logger.info(f"✓ Connected to Redis at {settings.redis_host}:{settings.redis_port}")
        except redis.ConnectionError as e:
            logger.error(f"✗ Failed to connect to Redis: {e}")
            raise
    
    def disconnect(self):
        """Close Redis connection."""
        if self.client:
            self.client.close()
            logger.info("✓ Redis connection closed")
    
    def publish_to_stream(self, stream_name: str, data: Dict[str, Any]) -> str:
        """
        Publish data to Redis Stream.
        
        Args:
            stream_name: Name of the Redis stream
            data: Data to publish (will be serialized to JSON)
        
        Returns:
            Stream entry ID
        """
        if not self.client:
            raise RuntimeError("Redis client not connected")
        
        # Serialize data to JSON string for storage
        serialized_data = {"payload": json.dumps(data)}
        
        # Add to stream with max length constraint
        stream_id = self.client.xadd(
            stream_name,
            serialized_data,
            maxlen=settings.stream_maxlen,
            approximate=True
        )
        
        return stream_id.decode('utf-8') if isinstance(stream_id, bytes) else stream_id
    
    def health_check(self) -> bool:
        """Check if Redis connection is healthy."""
        try:
            return self.client.ping() if self.client else False
        except:
            return False


# Global Redis manager instance
redis_manager = RedisManager()


# ============================================================================
# FastAPI Application Setup
# ============================================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application lifecycle - startup and shutdown."""
    # Startup
    print(f"\n{'='*60}")
    print(f"Starting {settings.app_name} v{settings.app_version}")
    print(f"{'='*60}")
    
    # Display security configuration
    valid_keys_count = len(settings.valid_api_keys)
    if valid_keys_count > 0:
        logger.info(f"🔒 Security: {valid_keys_count} API key(s) configured")
    else:
        logger.warning("⚠️  Security: No API keys configured - DEVELOPMENT MODE")
    
    # Display validation rules
    logger.info(f"📋 Validation Rules:")
    logger.info(f"   - machine_id: {MIN_MACHINE_ID_LENGTH}-{MAX_MACHINE_ID_LENGTH} chars, alphanumeric")
    logger.info(f"   - Max payload size: {MAX_PAYLOAD_SIZE_BYTES / 1024 / 1024:.1f} MB")
    logger.info(f"   - Max custom metrics: {MAX_CUSTOM_METRICS_COUNT}")
    logger.info(f"   - Max logs per batch: {MAX_LOGS_BATCH_SIZE}")
    
    redis_manager.connect()
    
    logger.info(f"🌐 Listening on {settings.host}:{settings.port}")
    logger.info(f"📊 Metrics Stream: {settings.metrics_stream_name}")
    logger.info(f"📝 Logs Stream: {settings.logs_stream_name}")
    logger.info(f"📚 API Documentation: http://{settings.host}:{settings.port}/docs")
    print(f"{'='*60}\n")
    
    yield
    
    # Shutdown
    print("\nShutting down...")
    redis_manager.disconnect()


app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description="High-throughput ingestion gateway for AIOps platform",
    lifespan=lifespan
)


# ============================================================================
# Authentication & Security
# ============================================================================

def verify_api_key(x_api_key: Optional[str] = Header(None), client_ip: str = "unknown") -> str:
    """
    STRICT API key validation with comprehensive logging.
    
    Args:
        x_api_key: API key from X-API-Key header
        client_ip: Client IP address for audit logging
    
    Returns:
        Validated API key
    
    Raises:
        HTTPException: If API key is missing or invalid
    """
    # Check if API key is present
    if not x_api_key:
        logger.warning(f"Authentication failed: Missing API key | Client IP: {client_ip}")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing API key. Include X-API-Key header.",
            headers={"WWW-Authenticate": "ApiKey"}
        )
    
    # Get valid keys from configuration
    valid_keys = settings.valid_api_keys
    
    # Development mode warning
    if not valid_keys:
        logger.warning(
            f"⚠️  SECURITY WARNING: No API keys configured - accepting all requests | "
            f"Client IP: {client_ip} | Key provided: {x_api_key[:10]}..."
        )
        return x_api_key
    
    # STRICT validation: Check against allowed keys
    if x_api_key not in valid_keys:
        # Log the failure with partial key for security audit
        masked_key = f"{x_api_key[:4]}...{x_api_key[-4:]}" if len(x_api_key) > 8 else "***"
        logger.error(
            f"Authentication failed: Invalid API key | "
            f"Client IP: {client_ip} | "
            f"Key: {masked_key} | "
            f"Valid keys count: {len(valid_keys)}"
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid API key. Access denied.",
            headers={"WWW-Authenticate": "ApiKey"}
        )
    
    # Success - log for audit trail
    logger.info(f"Authentication successful | Client IP: {client_ip}")
    return x_api_key


# ============================================================================
# Input Validation Functions
# ============================================================================

# Validation constants
MAX_MACHINE_ID_LENGTH = 255
MIN_MACHINE_ID_LENGTH = 3
MAX_PAYLOAD_SIZE_BYTES = 1024 * 1024  # 1 MB per request
MAX_CUSTOM_METRICS_COUNT = 50
MAX_LOGS_BATCH_SIZE = 100
MACHINE_ID_PATTERN = re.compile(r'^[a-zA-Z0-9][a-zA-Z0-9._-]*$')


def validate_machine_id(machine_id: str) -> None:
    """
    Validate machine_id to prevent garbage data in Redis streams.
    
    Rules:
    - Must be present (non-empty)
    - Length between 3-255 characters
    - Alphanumeric with allowed special chars: . _ -
    - Must start with alphanumeric character
    
    Args:
        machine_id: Machine identifier from request
    
    Raises:
        HTTPException: If validation fails
    """
    # Check if present
    if not machine_id or not machine_id.strip():
        logger.error("Validation failed: machine_id is empty or whitespace")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="machine_id must not be empty"
        )
    
    # Check length
    if len(machine_id) < MIN_MACHINE_ID_LENGTH:
        logger.error(f"Validation failed: machine_id too short | Length: {len(machine_id)}")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"machine_id must be at least {MIN_MACHINE_ID_LENGTH} characters"
        )
    
    if len(machine_id) > MAX_MACHINE_ID_LENGTH:
        logger.error(f"Validation failed: machine_id too long | Length: {len(machine_id)}")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"machine_id must not exceed {MAX_MACHINE_ID_LENGTH} characters"
        )
    
    # Check format (alphanumeric with . _ -, must start with alphanumeric)
    if not MACHINE_ID_PATTERN.match(machine_id):
        logger.error(f"Validation failed: Invalid machine_id format | machine_id: {machine_id}")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="machine_id must contain only alphanumeric characters, dots, underscores, or hyphens, and start with alphanumeric"
        )
    
    logger.debug(f"machine_id validated: {machine_id}")


def validate_metrics_data(metrics: MetricData) -> None:
    """
    Validate metrics data to prevent pollution.
    
    Rules:
    - At least one metric must be provided
    - Custom metrics count must not exceed limit
    
    Args:
        metrics: Metrics data object
    
    Raises:
        HTTPException: If validation fails
    """
    # Check if at least one metric is provided
    has_data = any([
        metrics.cpu_percent is not None,
        metrics.memory_percent is not None,
        metrics.disk_percent is not None,
        metrics.network_bytes_sent is not None,
        metrics.network_bytes_recv is not None,
        metrics.custom_metrics
    ])
    
    if not has_data:
        logger.error("Validation failed: No metrics data provided")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="At least one metric must be provided"
        )
    
    # Validate custom metrics count
    if metrics.custom_metrics and len(metrics.custom_metrics) > MAX_CUSTOM_METRICS_COUNT:
        logger.error(f"Validation failed: Too many custom metrics | Count: {len(metrics.custom_metrics)}")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"custom_metrics must not exceed {MAX_CUSTOM_METRICS_COUNT} entries"
        )
    
    logger.debug("Metrics data validated")


def validate_logs_data(logs: List[LogData]) -> None:
    """
    Validate logs data to prevent pollution.
    
    Rules:
    - Logs list must not be empty
    - Must not exceed batch size limit
    
    Args:
        logs: List of log entries
    
    Raises:
        HTTPException: If validation fails
    """
    if not logs:
        logger.error("Validation failed: Empty logs array")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="logs array must not be empty"
        )
    
    if len(logs) > MAX_LOGS_BATCH_SIZE:
        logger.error(f"Validation failed: Too many logs in batch | Count: {len(logs)}")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"logs batch must not exceed {MAX_LOGS_BATCH_SIZE} entries"
        )
    
    logger.debug(f"Logs data validated | Count: {len(logs)}")


def validate_payload_size(payload: Dict[str, Any], payload_type: str) -> None:
    """
    Validate payload size to prevent excessive memory usage and stream pollution.
    
    Args:
        payload: The payload dictionary to validate
        payload_type: Type of payload (for logging: 'metrics' or 'logs')
    
    Raises:
        HTTPException: If payload exceeds size limit
    """
    # Calculate approximate payload size in bytes
    payload_json = json.dumps(payload)
    payload_size = len(payload_json.encode('utf-8'))
    
    if payload_size > MAX_PAYLOAD_SIZE_BYTES:
        logger.error(
            f"Validation failed: Payload too large | "
            f"Type: {payload_type} | "
            f"Size: {payload_size} bytes | "
            f"Limit: {MAX_PAYLOAD_SIZE_BYTES} bytes"
        )
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"Payload size ({payload_size} bytes) exceeds maximum allowed ({MAX_PAYLOAD_SIZE_BYTES} bytes)"
        )
    
    logger.debug(f"Payload size validated | Type: {payload_type} | Size: {payload_size} bytes")


# ============================================================================
# API Endpoints
# ============================================================================

@app.get("/")
async def root():
    """Root endpoint - service information."""
    return {
        "service": settings.app_name,
        "version": settings.app_version,
        "status": "operational",
        "endpoints": {
            "metrics": "/api/v1/ingest/metrics",
            "logs": "/api/v1/ingest/logs",
            "health": "/health"
        }
    }


@app.get("/health")
async def health_check():
    """Health check endpoint for monitoring."""
    redis_healthy = redis_manager.health_check()
    
    if not redis_healthy:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "unhealthy",
                "redis": "disconnected",
                "timestamp": time.time()
            }
        )
    
    return {
        "status": "healthy",
        "redis": "connected",
        "timestamp": time.time()
    }


@app.post("/api/v1/ingest/metrics", response_model=IngestionResponse, status_code=status.HTTP_201_CREATED)
async def ingest_metrics(
    request: MetricsRequest,
    req: Request,
    api_key: str = Header(..., alias="X-API-Key")
):
    """
    Ingest system metrics from monitoring agents.
    
    This endpoint receives metrics data, validates the API key, attaches a
    server-side timestamp, and publishes to Redis Stream for async processing.
    
    Validation includes:
    - API key authentication (strict)
    - machine_id format and length
    - Metrics data presence
    - Payload size limits
    """
    # Get client IP for audit logging
    client_ip = req.client.host if req.client else "unknown"
    
    # STRICT API key verification with logging
    verify_api_key(api_key, client_ip)
    
    # Validate machine_id
    validate_machine_id(request.machine_id)
    
    # Validate metrics data
    validate_metrics_data(request.metrics)
    
    # Attach server-side timestamp for consistency
    server_timestamp = time.time()
    
    # Construct payload with server timestamp
    payload = {
        "machine_id": request.machine_id,
        "client_timestamp": request.timestamp,
        "server_timestamp": server_timestamp,
        "metrics": request.metrics.model_dump(exclude_none=True),
        "ingested_at": datetime.utcnow().isoformat()
    }
    
    # Validate payload size before publishing
    validate_payload_size(payload, "metrics")
    
    try:
        # Publish to Redis Stream
        stream_id = redis_manager.publish_to_stream(
            settings.metrics_stream_name,
            payload
        )
        
        logger.info(
            f"Metrics ingested | machine_id: {request.machine_id} | "
            f"stream_id: {stream_id} | client_ip: {client_ip}"
        )
        
        return IngestionResponse(
            status="success",
            message="Metrics ingested successfully",
            stream_id=stream_id,
            server_timestamp=server_timestamp
        )
    
    except Exception as e:
        logger.error(
            f"Failed to publish metrics | machine_id: {request.machine_id} | "
            f"error: {str(e)} | client_ip: {client_ip}"
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to publish to Redis Stream: {str(e)}"
        )


@app.post("/api/v1/ingest/logs", response_model=IngestionResponse, status_code=status.HTTP_201_CREATED)
async def ingest_logs(
    request: LogsRequest,
    req: Request,
    api_key: str = Header(..., alias="X-API-Key")
):
    """
    Ingest log data from monitoring agents.
    
    This endpoint receives log entries, validates the API key, attaches a
    server-side timestamp, and publishes to Redis Stream for async processing.
    
    Validation includes:
    - API key authentication (strict)
    - machine_id format and length
    - Logs data presence and batch size
    - Payload size limits
    """
    # Get client IP for audit logging
    client_ip = req.client.host if req.client else "unknown"
    
    # STRICT API key verification with logging
    verify_api_key(api_key, client_ip)
    
    # Validate machine_id
    validate_machine_id(request.machine_id)
    
    # Validate logs data
    validate_logs_data(request.logs)
    
    # Attach server-side timestamp for consistency
    server_timestamp = time.time()
    
    # Construct payload with server timestamp
    payload = {
        "machine_id": request.machine_id,
        "client_timestamp": request.timestamp,
        "server_timestamp": server_timestamp,
        "logs": [log.model_dump() for log in request.logs],
        "log_count": len(request.logs),
        "ingested_at": datetime.utcnow().isoformat()
    }
    
    # Validate payload size before publishing
    validate_payload_size(payload, "logs")
    
    try:
        # Publish to Redis Stream
        stream_id = redis_manager.publish_to_stream(
            settings.logs_stream_name,
            payload
        )
        
        logger.info(
            f"Logs ingested | machine_id: {request.machine_id} | "
            f"log_count: {len(request.logs)} | stream_id: {stream_id} | client_ip: {client_ip}"
        )
        
        return IngestionResponse(
            status="success",
            message=f"{len(request.logs)} log(s) ingested successfully",
            stream_id=stream_id,
            server_timestamp=server_timestamp
        )
    
    except Exception as e:
        logger.error(
            f"Failed to publish logs | machine_id: {request.machine_id} | "
            f"error: {str(e)} | client_ip: {client_ip}"
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to publish to Redis Stream: {str(e)}"
        )


@app.post("/api/v1/ingest/network", response_model=IngestionResponse, status_code=status.HTTP_201_CREATED)
async def ingest_network(
    request: NetworkRequest,
    req: Request,
    api_key: str = Header(..., alias="X-API-Key")
):
    """
    Ingest network security telemetry from monitoring agents.

    Validates the API key, attaches a server-side timestamp, and publishes
    to the aiops:network Redis Stream for downstream processing.
    """
    client_ip = req.client.host if req.client else "unknown"
    verify_api_key(api_key, client_ip)
    validate_machine_id(request.machine_id)

    server_timestamp = time.time()

    payload = {
        "machine_id": request.machine_id,
        "client_timestamp": request.timestamp,
        "server_timestamp": server_timestamp,
        "network_events": request.network_events,
        "event_count": len(request.network_events),
        "ingested_at": datetime.utcnow().isoformat(),
    }

    validate_payload_size(payload, "network")

    try:
        stream_id = redis_manager.publish_to_stream(
            settings.network_stream_name, payload
        )
        logger.info(
            f"Network events ingested | machine_id: {request.machine_id} | "
            f"event_count: {len(request.network_events)} | stream_id: {stream_id}"
        )
        return IngestionResponse(
            status="success",
            message=f"{len(request.network_events)} network event(s) ingested",
            stream_id=stream_id,
            server_timestamp=server_timestamp,
        )
    except Exception as e:
        logger.error(f"Failed to publish network events | machine_id: {request.machine_id} | error: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to publish to Redis Stream: {str(e)}",
        )


@app.get("/api/v1/streams/info")
async def stream_info(req: Request, api_key: str = Header(..., alias="X-API-Key")):
    """Get information about Redis Streams."""
    client_ip = req.client.host if req.client else "unknown"
    verify_api_key(api_key, client_ip)
    
    try:
        metrics_info = redis_manager.client.xinfo_stream(settings.metrics_stream_name)
        logs_info = redis_manager.client.xinfo_stream(settings.logs_stream_name)
        
        return {
            "metrics_stream": {
                "name": settings.metrics_stream_name,
                "length": metrics_info.get('length', 0),
                "last_generated_id": metrics_info.get('last-generated-id', 'N/A')
            },
            "logs_stream": {
                "name": settings.logs_stream_name,
                "length": logs_info.get('length', 0),
                "last_generated_id": logs_info.get('last-generated-id', 'N/A')
            }
        }
    except redis.ResponseError:
        # Streams don't exist yet
        return {
            "metrics_stream": {
                "name": settings.metrics_stream_name,
                "length": 0,
                "status": "not_created"
            },
            "logs_stream": {
                "name": settings.logs_stream_name,
                "length": 0,
                "status": "not_created"
            }
        }


# ============================================================================
# Error Handlers
# ============================================================================

@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    """Custom handler for HTTP exceptions."""
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": exc.detail,
            "status_code": exc.status_code,
            "timestamp": time.time()
        }
    )


@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    """Custom handler for unexpected exceptions."""
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "Internal server error",
            "detail": str(exc) if settings.debug else "An unexpected error occurred",
            "timestamp": time.time()
        }
    )


# ============================================================================
# Application Entry Point
# ============================================================================

if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        reload=settings.debug,
        log_level="info"
    )
