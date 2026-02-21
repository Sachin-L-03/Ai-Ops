"""
Test script to demonstrate validation features of the AIOps backend.

Run the backend server first, then execute this script to see validation in action.
"""
import requests
import json
from typing import Dict, Any


API_URL = "http://localhost:8000"
VALID_API_KEY = "demo_key_12345"  # Update with your API key from .env
HEADERS = {"X-API-Key": VALID_API_KEY, "Content-Type": "application/json"}


def print_response(test_name: str, response: requests.Response):
    """Pretty print test results."""
    print(f"\n{'='*60}")
    print(f"TEST: {test_name}")
    print(f"{'='*60}")
    print(f"Status Code: {response.status_code}")
    print(f"Response: {json.dumps(response.json(), indent=2)}")


def test_1_valid_metrics():
    """Test 1: Valid metrics ingestion (should succeed)."""
    payload = {
        "machine_id": "server-prod-01",
        "metrics": {
            "cpu_percent": 45.2,
            "memory_percent": 67.8,
            "disk_percent": 52.3
        }
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers=HEADERS,
        json=payload
    )
    print_response("Valid Metrics Ingestion", response)
    assert response.status_code == 201, "Expected 201 Created"


def test_2_missing_api_key():
    """Test 2: Missing API key (should fail with 401)."""
    payload = {
        "machine_id": "server-test-01",
        "metrics": {"cpu_percent": 50.0}
    }
    
    # Don't include API key header
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers={"Content-Type": "application/json"},
        json=payload
    )
    print_response("Missing API Key", response)
    assert response.status_code == 401, "Expected 401 Unauthorized"


def test_3_invalid_api_key():
    """Test 3: Invalid API key (should fail with 403)."""
    payload = {
        "machine_id": "server-test-01",
        "metrics": {"cpu_percent": 50.0}
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers={"X-API-Key": "invalid_key_xyz", "Content-Type": "application/json"},
        json=payload
    )
    print_response("Invalid API Key", response)
    assert response.status_code == 403, "Expected 403 Forbidden"


def test_4_invalid_machine_id_empty():
    """Test 4: Empty machine_id (should fail with 422)."""
    payload = {
        "machine_id": "",
        "metrics": {"cpu_percent": 50.0}
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers=HEADERS,
        json=payload
    )
    print_response("Empty machine_id", response)
    assert response.status_code == 422, "Expected 422 Unprocessable Entity"


def test_5_invalid_machine_id_too_short():
    """Test 5: machine_id too short (should fail with 422)."""
    payload = {
        "machine_id": "ab",  # Only 2 characters
        "metrics": {"cpu_percent": 50.0}
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers=HEADERS,
        json=payload
    )
    print_response("machine_id Too Short", response)
    assert response.status_code == 422, "Expected 422 Unprocessable Entity"


def test_6_invalid_machine_id_special_chars():
    """Test 6: machine_id with invalid special characters (should fail with 422)."""
    payload = {
        "machine_id": "server@prod#01",  # @ and # not allowed
        "metrics": {"cpu_percent": 50.0}
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers=HEADERS,
        json=payload
    )
    print_response("machine_id Invalid Format", response)
    assert response.status_code == 422, "Expected 422 Unprocessable Entity"


def test_7_no_metrics_data():
    """Test 7: No metrics data provided (should fail with 422)."""
    payload = {
        "machine_id": "server-test-01",
        "metrics": {}  # Empty metrics
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/metrics",
        headers=HEADERS,
        json=payload
    )
    print_response("No Metrics Data", response)
    assert response.status_code == 422, "Expected 422 Unprocessable Entity"


def test_8_valid_logs():
    """Test 8: Valid logs ingestion (should succeed)."""
    payload = {
        "machine_id": "server-prod-01",
        "logs": [
            {
                "level": "INFO",
                "message": "Application started successfully",
                "source": "main"
            },
            {
                "level": "ERROR",
                "message": "Database connection timeout",
                "source": "db_connector"
            }
        ]
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/logs",
        headers=HEADERS,
        json=payload
    )
    print_response("Valid Logs Ingestion", response)
    assert response.status_code == 201, "Expected 201 Created"


def test_9_empty_logs_array():
    """Test 9: Empty logs array (should fail with 422)."""
    payload = {
        "machine_id": "server-test-01",
        "logs": []  # Empty logs array
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/logs",
        headers=HEADERS,
        json=payload
    )
    print_response("Empty Logs Array", response)
    assert response.status_code == 422, "Expected 422 Unprocessable Entity"


def test_10_too_many_logs():
    """Test 10: Too many logs in batch (should fail with 422)."""
    # Create 101 log entries (exceeds limit of 100)
    logs = [
        {"level": "INFO", "message": f"Log message {i}", "source": "test"}
        for i in range(101)
    ]
    
    payload = {
        "machine_id": "server-test-01",
        "logs": logs
    }
    
    response = requests.post(
        f"{API_URL}/api/v1/ingest/logs",
        headers=HEADERS,
        json=payload
    )
    print_response("Too Many Logs", response)
    assert response.status_code == 422, "Expected 422 Unprocessable Entity"


def test_11_valid_machine_id_formats():
    """Test 11: Various valid machine_id formats (should all succeed)."""
    valid_ids = [
        "server-prod-01",
        "web.server_1",
        "db001",
        "APP-SERVER-123",
        "node_001.cluster_1",
        "srv-001-az-west-2"
    ]
    
    print(f"\n{'='*60}")
    print("TEST: Valid machine_id Formats")
    print(f"{'='*60}")
    
    for machine_id in valid_ids:
        payload = {
            "machine_id": machine_id,
            "metrics": {"cpu_percent": 50.0}
        }
        
        response = requests.post(
            f"{API_URL}/api/v1/ingest/metrics",
            headers=HEADERS,
            json=payload
        )
        
        status = "✓ PASS" if response.status_code == 201 else "✗ FAIL"
        print(f"{status} | machine_id: {machine_id} | Status: {response.status_code}")


def run_all_tests():
    """Run all validation tests."""
    print("\n" + "="*60)
    print("AIOps Backend Validation Test Suite")
    print("="*60)
    print(f"Target: {API_URL}")
    print(f"API Key: {VALID_API_KEY[:10]}...")
    print("="*60)
    
    tests = [
        ("Valid Metrics", test_1_valid_metrics),
        ("Missing API Key", test_2_missing_api_key),
        ("Invalid API Key", test_3_invalid_api_key),
        ("Empty machine_id", test_4_invalid_machine_id_empty),
        ("machine_id Too Short", test_5_invalid_machine_id_too_short),
        ("Invalid machine_id Format", test_6_invalid_machine_id_special_chars),
        ("No Metrics Data", test_7_no_metrics_data),
        ("Valid Logs", test_8_valid_logs),
        ("Empty Logs Array", test_9_empty_logs_array),
        ("Too Many Logs", test_10_too_many_logs),
        ("Valid machine_id Formats", test_11_valid_machine_id_formats),
    ]
    
    passed = 0
    failed = 0
    
    for test_name, test_func in tests:
        try:
            test_func()
            passed += 1
            print(f"\n✓ {test_name} PASSED")
        except AssertionError as e:
            failed += 1
            print(f"\n✗ {test_name} FAILED: {e}")
        except requests.exceptions.ConnectionError:
            print(f"\n✗ Cannot connect to {API_URL}")
            print("Make sure the backend server is running (python main.py)")
            return
        except Exception as e:
            failed += 1
            print(f"\n✗ {test_name} ERROR: {e}")
    
    print(f"\n{'='*60}")
    print(f"Test Results: {passed} passed, {failed} failed")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    run_all_tests()
