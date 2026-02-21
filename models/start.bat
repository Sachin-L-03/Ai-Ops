@echo off
REM Startup script for Anomaly Detection Service (Windows)

echo ==================================================
echo AIOps Anomaly Detection Service
echo ==================================================
echo.

REM Check if Python is installed
python --version >nul 2>&1
if errorlevel 1 (
    echo ❌ Python is not installed
    exit /b 1
)

echo ✓ Python found

REM Check if config exists
if not exist "config.json" (
    echo ⚠️  config.json not found
    echo 📝 Creating from example...
    copy config.json.example config.json
    echo ✅ Config file created. Please edit config.json with your settings.
    exit /b 0
)

echo ✓ Configuration file found

REM Check if Redis is accessible (optional check)
echo 🔍 Checking Redis connection...
python -c "import redis; r = redis.Redis(host='localhost', port=6379); r.ping(); print('✓ Redis is accessible')" 2>nul || echo ⚠️  Redis connection check failed (service will retry on startup)

REM Check if virtual environment exists
if not exist "venv\" (
    echo.
    echo 📦 Virtual environment not found. Creating...
    python -m venv venv
    echo ✅ Virtual environment created
)

REM Activate virtual environment
echo 🔧 Activating virtual environment...
call venv\Scripts\activate.bat

REM Install/upgrade dependencies
echo 📦 Installing dependencies...
python -m pip install -q --upgrade pip
pip install -q -r requirements.txt

echo.
echo 🚀 Starting Anomaly Detection Service...
echo ==================================================
echo.

REM Run the service
python anomaly_service.py
