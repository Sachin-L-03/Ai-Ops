@echo off
REM Start script for RCA Service on Windows

echo ==========================================
echo  RCA Service - Startup Script
echo ==========================================
echo.

REM Check if config.json exists
if not exist config.json (
    echo ERROR: config.json not found!
    echo Please copy config.json.example to config.json and set your API key.
    echo.
    pause
    exit /b 1
)

REM Check if Python is available
python --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Python is not installed or not in PATH
    pause
    exit /b 1
)

echo Starting RCA Service...
echo.
echo Press Ctrl+C to stop the service
echo.

python rca_service.py

pause
