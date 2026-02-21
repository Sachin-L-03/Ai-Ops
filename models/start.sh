#!/bin/bash
# Startup script for Anomaly Detection Service

echo "=================================================="
echo "AIOps Anomaly Detection Service"
echo "=================================================="
echo ""

# Check if Python is installed
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 is not installed"
    exit 1
fi

echo "✓ Python 3 found"

# Check if config exists
if [ ! -f "config.json" ]; then
    echo "⚠️  config.json not found"
    echo "📝 Creating from example..."
    cp config.json.example config.json
    echo "✅ Config file created. Please edit config.json with your settings."
    exit 0
fi

echo "✓ Configuration file found"

# Check if Redis is accessible (optional check)
echo "🔍 Checking Redis connection..."
python3 -c "import redis; r = redis.Redis(host='localhost', port=6379); r.ping(); print('✓ Redis is accessible')" 2>/dev/null || echo "⚠️  Redis connection check failed (service will retry on startup)"

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo ""
    echo "📦 Virtual environment not found. Creating..."
    python3 -m venv venv
    echo "✅ Virtual environment created"
fi

# Activate virtual environment
echo "🔧 Activating virtual environment..."
source venv/bin/activate

# Install/upgrade dependencies
echo "📦 Installing dependencies..."
pip install -q --upgrade pip
pip install -q -r requirements.txt

echo ""
echo "🚀 Starting Anomaly Detection Service..."
echo "=================================================="
echo ""

# Run the service
python anomaly_service.py
