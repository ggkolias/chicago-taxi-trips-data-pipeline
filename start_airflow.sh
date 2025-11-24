#!/bin/bash

# Start Airflow Webserver and Scheduler
# Default credentials: username=admin, password=admin

cd "$(dirname "$0")"

# Load .env file if it exists
if [ -f .env ]; then
    export $(grep -v '^#' .env | grep -v '^$' | xargs)
fi

export AIRFLOW_HOME=${AIRFLOW_HOME:-$(pwd)/airflow}

# Auto-detect JSON key file if GOOGLE_APPLICATION_CREDENTIALS not set in .env
if [ -z "$GOOGLE_APPLICATION_CREDENTIALS" ]; then
    KEY_FILE=$(ls -t *.json 2>/dev/null | grep -v simple_auth | head -1)
    if [ -n "$KEY_FILE" ]; then
        export GOOGLE_APPLICATION_CREDENTIALS=$(pwd)/$KEY_FILE
    else
        echo "⚠ Warning: No JSON key file found. Set GOOGLE_APPLICATION_CREDENTIALS in .env file."
    fi
fi

source venv/bin/activate

# Kill existing Airflow processes if running
echo "Checking for existing Airflow processes..."
pkill -f "airflow api-server" 2>/dev/null && echo "  Stopped existing api-server"
pkill -f "airflow scheduler" 2>/dev/null && echo "  Stopped existing scheduler"
pkill -f "airflow standalone" 2>/dev/null && echo "  Stopped existing standalone"
pkill -f "airflow triggerer" 2>/dev/null && echo "  Stopped existing triggerer"
pkill -f "airflow dag-processor" 2>/dev/null && echo "  Stopped existing dag-processor"
# Also check for old webserver command (Airflow 2.x compatibility)
pkill -f "airflow webserver" 2>/dev/null && echo "  Stopped existing webserver (legacy)"
# Wait for processes to fully terminate
sleep 3

# Initialize Airflow database and create admin user if needed
if [ ! -f "$AIRFLOW_HOME/airflow.db" ]; then
    echo "Initializing Airflow database..."
    airflow db migrate
    echo "Creating admin user (username: admin, password: admin)..."
    airflow users create \
        --username admin \
        --firstname Admin \
        --lastname User \
        --role Admin \
        --email admin@example.com \
        --password admin 2>/dev/null || echo "Admin user may already exist"
    echo ""
fi

echo "=== Starting Airflow ==="
echo "AIRFLOW_HOME: $AIRFLOW_HOME"
echo "Access: http://localhost:8080"
echo "Credentials: admin / admin"
echo ""
echo "Starting Airflow API server, scheduler, and dag-processor..."
echo "Press Ctrl+C to stop"
echo ""

# Export environment variables for DAG loading (if they exist)
# This ensures DAGs can access .env variables when loaded by Airflow
[ -n "$GCP_PROJECT_ID" ] && export GCP_PROJECT_ID
[ -n "$GOOGLE_APPLICATION_CREDENTIALS" ] && export GOOGLE_APPLICATION_CREDENTIALS
[ -n "$PROJECT_ROOT" ] && export PROJECT_ROOT

# Start API server in background (Airflow 3.0+)
# Use explicit host binding to 127.0.0.1 to avoid binding issues
airflow api-server --port 8080 --host 127.0.0.1 > "$AIRFLOW_HOME/api-server.log" 2>&1 &
API_SERVER_PID=$!

# Start dag-processor in background (required for DAG parsing in Airflow 3.0+)
airflow dag-processor &
DAG_PROCESSOR_PID=$!

# Wait a moment for API server and dag-processor to start
# API server may need extra time to initialize, especially with FAB auth manager
sleep 10

# Start scheduler in foreground (so we can Ctrl+C to stop)
airflow scheduler
