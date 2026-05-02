echo "Starting Distributed Sync System - Local Cluster"
echo "================================================="

# Kill existing processes
pkill -f "main.py" 2>/dev/null
sleep 1

CLUSTER_NODES="node1:8001,node2:8002,node3:8003"
REDIS_HOST=${REDIS_HOST:-localhost}
REDIS_PORT=${REDIS_PORT:-6379}

start_node() {
    local NODE_ID=$1
    local PORT=$2
    local METRICS_PORT=$3

    echo "Starting Lock Manager: $NODE_ID on port $PORT"
    NODE_ID=$NODE_ID \
    NODE_HOST=127.0.0.1 \
    NODE_PORT=$PORT \
    NODE_TYPE=lock_manager \
    CLUSTER_NODES=$CLUSTER_NODES \
    CLUSTER_SIZE=3 \
    REDIS_HOST=$REDIS_HOST \
    REDIS_PORT=$REDIS_PORT \
    METRICS_PORT=$METRICS_PORT \
    METRICS_ENABLED=false \
    LOG_LEVEL=INFO \
    python main.py > logs/${NODE_ID}.log 2>&1 &

    echo "  PID: $!"
}

# Create logs directory
mkdir -p logs

# Start 3 lock manager nodes
start_node node1 8001 9091
sleep 0.5
start_node node2 8002 9092
sleep 0.5
start_node node3 8003 9093

echo ""
echo "Nodes started! Checking health..."
sleep 3

for port in 8001 8002 8003; do
    response=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:$port/api/health)
    if [ "$response" = "200" ]; then
        echo "  ✓ Port $port: HEALTHY"
    else
        echo "  ✗ Port $port: FAILED (check logs/)"
    fi
done

echo ""
echo "Endpoints:"
echo "  Lock Node 1: http://localhost:8001"
echo "  Lock Node 2: http://localhost:8002"
echo "  Lock Node 3: http://localhost:8003"
echo ""
echo "Run 'python benchmarks/load_test_scenarios.py' for benchmarks"
echo "Press Ctrl+C to stop all nodes"

# Wait for interrupt
trap 'echo "Stopping all nodes..."; pkill -f "main.py"; exit 0' INT
wait