set -e

echo "Building Docker images..."
docker-compose -f docker/docker-compose.yml build

echo "Starting cluster..."
docker-compose -f docker/docker-compose.yml up -d

echo "Waiting for services to be healthy..."
sleep 10

echo "Checking node health..."
services=("8001" "8002" "8003" "8011" "8012" "8013" "8021" "8022" "8023")
for port in "${services[@]}"; do
    response=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:$port/api/health 2>/dev/null || echo "000")
    if [ "$response" = "200" ]; then
        echo "  ✓ Port $port: HEALTHY"
    else
        echo "  ✗ Port $port: NOT READY"
    fi
done

echo ""
echo "To stop: docker-compose -f docker/docker-compose.yml down"
echo "Logs: docker-compose -f docker/docker-compose.yml logs -f"