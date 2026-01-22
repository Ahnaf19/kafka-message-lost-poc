#!/bin/bash
# Test: Submit a hanging training job (simulates infinite loop)

set -e

echo "⚠️ Submitting HANG training job (will get stuck)..."

curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{
    "duration_seconds": 30,
    "mode": "hang",
    "approach": "approach3"
  }' | jq

echo ""
echo "⏱️ Job submitted! This will hang and should be detected by monitor."
echo "Expected timeout: ~2min (30s * 2 + 60s buffer)"
echo "Check status with: ./scripts/check_status.sh"
echo "Watch monitor logs: docker-compose logs -f monitor"
