#!/bin/bash
# Test: Submit a normal training job (should complete successfully)

set -e

echo "🎯 Submitting NORMAL training job..."

curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{
    "duration_seconds": 30,
    "mode": "normal",
    "approach": "approach3"
  }' | jq

echo ""
echo "✅ Job submitted! Check status with: ./scripts/check_status.sh"
