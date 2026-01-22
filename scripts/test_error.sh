#!/bin/bash
# Test: Submit a training job that will crash (simulates training error)

set -e

echo "💥 Submitting ERROR training job (will crash halfway)..."

curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{
    "duration_seconds": 30,
    "mode": "error",
    "approach": "approach3"
  }' | jq

echo ""
echo "❌ Job submitted! This will crash (training code raises exception)."
echo ""
echo "Expected behavior:"
echo "  - Baseline: Job stuck in 'training' (offset auto-committed before crash)"
echo "  - Approach 1/3: Job marked as 'failed', offset committed (no infinite retry)"
echo ""
echo "Note: This tests APPLICATION failure (exception in training code)."
echo "The worker stays alive and handles the exception gracefully."
echo "Offset is committed to avoid infinite retry of deterministic failures."
echo ""
echo "To test INFRASTRUCTURE failure (pod crash), use:"
echo "  ./scripts/simulate_crash.sh poc-worker-approach3"
echo ""
echo "Check status with: ./scripts/check_status.sh"
echo "Watch worker logs: docker-compose logs -f worker-approach3"
