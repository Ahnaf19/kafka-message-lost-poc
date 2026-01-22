#!/bin/bash
# Simulate worker crash by killing the container

set -e

WORKER=${1:-"poc-worker-approach3"}

echo "💥 Simulating crash by killing $WORKER..."

docker-compose kill $WORKER

echo ""
echo "❌ Worker killed!"
echo ""
echo "Expected behavior:"
echo "  - Approach 1/3: Job will be retried by restarted worker"
echo "  - Baseline: Job stuck in 'training' (message already auto-committed)"
echo ""
echo "To restart worker: docker-compose up -d $WORKER"
echo "To watch recovery: docker-compose logs -f $WORKER"
