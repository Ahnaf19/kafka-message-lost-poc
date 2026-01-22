#!/bin/bash
# Run comprehensive test suite for all scenarios

set -e

APPROACH=${1:-"approach3"}

echo "🧪 Running comprehensive test suite for $APPROACH"
echo "=================================================="
echo ""

# Function to wait for a job to complete or fail
wait_for_job() {
    local job_id=$1
    local max_wait=$2  # seconds
    local elapsed=0

    echo "⏳ Waiting for job $job_id (max ${max_wait}s)..."

    while [ $elapsed -lt $max_wait ]; do
        status=$(curl -s http://localhost:8002/status/$job_id | jq -r '.status')
        echo "   Status: $status (${elapsed}s elapsed)"

        if [ "$status" != "queued" ] && [ "$status" != "training" ]; then
            echo "   ✅ Job finished with status: $status"
            return 0
        fi

        sleep 5
        elapsed=$((elapsed + 5))
    done

    echo "   ⏰ Timeout waiting for job"
    return 1
}

# Test 1: Normal completion
echo "Test 1: Normal completion"
echo "-------------------------"
response=$(curl -s -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d "{\"duration_seconds\": 20, \"mode\": \"normal\", \"approach\": \"$APPROACH\"}")

job_id=$(echo $response | jq -r '.job_id')
echo "Submitted job: $job_id"
wait_for_job $job_id 60

echo ""
echo ""

# Test 2: Error handling (deterministic failure)
echo "Test 2: Error handling (deterministic failure)"
echo "----------------------------------------------"
response=$(curl -s -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d "{\"duration_seconds\": 20, \"mode\": \"error\", \"approach\": \"$APPROACH\"}")

job_id=$(echo $response | jq -r '.job_id')
echo "Submitted job: $job_id"
echo "Note: This job will fail deterministically and should be marked failed"
wait_for_job $job_id 60

echo ""
echo ""

# Test 3: Hang detection (only works for Approach 3)
if [ "$APPROACH" = "approach3" ]; then
    echo "Test 3: Hang detection (Approach 3 only)"
    echo "----------------------------------------"
    response=$(curl -s -X POST http://localhost:8002/train \
      -H "Content-Type: application/json" \
      -d "{\"duration_seconds\": 20, \"mode\": \"hang\", \"approach\": \"$APPROACH\"}")

    job_id=$(echo $response | jq -r '.job_id')
    echo "Submitted job: $job_id"
    echo "Note: This job will hang. Expected timeout: ~100s (20s * 2 + 60s)"
    echo "Waiting for monitor to detect..."
    wait_for_job $job_id 180

    echo ""
    echo ""
fi

# Test 4: Concurrent jobs
echo "Test 4: Concurrent jobs"
echo "-----------------------"
echo "Submitting 3 jobs simultaneously..."

for i in {1..3}; do
    curl -s -X POST http://localhost:8002/train \
      -H "Content-Type: application/json" \
      -d "{\"duration_seconds\": 15, \"mode\": \"normal\", \"approach\": \"$APPROACH\"}" | jq -r '.job_id'
done

echo "Waiting for concurrent jobs to complete..."
sleep 30

echo ""
echo ""

# Final results
echo "📊 Test Results Summary"
echo "======================="
curl -s http://localhost:8002/jobs | jq '{
  total: .total,
  by_status: [.jobs | group_by(.status)[] | {status: .[0].status, count: length}],
  by_approach: [.jobs | group_by(.approach)[] | {approach: .[0].approach, count: length}]
}'

echo ""
echo "✅ Test suite complete!"
echo ""
echo "To view detailed results:"
echo "  - All jobs: ./scripts/check_status.sh"
echo "  - Worker logs: docker-compose logs worker-$APPROACH"
echo "  - Monitor logs: docker-compose logs monitor"
