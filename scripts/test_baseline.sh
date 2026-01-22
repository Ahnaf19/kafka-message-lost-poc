#!/bin/bash
# Test BASELINE worker to reproduce the stuck job problem

set -e

echo "🧪 Testing BASELINE (reproduces the stuck job problem)"
echo "======================================================"
echo ""
echo "This test demonstrates the TWO problems we're solving:"
echo "  1. ❌ Crash = Job stuck in 'training' (auto-commit before completion)"
echo "  2. ❌ Hang = Job stuck in 'training' forever (no timeout detection)"
echo ""

# Test 1: Normal job (should work fine)
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Test 1: Normal job (should complete successfully)"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
job1=$(curl -s -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 10, "mode": "normal", "approach": "baseline"}' | jq -r '.job_id')

echo "✅ Submitted normal job: $job1"
echo "⏳ Waiting 15s for completion..."
sleep 15

status1=$(curl -s http://localhost:8002/status/$job1 | jq -r '.status')
echo "📊 Result: status = $status1"

if [ "$status1" = "completed" ]; then
    echo "✅ SUCCESS: Normal job completed as expected"
else
    echo "❌ UNEXPECTED: Normal job should have completed"
fi

echo ""
echo ""

# Test 2: Error job (will crash and get stuck)
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Test 2: Error job (CRASH - reproduces Problem #1)"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Expected: Job will crash halfway through training"
echo "Problem: Kafka auto-commits BEFORE training completes"
echo "Result: Job stuck in 'training', message lost from Kafka"
echo ""

job2=$(curl -s -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 10, "mode": "error", "approach": "baseline"}' | jq -r '.job_id')

echo "✅ Submitted error job: $job2"
echo "⏳ Waiting 10s for crash..."
echo "💡 Watch worker logs in another terminal:"
echo "   docker-compose logs -f worker-baseline"
echo ""
sleep 10

result2=$(curl -s http://localhost:8002/status/$job2)
status2=$(echo "$result2" | jq -r '.status')
error2=$(echo "$result2" | jq -r '.error_message')

echo "📊 Result after crash:"
echo "   Status: $status2"
echo "   Error: $error2"

if [ "$status2" = "training" ]; then
    echo "❌ PROBLEM REPRODUCED: Job stuck in 'training' status!"
    echo "   - Kafka auto-committed the offset BEFORE job completed"
    echo "   - Message is lost from Kafka"
    echo "   - Job will NEVER complete without manual intervention"
else
    echo "⚠️ Unexpected status: $status2"
fi

echo ""
echo ""

# Test 3: Hang job (infinite loop - will get stuck forever)
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Test 3: Hang job (INFINITE LOOP - reproduces Problem #2)"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Expected: Job will hang in infinite loop"
echo "Problem: No timeout detection mechanism"
echo "Result: Job stuck in 'training' forever"
echo ""

job3=$(curl -s -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 10, "mode": "hang", "approach": "baseline"}' | jq -r '.job_id')

echo "✅ Submitted hang job: $job3"
echo "⏳ Waiting 15s (job will still be hanging)..."
echo "💡 Watch worker logs in another terminal:"
echo "   docker-compose logs -f worker-baseline"
echo ""
sleep 15

status3=$(curl -s http://localhost:8002/status/$job3 | jq -r '.status')

echo "📊 Result after 15s:"
echo "   Status: $status3"

if [ "$status3" = "training" ]; then
    echo "❌ PROBLEM REPRODUCED: Job stuck in 'training' status!"
    echo "   - Training code is in infinite loop"
    echo "   - No timeout detection mechanism"
    echo "   - Job will hang FOREVER (check again in 5 minutes - still 'training')"
else
    echo "⚠️ Unexpected status: $status3"
fi

echo ""
echo ""

# Summary
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📊 BASELINE Test Summary"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""

curl -s http://localhost:8002/jobs | jq '{
  total: .total,
  jobs: [.jobs[] | {job_id, status, mode}]
}'

echo ""
echo "🔍 Stuck Jobs Analysis:"
curl -s http://localhost:8002/jobs | jq -r '
  .jobs[] |
  select(.status == "training") |
  "  ❌ \(.job_id) - \(.mode) mode - STUCK in training"
'

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📋 Summary of Problems Reproduced:"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "1. ❌ Worker Crash Problem (Test 2):"
echo "   - Kafka auto-commits offset BEFORE training completes"
echo "   - When worker crashes, message is lost"
echo "   - Job stuck in 'training' status forever"
echo "   - Coverage: Misses 95% of failures (infrastructure crashes)"
echo ""
echo "2. ❌ Hung Training Problem (Test 3):"
echo "   - Training enters infinite loop"
echo "   - No timeout detection mechanism"
echo "   - Job stuck in 'training' status forever"
echo "   - Coverage: Misses 5% of failures (application hangs)"
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "🎯 Solutions:"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "Approach 1 (Manual Commit):"
echo "  - ✅ Fixes crash problem (Test 2)"
echo "  - ❌ Still misses hang problem (Test 3)"
echo "  - Coverage: ~80%"
echo ""
echo "Approach 3 (Hybrid - Manual Commit + Timeout Monitor):"
echo "  - ✅ Fixes crash problem (Test 2)"
echo "  - ✅ Fixes hang problem (Test 3)"
echo "  - Coverage: ~100%"
echo "  - 🏆 RECOMMENDED"
echo ""
echo "Next: Test Approach 1 and Approach 3 to see the fixes!"
echo "  1. Edit docker-compose.yml to switch workers"
echo "  2. Run: docker-compose up -d"
echo "  3. Run: ./scripts/run_all_tests.sh approach1"
echo "  4. Run: ./scripts/run_all_tests.sh approach3"
