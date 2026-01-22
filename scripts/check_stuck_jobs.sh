#!/bin/bash
# Check for stuck jobs (jobs in 'training' status)

set -e

echo "🔍 Checking for STUCK jobs (status = 'training')..."
echo ""

result=$(curl -s 'http://localhost:8002/jobs?status=training')

total=$(echo "$result" | jq -r '.total')
summary=$(echo "$result" | jq -r '.summary.by_status')

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📊 Summary"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "$result" | jq -r '.summary'
echo ""

if [ "$total" -eq 0 ]; then
    echo "✅ No stuck jobs found!"
    echo ""
else
    echo "❌ Found $total stuck job(s):"
    echo ""
    echo "$result" | jq -r '.jobs[] | "  • \(.job_id) - \(.mode) mode (\(.approach)) - worker: \(.worker_id // "none")"'
    echo ""

    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "📋 Detailed Job Info:"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""
    echo "$result" | jq '.jobs'
    echo ""

    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "🔍 Analysis:"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""

    # Check for hang mode
    hang_count=$(echo "$result" | jq '[.jobs[] | select(.mode == "hang")] | length')
    error_count=$(echo "$result" | jq '[.jobs[] | select(.mode == "error")] | length')

    if [ "$hang_count" -gt 0 ]; then
        echo "⚠️ $hang_count job(s) in HANG mode (infinite loop)"
        echo "   → Baseline/Approach1: Will stay stuck forever (no timeout)"
        echo "   → Approach3: Should be caught by monitor within timeout period"
        echo ""
    fi

    if [ "$error_count" -gt 0 ]; then
        echo "⚠️ $error_count job(s) in ERROR mode (crashed during training)"
        echo "   → Baseline: Message auto-committed, job stuck forever"
        echo "   → Approach1/3: Message not committed, will be retried"
        echo ""
    fi
fi

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "💡 Commands:"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "  Watch worker logs:    docker-compose logs -f worker-baseline"
echo "  Watch monitor logs:   docker-compose logs -f monitor"
echo "  Check all jobs:       ./scripts/check_status.sh"
echo "  Check by approach:    ./scripts/check_status.sh training baseline"
echo ""
