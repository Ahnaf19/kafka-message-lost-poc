#!/bin/bash
# Check status of all jobs with optional filtering

set -e

STATUS=$1
APPROACH=$2
MODE=$3

if [ -n "$STATUS" ] || [ -n "$APPROACH" ] || [ -n "$MODE" ]; then
    # Build query string
    QUERY=""
    [ -n "$STATUS" ] && QUERY="${QUERY}status=$STATUS&"
    [ -n "$APPROACH" ] && QUERY="${QUERY}approach=$APPROACH&"
    [ -n "$MODE" ] && QUERY="${QUERY}mode=$MODE&"
    QUERY=${QUERY%&}  # Remove trailing &

    echo "📊 Fetching jobs with filters: $QUERY"
    echo ""
    curl -s "http://localhost:8002/jobs?$QUERY" | jq
else
    echo "📊 Fetching all jobs..."
    echo ""
    curl -s http://localhost:8002/jobs | jq
fi

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "💡 Usage Examples:"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "  ./scripts/check_status.sh                    # All jobs"
echo "  ./scripts/check_status.sh training           # Only training jobs"
echo "  ./scripts/check_status.sh completed          # Only completed jobs"
echo "  ./scripts/check_status.sh training baseline  # Training jobs from baseline"
echo "  ./scripts/check_status.sh failed approach1   # Failed jobs from approach1"
echo ""
echo "Filter by mode:"
echo "  curl -s 'http://localhost:8002/jobs?mode=hang' | jq"
echo ""
echo "Combine filters:"
echo "  curl -s 'http://localhost:8002/jobs?status=training&approach=baseline' | jq"
echo ""
echo "Check specific job:"
echo "  curl -s http://localhost:8002/status/{job_id} | jq"
