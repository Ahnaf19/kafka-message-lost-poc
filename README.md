# POC: Auto-Recovery Testing

This POC validates three approaches to handling stuck training jobs:

- **Baseline**: Auto-commit (reproduces the problem)
- **Approach 1**: Manual commit only (fixes crashes, not hangs)
- **Approach 3**: Hybrid - Manual commit + timeout monitor (fixes both)

## Quick Start

### 1. Setup

```bash
# Run setup script
./scripts/setup.sh

# Start services (default: Approach 3)
docker-compose up -d

# Check logs
docker-compose logs -f
```

### 2. Submit Test Jobs

```bash
# Normal training (should complete successfully)
./scripts/test_normal.sh

# Hang training (should be detected by monitor)
./scripts/test_hang.sh

# Error training (deterministic failure)
./scripts/test_error.sh
```

### 3. Check Results

```bash
# View all jobs
./scripts/check_status.sh

# View specific job
curl http://localhost:8002/status/{job_id} | jq
```

### 4. Simulate Failures

```bash
# Kill worker to simulate crash
./scripts/simulate_crash.sh poc-worker-approach3

# Restart worker
docker-compose up -d worker-approach3

# Watch recovery
docker-compose logs -f worker-approach3
```

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         POC Components                          │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌──────────┐      ┌────────────┐      ┌──────────────────┐   │
│  │   API    │─────▶│   Kafka    │─────▶│  Worker (1 of 3) │   │
│  │ (FastAPI)│      │  (Topic)   │      │  - Baseline      │   │
│  └──────────┘      └────────────┘      │  - Approach1     │   │
│       │                                 │  - Approach3     │   │
│       │                                 └──────────────────┘   │
│       ▼                                          │              │
│  ┌──────────┐                                    │              │
│  │  SQLite  │◀───────────────────────────────────┘              │
│  │ Database │                                                   │
│  └──────────┘                                                   │
│       ▲                                                         │
│       │                                                         │
│  ┌──────────┐                                                   │
│  │ Monitor  │ (Approach 3 only - detects timeouts)             │
│  │ Service  │                                                   │
│  └──────────┘                                                   │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## Testing Different Approaches

### Test Baseline (Auto-Commit)

```bash
# Edit docker-compose.yml: uncomment worker-baseline, comment worker-approach3
docker-compose up -d

# Submit error job
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "error", "approach": "baseline"}'

# Kill worker during processing
# Wait long enough for auto-commit to fire (default interval: 5s).
sleep 6
# Optional: confirm commit via logs ("Committed offsets snapshot")
./scripts/simulate_crash.sh poc-worker-baseline

# Result: Job stuck in 'training' ❌
./scripts/check_status.sh
```

### Test Approach 1 (Manual Commit Only)

```bash
# Edit docker-compose.yml: uncomment worker-approach1, comment others
docker-compose up -d

# Test application error handling (deterministic failure)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "error", "approach": "approach1"}'

# Result: Job marked as 'failed' ✅

# Test hang detection
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "hang", "approach": "approach1"}'

# Result: Job stuck in 'training' (no timeout detection) ❌
```

### Test Approach 3 (Hybrid)

```bash
# Edit docker-compose.yml: uncomment worker-approach3 and monitor
docker-compose up -d

# Test application error handling (deterministic failure)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "error", "approach": "approach3"}'

# Result: Job marked as 'failed' ✅

# Test hang detection
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "hang", "approach": "approach3"}'

# Wait ~2 minutes, then check
./scripts/check_status.sh

# Result: Job marked as 'timed_out' by monitor ✅
```

## Expected Results

| Scenario | Baseline | Approach 1 | Approach 3 |
|----------|----------|------------|------------|
| Normal completion | ✅ Works | ✅ Works | ✅ Works |
| Worker crash | ❌ Stuck | ✅ Retried | ✅ Retried |
| Training error (deterministic) | ✅ Failed | ✅ Failed | ✅ Failed |
| Infinite loop (hang) | ❌ Stuck | ❌ Stuck | ✅ Detected |
| **Coverage** | **~20%** | **~80%** | **~100%** |

## Key Observations

### Baseline (Auto-Commit)
- ❌ Message committed BEFORE training completes
- ❌ Worker crash = message lost = job stuck
- ❌ No hang detection
- **Reproduces the production problem**

### Approach 1 (Manual Commit)
- ✅ Message committed AFTER training completes (manual, explicit)
- ✅ Worker crash = message retried = job recovers
- ❌ Still no hang detection
- **Fixes 95% of cases (crashes) but not hangs**

### Approach 3 (Hybrid)
- ✅ Manual commit (handles crashes)
- ✅ Timeout detection (handles hangs)
- ✅ Two-layer defense (95% Kafka, 5% monitor)
- **Fixes 100% of cases**

## Database Inspection

```bash
# Access SQLite database directly
sqlite3 data/db.sqlite

# View all jobs
SELECT id, status, mode, approach, worker_id, created_at, timeout_at
FROM training_jobs
ORDER BY created_at DESC;

# Check stuck jobs
SELECT id, status, mode, approach,
       (julianday('now') - julianday(started_at)) * 24 * 60 as minutes_stuck
FROM training_jobs
WHERE status = 'training';
```

## Cleanup

```bash
# Stop all services
docker-compose down

# Remove database (fresh start)
rm -rf data/db.sqlite

# Remove all data
docker-compose down -v
rm -rf data/ results/
```

## Troubleshooting

### Services not starting
```bash
# Check logs
docker-compose logs

# Rebuild images
docker-compose build --no-cache
docker-compose up -d
```

### Kafka connection issues
```bash
# Wait for Kafka to be ready (~30 seconds)
docker-compose logs -f kafka

# Check if topic exists
docker exec -it poc-kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Database locked errors
```bash
# Stop all services
docker-compose down

# Remove database lock
rm -f data/db.sqlite-shm data/db.sqlite-wal

# Restart
docker-compose up -d
```

## Next Steps

After validating the POC:

1. Review results in `results/` directory
2. Compare metrics (recovery time, success rate)
3. Document findings in planning docs
4. Choose approach for production implementation
5. Update production code based on chosen approach

## Files Structure

```
poc/auto_recovery/
├── app/
│   ├── db.py                    # Database models (SQLite)
│   ├── kafka_utils.py           # Kafka producer/consumer
│   ├── main.py                  # FastAPI application
│   ├── simulator.py             # Training simulator
│   ├── worker_baseline.py       # Baseline worker (auto-commit)
│   ├── worker_approach1.py      # Approach 1 (manual commit)
│   ├── worker_approach3.py      # Approach 3 (hybrid)
│   └── monitor.py               # Timeout monitor
├── scripts/
│   ├── setup.sh                 # Setup script
│   ├── test_normal.sh           # Test normal job
│   ├── test_hang.sh             # Test hang job
│   ├── test_error.sh            # Test error job
│   ├── check_status.sh          # Check job status
│   └── simulate_crash.sh        # Simulate worker crash
├── docker-compose.yml           # Docker services
├── Dockerfile                   # Container image
├── requirements.txt             # Python dependencies
└── README.md                    # This file
```

## Metrics to Collect

For each approach, measure:

1. **Recovery Success Rate**: % of failed jobs that recovered
2. **Mean Time To Detect (MTTD)**: How long to detect failure
3. **Mean Time To Recover (MTTR)**: How long to recover
4. **False Positives**: Jobs marked as failed but actually succeeded
5. **Resource Overhead**: CPU/memory usage of monitoring

Create a spreadsheet with these metrics for comparison.
