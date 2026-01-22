# POC Auto-Recovery - Quick Start Guide

## 5-Minute Quick Start

```bash
# 1. Setup (one-time)
cd submodule/maveric_platform_rapp/poc/auto_recovery
./scripts/setup.sh

# 2. Start services (Approach 3 by default)
docker-compose up -d

# 3. Wait for services to be ready (~30 seconds)
docker-compose logs -f api
# Wait until you see: "✅ POC API ready!"
# Press Ctrl+C to exit logs

# 4. Run comprehensive tests
./scripts/run_all_tests.sh approach3

# 5. View results
./scripts/check_status.sh
```

## What Just Happened?

The test suite submitted 5 jobs:
1. **Normal job** (20s) → ✅ Completed successfully
2. **Error job** (crashes) → ✅ Marked failed (deterministic)
3. **Hang job** (infinite loop) → ✅ Detected by monitor after timeout
4. **3 concurrent jobs** → ✅ All processed successfully

## Compare Approaches

### Test Baseline (reproduces the problem)

```bash
# Edit docker-compose.yml
# Uncomment: worker-baseline
# Comment: worker-approach3, monitor

docker-compose up -d
./scripts/run_all_tests.sh baseline

# Expected results (run_all_tests):
# - Normal: ✅ Works
# - Error: ✅ Marks failed (auto-commit still on)
# - Hang: ❌ Stuck in 'training'
#
# To reproduce auto-commit loss (auto-commit interval is 5s by default):
# 1) Submit a normal job
# 2) Wait a few seconds
#    (watch logs for "Committed offsets snapshot" to confirm commit)
# 3) Kill the baseline worker with ./scripts/simulate_crash.sh poc-worker-baseline
# Result: job stays in 'training' (message already committed)
```

### Test Approach 1 (manual commit only)

```bash
# Edit docker-compose.yml
# Uncomment: worker-approach1
# Comment: worker-baseline, worker-approach3, monitor

docker-compose up -d
./scripts/run_all_tests.sh approach1

# Expected results:
# - Normal: ✅ Works
# - Error: ✅ Failed (deterministic)
# - Hang: ❌ Stuck in 'training' (no timeout detection)
```

### Test Approach 3 (hybrid - recommended)

```bash
# Edit docker-compose.yml
# Uncomment: worker-approach3, monitor
# Comment: worker-baseline, worker-approach1

docker-compose up -d
./scripts/run_all_tests.sh approach3

# Expected results:
# - Normal: ✅ Works
# - Error: ✅ Failed (deterministic)
# - Hang: ✅ Detected by monitor
```

## Manual Testing

### Submit Individual Jobs

```bash
# Normal job (30 seconds)
./scripts/test_normal.sh

# Hang job (will get stuck, detected after ~2min)
./scripts/test_hang.sh

# Error job (crashes, retried automatically)
./scripts/test_error.sh
```

### Simulate Worker Crash

```bash
# 1. Submit a job
./scripts/test_normal.sh

# 2. Kill worker immediately
./scripts/simulate_crash.sh poc-worker-approach3

# 3. Restart worker
docker-compose up -d worker-approach3

# 4. Check if job recovered
./scripts/check_status.sh

# Expected: Job retried and completed (Approach 1/3)
```

## View Logs

```bash
# API logs
docker-compose logs -f api

# Worker logs
docker-compose logs -f worker-approach3

# Monitor logs (Approach 3 only)
docker-compose logs -f monitor

# Kafka logs
docker-compose logs -f kafka

# All logs
docker-compose logs -f
```

## Check Database

```bash
# Access SQLite directly
sqlite3 data/db.sqlite

# View all jobs
SELECT id, status, mode, approach, created_at
FROM training_jobs
ORDER BY created_at DESC
LIMIT 10;

# Check for stuck jobs
SELECT id, status, mode,
       (julianday('now') - julianday(started_at)) * 24 * 60 as minutes_stuck
FROM training_jobs
WHERE status = 'training';

# Exit SQLite
.quit
```

## Expected Results Summary

| Scenario | Baseline | Approach 1 | Approach 3 |
|----------|----------|------------|------------|
| Normal | ✅ | ✅ | ✅ |
| Crash | ❌ Stuck | ✅ Recovered | ✅ Recovered |
| Hang | ❌ Stuck | ❌ Stuck | ✅ Detected |
| **Coverage** | **20%** | **80%** | **100%** |

## Troubleshooting

### Services won't start
```bash
docker-compose down
docker-compose build --no-cache
docker-compose up -d
```

### API not responding
```bash
# Check if API is ready
curl http://localhost:8002/
```

### Jobs not processing
```bash
# Check worker logs
docker-compose logs worker-approach3

# Check Kafka connection
docker exec -it poc-kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Database errors
```bash
# Stop services and remove locks
docker-compose down
rm -f data/db.sqlite-shm data/db.sqlite-wal
docker-compose up -d
```

## Cleanup

```bash
# Stop services
docker-compose down

# Remove all data (fresh start)
rm -rf data/ results/
docker-compose down -v
```

## Next Steps

1. ✅ Run tests for all three approaches
2. ✅ Compare results (recovery rate, MTTD, MTTR)
3. ✅ Document findings
4. ➡️ Choose approach for production (recommend: Approach 3)
5. ➡️ Implement in production rApp code

## Architecture Diagram

```
User → API → Kafka Topic → Worker → SQLite
                              ↓
                         Training Simulator
                         (normal/hang/error)

Monitor (Approach 3) → Checks timeout_at every 30s → Marks timed_out jobs
```

## Key Files

- `app/main.py` - FastAPI endpoints
- `app/worker_*.py` - Three worker implementations
- `app/monitor.py` - Timeout monitor (Approach 3)
- `app/simulator.py` - Training simulator
- `docker-compose.yml` - Service configuration
- `scripts/` - Test and helper scripts

## Reference Documentation

See planning docs for detailed approach analysis:
- `confidential_docs/planning/rapp_7_trainer_hardening/EPIC_OVERVIEW.md`
- `confidential_docs/planning/rapp_7_trainer_hardening/auto_recovery_solutions/comparison_analysis.md`
- `confidential_docs/planning/rapp_7_trainer_hardening/POC_IMPLEMENTATION_GUIDE.md`
