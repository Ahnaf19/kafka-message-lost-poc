# POC Auto-Recovery - Quick Start Guide

## 5-Minute Quick Start

```bash
# 1. Setup (one-time)
cd submodule/maveric_platform_rapp/poc/auto_recovery
./scripts/setup.sh

# 2. Start services (Approach 1 - manual commit)
docker-compose up -d

# 3. Wait for services to be ready (~30 seconds)
docker-compose logs -f api
# Wait until you see: "✅ POC API ready!"
# Press Ctrl+C to exit logs

# 4. Run G1 demonstration tests
./scripts/test_crash_baseline.sh   # Shows the bug
./scripts/test_crash_approach1.sh  # Shows the fix

# 5. View results
./scripts/check_status.sh
```

## What Just Happened?

### Test 1: Baseline (Bug Reproduction)

- Worker with auto-commit enabled
- Job submitted → auto-commit fires → worker crashes
- Result: ❌ Job stuck in 'training' forever (message lost)

### Test 2: Approach 1 (Fix Validation)

- Worker with manual commit (auto-commit disabled)
- Job submitted → worker crashes before commit
- Result: ✅ Message redelivered → job completes successfully

---

## Manual Testing

### Submit Individual Jobs

```bash
# Normal job (30 seconds)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "normal", "approach": "approach1"}'

# Error job (deterministic failure)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 10, "mode": "error", "approach": "approach1"}'

# Hang job (infinite loop - will get stuck)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "hang", "approach": "approach1"}'
```

### Check Job Status

```bash
# Get job_id from response above, then:
curl http://localhost:8002/status/{job_id} | jq

# Check all jobs
./scripts/check_status.sh
```

### Simulate Worker Crash

```bash
# 1. Submit a job
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "normal", "approach": "approach1"}'

# 2. Wait a few seconds for training to start
sleep 5

# 3. Kill worker (simulate crash)
docker kill poc-worker-approach1

# 4. Check job status (should be 'training')
curl http://localhost:8002/status/{job_id} | jq

# 5. Restart worker
docker-compose up -d worker-approach1

# 6. Wait and check again (should complete)
sleep 35
curl http://localhost:8002/status/{job_id} | jq

# Expected: Job status changes to 'completed' ✅
```

---

## Switching Between Approaches

### Test Baseline (Auto-Commit - Broken)

```bash
# Edit docker-compose.yml:
# - Uncomment: worker-baseline
# - Comment: worker-approach1

docker-compose down
docker-compose up -d

# Run baseline test
./scripts/test_crash_baseline.sh

# Expected: Job stuck in 'training' ❌
```

### Test Approach 1 (Manual Commit - Fixed)

```bash
# Edit docker-compose.yml:
# - Uncomment: worker-approach1
# - Comment: worker-baseline

docker-compose down
docker-compose up -d

# Run approach1 test
./scripts/test_crash_approach1.sh

# Expected: Job completes successfully ✅
```

---

## View Logs

```bash
# API logs
docker-compose logs -f api

# Worker logs (approach1)
docker-compose logs -f worker-approach1

# Worker logs (baseline)
docker-compose logs -f worker-baseline

# Kafka logs
docker-compose logs -f kafka

# All logs
docker-compose logs -f
```

---

## Check Database

```bash
# Access SQLite directly
sqlite3 data/db.sqlite

# View all jobs
SELECT id, status, mode, approach, worker_id, created_at
FROM training_jobs
ORDER BY created_at DESC
LIMIT 10;

# Check for stuck jobs
SELECT id, status, mode, approach,
       (julianday('now') - julianday(started_at)) * 24 * 60 as minutes_stuck
FROM training_jobs
WHERE status = 'training';

# Compare recovery rates
SELECT approach,
       COUNT(*) as total_jobs,
       SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as completed,
       SUM(CASE WHEN status = 'training' THEN 1 ELSE 0 END) as stuck,
       ROUND(100.0 * SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) / COUNT(*), 1) as recovery_rate
FROM training_jobs
GROUP BY approach;

# Exit SQLite
.quit
```

---

## Expected Results

| Scenario             | Baseline (Auto-Commit) | Approach 1 (Manual Commit) |
| -------------------- | ---------------------- | -------------------------- |
| Normal completion    | ✅ Works               | ✅ Works                   |
| Worker crash         | ❌ Stuck forever       | ✅ Recovered               |
| Application error    | ✅ Marks failed        | ✅ Marks failed            |
| Infinite loop (hang) | ❌ Stuck forever       | ❌ Stuck forever\*         |

\* Manual commit alone cannot detect hung jobs - this would require timeout monitoring (future work)

---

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

# Check API logs
docker-compose logs api
```

### Jobs not processing

```bash
# Check worker logs
docker-compose logs worker-approach1

# Check if worker is running
docker ps | grep worker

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

### Kafka connection issues

```bash
# Wait for Kafka to be ready (~30 seconds)
docker-compose logs -f kafka
# Look for: "started (kafka.server.KafkaServer)"

# Check if topic exists
docker exec -it poc-kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic training-jobs
```

---

## Cleanup

```bash
# Stop services
docker-compose down

# Remove all data (fresh start)
rm -rf data/ results/
docker-compose down -v

# Remove Docker images (optional)
docker-compose down --rmi all
```

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────┐
│                   POC Components                    │
├─────────────────────────────────────────────────────┤
│                                                     │
│  ┌──────────┐      ┌────────────┐      ┌────────┐   │
│  │   API    │─────▶│   Kafka    │─────▶│ Worker │   │
│  │(FastAPI) │      │   Topic    │      │(1 of 2)│   │
│  └──────────┘      └────────────┘      │        │   │
│       │                                │- Base  │   │
│       │                                │- App1  │   │
│       ▼                                └────────┘   │
│  ┌──────────┐                               │       │
│  │  SQLite  │◀──────────────────────────────┘       │
│  │ Database │                                       │
│  └──────────┘                                       │
│                                                     │
└─────────────────────────────────────────────────────┘
```

**Components:**

- **API** (FastAPI): Submits training jobs to Kafka
- **Kafka**: Message queue with 1 partition
- **SQLite**: Job status tracking
- **Worker Baseline**: Auto-commit enabled (reproduces bug)
- **Worker Approach1**: Manual commit (fixes crash scenarios)
- **Training Simulator**: Simulates normal/error/hang modes

---

## Next Steps

1. ✅ Run both tests (baseline + approach1)
2. ✅ Compare results (recovery rate)
3. ✅ Verify manual commit prevents message loss
4. ➡️ Apply manual commit to production rApp worker
5. ➡️ Consider timeout monitoring for hung jobs (future work)

---

## Reference Documentation

- **[G1_DEMONSTRATION.md](./G1_DEMONSTRATION.md)** - Detailed step-by-step guide
- **[MANUAL_COMMIT_ANALYSIS.md](./MANUAL_COMMIT_ANALYSIS.md)** - Deep technical analysis
- **[README.md](./README.md)** - Full PoC documentation
