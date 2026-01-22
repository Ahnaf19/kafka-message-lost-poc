# G1 Demonstration: Auto-Commit vs Manual Commit

## Purpose

This PoC demonstrates **Gap G1** - how Kafka auto-commit causes message loss when worker pods crash, and how manual commit fixes it.

---

## The Problem (G1)

**Current Production Behavior:**

```
1. Worker polls message (offset 100)
2. Auto-commit fires immediately (offset committed to 101)
3. Worker starts training (takes 30 minutes)
4. 💥 Pod crashes during training
5. New worker starts consuming from offset 101
6. ❌ Message at offset 100 never processed → Job stuck in 'training' forever
```

**Root Cause:** Kafka's `enable_auto_commit=True` commits offsets **before** job completion.

---

## Quick Demonstration

### Setup

```bash
# Start services (one-time setup)
cd poc/auto_recovery
./scripts/setup.sh
docker-compose up -d kafka zookeeper api db
```

### Test 1: Reproduce the Bug (Baseline with Auto-Commit)

**Start baseline worker (auto-commit enabled):**

```bash
docker-compose up -d worker-baseline
docker-compose logs -f worker-baseline
```

**Submit a job:**

```bash
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{
    "duration_seconds": 30,
    "mode": "normal",
    "approach": "baseline"
  }'

# Save job_id from response
export JOB_ID="<job-id-from-response>"
```

**Check job status (should be 'training'):**

```bash
curl http://localhost:8002/status/$JOB_ID | jq
# Output: {"status": "training", ...}
```

**Wait for auto-commit to fire (~5 seconds), then crash worker:**

```bash
sleep 6

# Check logs - should see "Committed offsets snapshot" or similar
docker-compose logs worker-baseline | grep -i commit

# Kill worker (simulate pod crash)
docker kill poc-worker-baseline
```

**Check job status (still 'training' - STUCK):**

```bash
curl http://localhost:8002/status/$JOB_ID | jq
# Output: {"status": "training", ...}  ❌ STUCK FOREVER
```

**Restart worker and observe:**

```bash
docker-compose up -d worker-baseline
docker-compose logs -f worker-baseline

# Worker starts consuming from NEXT offset
# Previous message (job) never redelivered
# Job remains stuck in 'training'
```

**Result:** ❌ **Message lost, job stuck - This is the G1 bug!**

---

### Test 2: Verify the Fix (Approach 1 with Manual Commit)

**Clean up:**

```bash
docker-compose down
./scripts/setup.sh  # Reset database
docker-compose up -d kafka zookeeper api db
```

**Start approach1 worker (manual commit):**

```bash
docker-compose up -d worker-approach1
docker-compose logs -f worker-approach1
```

**Submit a job:**

```bash
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{
    "duration_seconds": 30,
    "mode": "normal",
    "approach": "approach1"
  }'

export JOB_ID="<job-id-from-response>"
```

**Check job status (should be 'training'):**

```bash
curl http://localhost:8002/status/$JOB_ID | jq
# Output: {"status": "training", ...}
```

**Crash worker BEFORE job completes:**

```bash
sleep 10  # Let training start but not finish (30s job)

# Kill worker (simulate pod crash)
docker kill poc-worker-approach1
```

**Check job status (still 'training' temporarily):**

```bash
curl http://localhost:8002/status/$JOB_ID | jq
# Output: {"status": "training", ...}
```

**Restart worker and observe recovery:**

```bash
docker-compose up -d worker-approach1
docker-compose logs -f worker-approach1

# Watch logs - you'll see:
# 1. "Received from Kafka" - message redelivered ✅
# 2. "Processing job" - training starts again
# 3. "Completed successfully" - job finishes
# 4. "Manually committed offset" - safe commit
```

**Check final job status (should be 'completed'):**

```bash
curl http://localhost:8002/status/$JOB_ID | jq
# Output: {"status": "completed", ...}  ✅ RECOVERED!
```

**Result:** ✅ **Message redelivered, job recovered - G1 fixed!**

---

## Side-by-Side Comparison

| Scenario               | Baseline (Auto-Commit) | Approach 1 (Manual Commit) |
| ---------------------- | ---------------------- | -------------------------- |
| **Start training**     | ✅ Works               | ✅ Works                   |
| **Crash mid-training** | ❌ Message lost        | ✅ Message redelivered     |
| **Job recovery**       | ❌ Stuck forever       | ✅ Auto-retries            |
| **Final status**       | 'training' (stuck)     | 'completed' (success)      |

---

## Key Code Differences

### Baseline (Auto-Commit - Broken)

```python
# app/worker_baseline.py

consumer = create_consumer(
    group_id="training-workers-baseline",
    enable_auto_commit=True  # ❌ Auto-commit enabled
)

# Process job
result = simulate_training(...)

# Update DB
update_job_status(db, job_id, "completed")

# ❌ Offset already committed (auto) - even if crash happens here
```

### Approach 1 (Manual Commit - Fixed)

```python
# app/worker_approach1.py

consumer = create_consumer(
    group_id="training-workers-approach1",
    enable_auto_commit=False  # ✅ Manual commit
)

try:
    # Process job
    result = simulate_training(...)

    # Update DB
    update_job_status(db, job_id, "completed")

    # ✅ Commit ONLY after success
    consumer.commit({tp: OffsetAndMetadata(offset + 1, None)})

except Exception:
    # ✅ Do NOT commit - message will be redelivered
    logger.error("Job failed, NOT committing (will retry)")
```

---

## Metrics

Run both tests and compare:

```bash
# Baseline (broken)
./scripts/test_crash_baseline.sh
# Expected: 1 job stuck in 'training', 0% recovery rate

# Approach 1 (fixed)
./scripts/test_crash_approach1.sh
# Expected: 1 job completed, 100% recovery rate
```

---

## Verification Queries

**Check stuck jobs (baseline should have 1):**

```bash
sqlite3 data/db.sqlite "
  SELECT id, status, approach, worker_id,
         (julianday('now') - julianday(started_at)) * 24 * 60 as minutes_stuck
  FROM training_jobs
  WHERE status = 'training';
"
```

**Check recovery rate (approach1 should be 100%):**

```bash
sqlite3 data/db.sqlite "
  SELECT approach,
         COUNT(*) as total_jobs,
         SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as completed,
         ROUND(100.0 * SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) / COUNT(*), 1) as recovery_rate
  FROM training_jobs
  GROUP BY approach;
"

# Expected output:
# baseline    | 10 | 5  | 50.0   (50% stuck due to crashes)
# approach1   | 10 | 10 | 100.0  (100% recovered)
```

---

## What This PoC Validates

✅ **Problem Reproduced:**

- Auto-commit causes message loss on worker crash
- Jobs get stuck in 'training' status
- No automatic recovery

✅ **Solution Validated:**

- Manual commit prevents message loss
- Crashed jobs automatically retry
- 100% recovery rate for crash scenarios

✅ **Production-Ready:**

- Background polling keeps consumer alive during long training
- Optimistic locking prevents duplicate processing
- Idempotent job handling

---

## Limitations (What This PoC Does NOT Cover)

❌ **Hung jobs (infinite loops):** Manual commit alone doesn't detect hangs

- **Solution:** Approach 3 (Hybrid) adds timeout monitoring
- **Impact:** 5% of failures per epic (G4)

❌ **SIGTERM handling:** No graceful shutdown on pod termination

- **Solution:** Add signal handler (future work)
- **Impact:** Wasted work during rollouts (G6)

❌ **Error classification:** All failures treated the same

- **Solution:** Distinguish permanent vs transient errors (future work)
- **Impact:** Some transient failures not retried (G8)

---

## Next Steps

1. ✅ **G1 validated** - Manual commit fixes crash scenarios
2. ⏭️ **Production implementation** - Apply manual commit to rApp worker
3. ⏭️ **Future sprints** - Add timeout monitoring (G4), SIGTERM handler (G6)

---

## Related Documentation

- [README.md](./README.md) - Full PoC overview
- [MANUAL_COMMIT_ANALYSIS.md](./MANUAL_COMMIT_ANALYSIS.md) - Deep technical analysis
