# POC Auto-Recovery - API Reference

## Base URL
```
http://localhost:8002
```

## Endpoints

### 1. Health Check

```http
GET /
```

**Response:**
```json
{
  "service": "POC Auto-Recovery Testing",
  "status": "healthy",
  "endpoints": {
    "POST /train": "Submit a training job",
    "GET /status/{job_id}": "Get job status",
    "GET /jobs": "List all jobs"
  }
}
```

---

### 2. Submit Training Job

```http
POST /train
```

**Request Body:**
```json
{
  "duration_seconds": 30,
  "mode": "normal",
  "approach": "baseline"
}
```

**Parameters:**
- `duration_seconds` (int, required): Training duration in seconds (1-300)
- `mode` (string, required): Training mode
  - `normal` - Completes successfully
  - `hang` - Infinite loop (simulates hung training)
  - `error` - Crashes halfway through
- `approach` (string, optional): Recovery approach to use
  - `baseline` - Auto-commit (reproduces problem)
  - `approach1` - Manual commit only
  - `approach3` - Hybrid (manual commit + timeout monitor)

**Response:**
```json
{
  "job_id": "job-abc123",
  "status": "queued",
  "message": "Training job submitted successfully (approach: baseline)"
}
```

**Examples:**
```bash
# Normal job (30 seconds)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 30, "mode": "normal", "approach": "baseline"}'

# Hang job (will get stuck)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 20, "mode": "hang", "approach": "approach3"}'

# Error job (will crash)
curl -X POST http://localhost:8002/train \
  -H "Content-Type: application/json" \
  -d '{"duration_seconds": 15, "mode": "error", "approach": "approach1"}'
```

---

### 3. Get Job Status

```http
GET /status/{job_id}
```

**Response:**
```json
{
  "job_id": "job-abc123",
  "status": "completed",
  "duration_seconds": 30,
  "mode": "normal",
  "approach": "baseline",
  "created_at": "2026-01-16T18:21:16.562565",
  "started_at": "2026-01-16T18:21:16.627891",
  "completed_at": "2026-01-16T18:21:21.662211",
  "timeout_at": null,
  "worker_id": "baseline-4008274dead5-1",
  "error_message": null,
  "version": 3
}
```

**Status Values:**
- `queued` - Job created, waiting for worker to pick up
- `training` - Job is being processed by worker
- `completed` - Job finished successfully
- `failed` - Job failed (error mode or other failure)
- `timed_out` - Job exceeded timeout (detected by monitor in Approach 3)

**Examples:**
```bash
# Get specific job
curl http://localhost:8002/status/job-abc123 | jq

# Pretty print status
curl -s http://localhost:8002/status/job-abc123 | jq '{job_id, status, mode, approach}'
```

---

### 4. List Jobs (with Filtering)

```http
GET /jobs?status={status}&approach={approach}&mode={mode}&limit={limit}
```

**Query Parameters (all optional):**
- `status` (string): Filter by job status
  - `queued`, `training`, `completed`, `failed`, `timed_out`
- `approach` (string): Filter by recovery approach
  - `baseline`, `approach1`, `approach3`
- `mode` (string): Filter by training mode
  - `normal`, `hang`, `error`
- `limit` (int): Maximum number of jobs to return (default: 100)

**Response:**
```json
{
  "total": 2,
  "filters": {
    "status": "training"
  },
  "summary": {
    "by_status": {
      "completed": 5,
      "training": 2,
      "failed": 1
    },
    "total_jobs": 8
  },
  "jobs": [
    {
      "job_id": "job-abc123",
      "status": "training",
      "mode": "hang",
      "approach": "baseline",
      "duration_seconds": 60,
      "created_at": "2026-01-16T18:24:28.009149",
      "started_at": "2026-01-16T18:24:28.421382",
      "completed_at": null,
      "timeout_at": null,
      "worker_id": "baseline-4008274dead5-1",
      "error_message": null,
      "version": 2
    }
  ]
}
```

**Response Fields:**
- `total` - Number of jobs matching the filter
- `filters` - Applied filters (null if no filters)
- `summary.by_status` - Count of jobs by status (across all jobs, not just filtered)
- `summary.total_jobs` - Total number of jobs in database
- `jobs` - Array of job objects matching the filter

---

## Usage Examples

### Get All Jobs

```bash
# All jobs
curl -s http://localhost:8002/jobs | jq

# Using helper script
./scripts/check_status.sh
```

### Filter by Status

```bash
# Only stuck jobs (training)
curl -s 'http://localhost:8002/jobs?status=training' | jq

# Only completed jobs
curl -s 'http://localhost:8002/jobs?status=completed' | jq

# Only failed jobs
curl -s 'http://localhost:8002/jobs?status=failed' | jq

# Only timed out jobs
curl -s 'http://localhost:8002/jobs?status=timed_out' | jq

# Using helper script
./scripts/check_status.sh training
./scripts/check_stuck_jobs.sh  # Specifically for stuck jobs
```

### Filter by Approach

```bash
# All baseline jobs
curl -s 'http://localhost:8002/jobs?approach=baseline' | jq

# All approach1 jobs
curl -s 'http://localhost:8002/jobs?approach=approach1' | jq

# All approach3 jobs
curl -s 'http://localhost:8002/jobs?approach=approach3' | jq

# Using helper script
./scripts/check_status.sh '' baseline
```

### Filter by Mode

```bash
# All hang jobs
curl -s 'http://localhost:8002/jobs?mode=hang' | jq

# All error jobs
curl -s 'http://localhost:8002/jobs?mode=error' | jq

# All normal jobs
curl -s 'http://localhost:8002/jobs?mode=normal' | jq
```

### Combine Filters

```bash
# Training jobs from baseline approach
curl -s 'http://localhost:8002/jobs?status=training&approach=baseline' | jq

# Completed jobs from approach3
curl -s 'http://localhost:8002/jobs?status=completed&approach=approach3' | jq

# Failed error jobs
curl -s 'http://localhost:8002/jobs?status=failed&mode=error' | jq

# Baseline hang jobs that are stuck
curl -s 'http://localhost:8002/jobs?status=training&approach=baseline&mode=hang' | jq

# Using helper script
./scripts/check_status.sh training baseline
```

### Extract Specific Fields

```bash
# Just job IDs and status
curl -s http://localhost:8002/jobs | jq '.jobs[] | {job_id, status}'

# Count jobs by status
curl -s http://localhost:8002/jobs | jq '.summary.by_status'

# List stuck job IDs
curl -s 'http://localhost:8002/jobs?status=training' | jq -r '.jobs[].job_id'

# Jobs with errors
curl -s http://localhost:8002/jobs | jq '.jobs[] | select(.error_message != null)'
```

### Quick Status Checks

```bash
# How many jobs are stuck?
curl -s 'http://localhost:8002/jobs?status=training' | jq '.total'

# Summary of all statuses
curl -s http://localhost:8002/jobs | jq '.summary'

# Are there any failed jobs?
curl -s 'http://localhost:8002/jobs?status=failed' | jq '.total'

# Check if any jobs timed out
curl -s 'http://localhost:8002/jobs?status=timed_out' | jq '.total'
```

---

## Helper Scripts

### Check All Jobs
```bash
./scripts/check_status.sh
```

### Check Jobs with Filters
```bash
./scripts/check_status.sh training           # Only training jobs
./scripts/check_status.sh completed          # Only completed jobs
./scripts/check_status.sh training baseline  # Training jobs from baseline
./scripts/check_status.sh failed approach1   # Failed jobs from approach1
```

### Check Stuck Jobs
```bash
./scripts/check_stuck_jobs.sh
```
Shows all jobs in 'training' status with helpful analysis of why they're stuck.

---

## Testing Workflow

### 1. Submit Test Jobs

```bash
# Submit different types of jobs
./scripts/test_normal.sh   # Normal completion
./scripts/test_hang.sh     # Infinite loop
./scripts/test_error.sh    # Crash
```

### 2. Check Database State

```bash
# See all jobs
./scripts/check_status.sh

# See only stuck jobs
./scripts/check_stuck_jobs.sh

# See completed jobs
./scripts/check_status.sh completed
```

### 3. Filter by Approach

```bash
# See how baseline handles jobs
curl -s 'http://localhost:8002/jobs?approach=baseline' | jq '.summary'

# See how approach3 handles jobs
curl -s 'http://localhost:8002/jobs?approach=approach3' | jq '.summary'
```

### 4. Analyze Failures

```bash
# Find all stuck jobs
curl -s 'http://localhost:8002/jobs?status=training' | jq '.jobs[] | {job_id, mode, approach, worker_id}'

# Find all hang jobs (should be caught by approach3)
curl -s 'http://localhost:8002/jobs?mode=hang' | jq '.jobs[] | {job_id, status, approach}'

# Find all jobs that timed out (approach3 only)
curl -s 'http://localhost:8002/jobs?status=timed_out' | jq
```

---

## Response Codes

- `200 OK` - Request successful
- `404 Not Found` - Job not found
- `422 Unprocessable Entity` - Invalid request parameters
- `500 Internal Server Error` - Server error

---

## Tips

1. **Use `jq` for formatting**: Always pipe to `jq` for readable JSON output
2. **Quote URLs with query params**: Use single quotes to prevent shell expansion
   ```bash
   curl -s 'http://localhost:8002/jobs?status=training' | jq
   ```
3. **Check summary first**: The `/jobs` endpoint always includes a summary of all statuses
4. **Use helper scripts**: Faster than typing curl commands
5. **Combine filters**: You can filter by multiple criteria at once

---

## Common Queries

```bash
# How many jobs are currently stuck?
curl -s 'http://localhost:8002/jobs?status=training' | jq '.total'

# What's the overall success rate?
curl -s http://localhost:8002/jobs | jq '.summary.by_status'

# Which worker is processing what?
curl -s 'http://localhost:8002/jobs?status=training' | jq '.jobs[] | {job_id, worker_id}'

# What jobs failed from baseline?
curl -s 'http://localhost:8002/jobs?status=failed&approach=baseline' | jq

# Did approach3 catch any timeouts?
curl -s 'http://localhost:8002/jobs?status=timed_out&approach=approach3' | jq
```
