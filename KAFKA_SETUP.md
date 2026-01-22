# Kafka Setup and Configuration - POC

## 📊 Current Configuration Overview

### **Workers Configured: 1 (Currently Running)**
- Only **`worker-baseline`** is active in docker-compose.yml
- **`worker-approach1`** and **`worker-approach3`** are commented out
- You can scale up to **multiple workers** of the same type

### **Can Submit Multiple Jobs? YES! ✅**
- You can submit as many jobs as you want
- Jobs are queued in Kafka topic
- Workers process them **one at a time** (configured with `max_poll_records=1`)
- Multiple workers can process jobs **in parallel**

---

## 🏗️ Kafka Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Kafka Cluster                               │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  Broker: poc-kafka (single broker)                                 │
│  ├─ Topic: training-jobs                                           │
│  │   ├─ Partition 0 (default - only 1 partition)                   │
│  │   │   ├─ Offset 0: {job_id: "job-abc", mode: "normal"}          │
│  │   │   ├─ Offset 1: {job_id: "job-xyz", mode: "hang"}            │
│  │   │   ├─ Offset 2: {job_id: "job-def", mode: "error"}           │
│  │   │   └─ Offset 3: ...                                          │
│  │   └─ (No other partitions in POC)                               │
│  └─ Other internal topics (__consumer_offsets, etc.)               │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│                      Consumer Groups                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  Group: training-workers-baseline                                  │
│  └─ Consumer: worker-baseline (poc-worker-baseline container)      │
│       └─ Assigned: Partition 0                                     │
│                                                                     │
│  Group: training-workers-approach1 (commented out)                 │
│  └─ Consumer: worker-approach1 (not running)                       │
│                                                                     │
│  Group: training-workers-approach3 (commented out)                 │
│  └─ Consumer: worker-approach3 (not running)                       │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│                         Producers                                   │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  Producer: API (poc-api container)                                 │
│  └─ Sends messages to: training-jobs topic                         │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 📋 Detailed Configuration

### 1. **Kafka Broker**

**Container:** `poc-kafka`
**Image:** `confluentinc/cp-kafka:7.5.0`

```yaml
# docker-compose.yml
kafka:
  environment:
    KAFKA_BROKER_ID: 1                              # Single broker
    KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'      # Coordination
    KAFKA_ADVERTISED_LISTENERS:
      - PLAINTEXT://kafka:29092                     # Internal (containers)
      - PLAINTEXT_HOST://localhost:9092             # External (host)
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1      # Single replica
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'        # Auto-create topics
```

**Key Points:**
- **Single broker** (not clustered - this is a POC)
- **Auto-creates topics** when first message is sent
- **2 listeners**:
  - `kafka:29092` - For inter-container communication
  - `localhost:9092` - For host machine access

---

### 2. **Topic Configuration**

**Topic Name:** `training-jobs`
**Created:** Automatically on first message
**Partitions:** **1** (default)
**Replication Factor:** 1 (single broker)

```python
# app/kafka_utils.py
TRAINING_TOPIC = os.getenv("TRAINING_TOPIC", "training-jobs")
```

**Why only 1 partition?**
- Simplifies POC (easier to reason about order)
- In production, you'd have multiple partitions for parallelism
- All messages go to Partition 0

**Partition Assignment:**
```
Topic: training-jobs
├─ Partition 0: [All messages]
└─ (No other partitions)
```

---

### 3. **Producer Configuration**

**Who:** API container (`poc-api`)
**Code:** `app/kafka_utils.py` → `create_producer()`

```python
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],              # kafka:29092
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all',                                    # Wait for all replicas
    retries=3                                      # Retry on failure
)
```

**Configuration Details:**

| Setting | Value | Meaning |
|---------|-------|---------|
| `bootstrap_servers` | `kafka:29092` | Kafka broker address (internal) |
| `value_serializer` | JSON encoder | Converts dict to JSON bytes |
| `acks` | `'all'` | Wait for broker to confirm write |
| `retries` | `3` | Retry up to 3 times on failure |

**Message Format:**
```json
{
  "job_id": "job-abc123",
  "duration_seconds": 30,
  "mode": "normal"
}
```

**Sending Flow:**
```python
# app/main.py (API)
1. User submits job via POST /train
2. API creates job in database
3. API sends message to Kafka:
   producer.send(TRAINING_TOPIC, value=message)
4. Kafka assigns to Partition 0
5. Returns partition and offset to API
```

**Log Output:**
```
📤 [job-abc123] Sent to Kafka topic=training-jobs partition=0 offset=5
```

---

### 4. **Consumer Groups**

**Three separate consumer groups** (one per approach):

| Consumer Group | Workers | Topic | Auto-Commit |
|----------------|---------|-------|-------------|
| `training-workers-baseline` | worker-baseline | training-jobs | ✅ Yes (every 5s) |
| `training-workers-approach1` | worker-approach1 | training-jobs | ❌ No (manual) |
| `training-workers-approach3` | worker-approach3 | training-jobs | ❌ No (manual) |

**Why separate consumer groups?**
- Each approach tests independently
- Same job can be processed by all three approaches
- Each group maintains its own offset

**Code:**
```python
# app/worker_baseline.py
GROUP_ID = "training-workers-baseline"

# app/worker_approach1.py
GROUP_ID = "training-workers-approach1"

# app/worker_approach3.py
GROUP_ID = "training-workers-approach3"
```

---

### 5. **Consumer Configuration**

**Code:** `app/kafka_utils.py` → `create_consumer()`

```python
consumer = KafkaConsumer(
    TRAINING_TOPIC,                                # Subscribe to training-jobs
    bootstrap_servers=[KAFKA_BROKER],              # kafka:29092
    group_id=group_id,                             # Consumer group
    enable_auto_commit=enable_auto_commit,         # True for baseline, False for 1/3
    auto_commit_interval_ms=5000 if enable_auto_commit else None,
    auto_offset_reset='earliest',                  # Read from start if no offset
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=1000,                      # Poll timeout
    max_poll_records=1                             # Process one job at a time
)
```

**Configuration Details:**

| Setting | Baseline | Approach 1/3 | Meaning |
|---------|----------|--------------|---------|
| `group_id` | `training-workers-baseline` | `training-workers-approach1/3` | Consumer group name |
| `enable_auto_commit` | `True` ✅ | `False` ❌ | Auto-commit offsets? |
| `auto_commit_interval_ms` | `5000` (5s) | `None` | How often to auto-commit |
| `auto_offset_reset` | `'earliest'` | `'earliest'` | Start from beginning if no offset |
| `max_poll_records` | `1` | `1` | Process one message per poll |

**Key Settings Explained:**

1. **`max_poll_records=1`**
   - Process **one job at a time**
   - Prevents overwhelming worker with multiple jobs
   - Each job completes before next is polled

2. **`auto_offset_reset='earliest'`**
   - If consumer group has **no saved offset**, start from beginning
   - Ensures no messages are missed on first startup
   - Options: `'earliest'`, `'latest'`, `'none'`

3. **`consumer_timeout_ms=1000`**
   - If no messages for 1 second, return control to loop
   - Prevents blocking indefinitely
   - Allows worker to stay responsive

---

## 🔄 Partition Assignment & Load Balancing

### **Current Setup (1 Partition, 1 Worker)**

```
Topic: training-jobs (1 partition)
├─ Partition 0: [All messages]
    └─ Assigned to: worker-baseline (only consumer in group)

Consumer Group: training-workers-baseline
└─ Consumer: worker-baseline
    └─ Assigned Partitions: [0]
```

**All messages go to Partition 0, processed by the single worker.**

---

### **Scaling Up: Multiple Workers, Same Group**

If you scale to **3 workers in the same consumer group**:

```yaml
# docker-compose.yml
worker-baseline-1:
  ...
worker-baseline-2:
  ...
worker-baseline-3:
  ...
```

**With 1 partition:**
```
Partition 0 → worker-baseline-1 (ONLY THIS ONE)
worker-baseline-2 → IDLE (no partition assigned)
worker-baseline-3 → IDLE (no partition assigned)
```

**Problem:** Only 1 worker can consume from 1 partition!
**Kafka rule:** Each partition can only be assigned to ONE consumer in a group.

---

### **Solution: Multiple Partitions**

To utilize multiple workers, you need **multiple partitions**:

```bash
# Create topic with 3 partitions
docker exec -it poc-kafka kafka-topics \
  --create --topic training-jobs \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

**Result:**
```
Partition 0 → worker-baseline-1
Partition 1 → worker-baseline-2
Partition 2 → worker-baseline-3
```

**Load balancing:**
- Producer sends messages round-robin to partitions (by default)
- Each worker processes its assigned partition(s)
- 3 workers = 3x throughput

---

## 📊 Message Flow Diagram

```
┌──────────┐
│  Client  │
└────┬─────┘
     │ POST /train
     ▼
┌──────────────┐
│     API      │  1. Create job in DB (status='queued')
│  (Producer)  │  2. Send message to Kafka
└────┬─────────┘
     │ Message: {job_id, duration, mode}
     ▼
┌──────────────────────────────────────┐
│         Kafka Topic                  │
│    training-jobs (Partition 0)       │
│  Offset 0: job-1                     │
│  Offset 1: job-2 ← Current           │
│  Offset 2: job-3                     │
└────┬─────────────────────────────────┘
     │ Poll (consumer.poll())
     ▼
┌──────────────────────────────────────┐
│  Consumer Group:                     │
│  training-workers-baseline           │
│    └─ worker-baseline                │
│         (Partition 0 assigned)       │
└────┬─────────────────────────────────┘
     │ 3. Update DB (status='training')
     │ 4. Run training simulation
     ▼
┌──────────────┐
│  Simulator   │ ─── Normal: Complete
│              │ ─── Hang: Infinite loop
│              │ ─── Error: Raise exception
└────┬─────────┘
     │ 5. Update DB (status='completed'/'failed')
     ▼
┌──────────────┐
│  Kafka       │ 6a. Auto-commit: Offset committed automatically (baseline)
│  Offset      │ 6b. Manual commit: consumer.commit() (approach1/3)
└──────────────┘
```

---

## 🎯 Submitting Multiple Jobs

### **Yes, you can submit multiple jobs!**

```bash
# Submit 10 jobs quickly
for i in {1..10}; do
  curl -s -X POST http://localhost:8002/train \
    -H "Content-Type: application/json" \
    -d "{\"duration_seconds\": 5, \"mode\": \"normal\", \"approach\": \"baseline\"}" | jq -r '.job_id'
done
```

**What happens:**
1. API creates 10 jobs in database (all `status='queued'`)
2. API sends 10 messages to Kafka topic
3. Messages queued in Partition 0 (offsets 0-9)
4. Worker polls and processes **one at a time**:
   - Processes offset 0
   - Waits for completion
   - Processes offset 1
   - ...and so on

**Timeline:**
```
Time  Worker Action
0s    Process job-1 (5s duration)
5s    Complete job-1, process job-2
10s   Complete job-2, process job-3
15s   Complete job-3, process job-4
...
50s   All 10 jobs completed
```

**Check queue:**
```bash
# See all queued jobs
curl -s 'http://localhost:8002/jobs?status=queued' | jq '.total'

# See all training jobs
curl -s 'http://localhost:8002/jobs?status=training' | jq '.total'
```

---

## 🔧 Scaling Workers

### **Option 1: Docker Compose Scale (Same Approach)**

```bash
# Scale baseline workers to 3 instances
docker-compose up -d --scale worker-baseline=3
```

**Problem:** Still only 1 partition
**Result:** Only 1 worker active, 2 idle

---

### **Option 2: Create Multiple Partitions**

```bash
# Delete existing topic
docker exec -it poc-kafka kafka-topics \
  --delete --topic training-jobs \
  --bootstrap-server localhost:9092

# Create with 3 partitions
docker exec -it poc-kafka kafka-topics \
  --create --topic training-jobs \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092

# Now scale workers
docker-compose up -d --scale worker-baseline=3
```

**Result:**
```
worker-baseline-1 → Partition 0
worker-baseline-2 → Partition 1
worker-baseline-3 → Partition 2
```

**3x throughput!**

---

### **Option 3: Run Different Approaches in Parallel**

```bash
# Uncomment all workers in docker-compose.yml
# Then start all

docker-compose up -d
```

**Result:**
```
Consumer Group: training-workers-baseline
└─ worker-baseline → Processes all messages in topic

Consumer Group: training-workers-approach1
└─ worker-approach1 → Processes ALL THE SAME messages

Consumer Group: training-workers-approach3
└─ worker-approach3 → Processes ALL THE SAME messages
```

**Each consumer group sees all messages** (independent offsets)!

---

## 📊 Current Configuration Summary

| Component | Configuration | Value |
|-----------|---------------|-------|
| **Kafka Brokers** | Single broker | poc-kafka |
| **Topic** | Name | `training-jobs` |
| | Partitions | **1** (default) |
| | Replication | 1 (single broker) |
| **Producer** | Container | poc-api |
| | Serialization | JSON |
| | Acknowledgment | `acks='all'` |
| **Consumer Groups** | Active | 1 (`training-workers-baseline`) |
| | Inactive | 2 (approach1, approach3 commented out) |
| **Workers** | Running | 1 (worker-baseline) |
| | Max poll records | 1 (sequential processing) |
| | Auto-commit | Baseline: Yes (5s), Others: No |
| **Parallelism** | Current | 1 worker, 1 partition |
| | Max (with current setup) | 1 (limited by partition count) |
| | To scale | Need multiple partitions |

---

## 🧪 Testing Multiple Jobs

```bash
# Submit 5 jobs
for i in {1..5}; do
  echo "Submitting job $i"
  curl -s -X POST http://localhost:8002/train \
    -H "Content-Type: application/json" \
    -d '{"duration_seconds": 10, "mode": "normal", "approach": "baseline"}' | jq -r '.job_id'
  sleep 1
done

# Watch worker process them one by one
docker-compose logs -f worker-baseline

# Check queue status
watch -n 1 'curl -s http://localhost:8002/jobs | jq "{total: .total, summary: .summary}"'
```

---

## 📝 Key Takeaways

1. **Current Setup: 1 Worker**
   - Only `worker-baseline` is active
   - Processes jobs **sequentially** (one at a time)

2. **Can Submit Multiple Jobs: YES ✅**
   - Jobs queue in Kafka topic
   - Worker processes them in order (FIFO)

3. **Single Partition Limitation**
   - Only 1 partition = only 1 active consumer per group
   - To scale horizontally, need multiple partitions

4. **Independent Consumer Groups**
   - Each approach has its own consumer group
   - Same message can be processed by all groups
   - Each group tracks its own offset

5. **Sequential Processing**
   - `max_poll_records=1` ensures one job at a time
   - Prevents worker overload
   - Jobs complete before next is polled
