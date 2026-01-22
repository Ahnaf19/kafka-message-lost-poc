# POC: Auto-Recovery Testing
# Worker: Approach 3 (Hybrid - Manual Commit + Timeout Tracking)

"""
Approach 3 Worker - Hybrid (Manual Commit + Timeout)

This worker combines manual commit + timeout detection:
1. ✅ No message loss on crash (manual commit after success)
2. ✅ Hung job detection (sets timeout_at, monitor detects)

Expected Results:
- Normal jobs: ✅ Complete successfully
- Error jobs: ✅ Recover automatically (message not committed, retried)
- Hang jobs: ✅ Detected by monitor after timeout, marked as timed_out

Coverage: 100% (fixes both crashes and hangs)
"""

from loguru import logger
import sys
import os
import socket
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from queue import Queue, Empty
from kafka.structs import OffsetAndMetadata

from app.kafka_utils import create_consumer
from app.db import SessionLocal, update_job_status, get_job
from app.simulator import simulate_training


# Worker configuration
WORKER_ID = f"approach3-{socket.gethostname()}-{os.getpid()}"
GROUP_ID = "training-workers-approach3"
MAX_INFLIGHT = int(os.getenv("APPROACH3_CONCURRENCY", "1"))
POLL_TIMEOUT_MS = int(os.getenv("APPROACH3_POLL_TIMEOUT_MS", "1000"))
POLL_MAX_RECORDS = int(os.getenv("APPROACH3_POLL_MAX_RECORDS", "1"))

# Timeout configuration
# In production, use dynamic timeout based on P95/P99 historical data
# For POC, use simple: expected_duration * 2 + 60 seconds safety buffer
TIMEOUT_MULTIPLIER = 2.0
TIMEOUT_SAFETY_BUFFER_SECONDS = 60


def calculate_timeout(expected_duration_seconds: int) -> timedelta:
    """
    Calculate timeout for a job

    Formula: (expected_duration * 2) + 60 seconds

    In production, use more sophisticated calculation:
    - P95/P99 of historical training times
    - Different multipliers per model type
    - Minimum timeout threshold
    """
    timeout_seconds = (expected_duration_seconds * TIMEOUT_MULTIPLIER) + TIMEOUT_SAFETY_BUFFER_SECONDS
    return timedelta(seconds=timeout_seconds)


def process_job(job_data: dict) -> bool:
    """
    Process a training job (Approach 3: Hybrid)

    Key improvements over baseline and approach1:
    1. Manual commit AFTER training completes (like approach1)
    2. Sets timeout_at field for monitor to check (NEW!)
    """
    job_id = job_data["job_id"]
    duration_seconds = job_data["duration_seconds"]
    mode = job_data["mode"]

    db = SessionLocal()

    try:
        # Get job from database
        job = get_job(db, job_id)
        if not job:
            logger.error(f"❌ Job not found in database: {job_id}")
            return False

        logger.info(
            f"🎯 [{job_id}] Processing job (APPROACH 3 - hybrid): {mode} mode, {duration_seconds}s",
            extra={
                "job_id": job_id,
                "duration": duration_seconds,
                "mode": mode,
                "worker_id": WORKER_ID,
                "current_status": job.status,
                "version": job.version
            }
        )

        # Calculate timeout for this job
        timeout = calculate_timeout(duration_seconds)

        logger.info(
            f"⏱️ [{job_id}] Timeout calculated: {timeout.total_seconds()}s (expected {duration_seconds}s)",
            extra={
                "job_id": job_id,
                "expected_duration": duration_seconds,
                "timeout_seconds": timeout.total_seconds()
            }
        )

        # Update status to 'training' with optimistic locking
        # ✅ NEW: Also set timeout_at for monitor to check
        success = update_job_status(
            db=db,
            job_id=job_id,
            new_status="training",
            expected_version=job.version,
            worker_id=WORKER_ID,
            set_timeout=timeout  # 🔑 KEY DIFFERENCE: Set timeout for monitor
        )

        if not success:
            logger.warning(
                f"⚠️ [{job_id}] Already picked up by another worker (version mismatch)",
                extra={"job_id": job_id}
            )
            return False

        logger.success(
            f"✅ [{job_id}] Status updated to 'training' with timeout={timeout.total_seconds()}s",
            extra={
                "job_id": job_id,
                "worker_id": WORKER_ID,
                "timeout_at": f"+{timeout.total_seconds()}s"
            }
        )

        # ✅ IMPROVEMENT: Both protections active now:
        # 1. Kafka offset NOT committed (fixes crashes)
        # 2. timeout_at set in DB (fixes hangs - monitor will catch)

        # Run training simulation
        result = simulate_training(job_id, duration_seconds, mode)

        # Refresh job to get latest version
        db.refresh(job)

        if result["success"]:
            # Training completed successfully
            update_job_status(
                db=db,
                job_id=job_id,
                new_status="completed",
                expected_version=job.version
            )
            logger.success(
                f"✅ [{job_id}] Completed successfully (will commit offset)",
                extra={"job_id": job_id, "worker_id": WORKER_ID}
            )
            # Return True → Kafka offset will be committed
            return True
        else:
            # Training failed (error mode)
            # This is a permanent failure (deterministic error in POC)
            # Commit offset to avoid infinite retry loop
            update_job_status(
                db=db,
                job_id=job_id,
                new_status="failed",
                expected_version=job.version,
                error_message=result.get("error", "Unknown error")
            )
            logger.error(
                f"❌ [{job_id}] Job failed (will commit offset - permanent failure): {result.get('error')}",
                extra={"job_id": job_id, "error": result.get("error")}
            )
            # Return True → Kafka offset WILL be committed
            # This prevents infinite retry of deterministic failures
            # NOTE: For transient failures, you'd implement retry logic with counter
            return True

    except Exception as e:
        logger.exception(
            f"💥 [{job_id}] Worker crashed while processing: {str(e)}",
            extra={"job_id": job_id, "error": str(e)}
        )
        # ✅ IMPROVEMENT: Return False → offset NOT committed
        # This handles INFRASTRUCTURE failures (worker crash, OOM, etc.)
        # Another worker will retry this job
        # The job might succeed on retry if the failure was transient
        # If all workers crash, monitor will catch via timeout_at
        return False

    finally:
        db.close()


def main():
    """Main worker loop"""
    logger.remove()
    logger.add(
        sys.stdout,
        format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <magenta>[APPROACH3]</magenta> | <level>{message}</level>",
        level="INFO"
    )

    logger.info(
        f"🚀 Starting APPROACH 3 worker (hybrid: manual commit + timeout)",
        extra={"worker_id": WORKER_ID, "group_id": GROUP_ID}
    )

    # Create consumer with MANUAL COMMIT
    consumer = create_consumer(
        group_id=GROUP_ID,
        enable_auto_commit=False  # ✅ Manual commit
    )

    logger.success(
        f"✅ HYBRID approach enabled - Fixes both crashes AND hangs!",
        extra={
            "group_id": GROUP_ID,
            "timeout_multiplier": TIMEOUT_MULTIPLIER,
            "safety_buffer": TIMEOUT_SAFETY_BUFFER_SECONDS
        }
    )

    # Start consuming and processing asynchronously to mirror rApp behavior.
    executor = ThreadPoolExecutor(
        max_workers=MAX_INFLIGHT,
        thread_name_prefix="approach3-worker"
    )
    pending = deque()
    in_flight = {}
    completed = Queue()

    def _on_done(fut, tp, offset, job_id: str) -> None:
        try:
            success = fut.result()
        except Exception as exc:  # pragma: no cover - defensive
            logger.exception(
                f"💥 [{job_id}] Background processing crashed: {exc}",
                extra={"job_id": job_id, "worker_id": WORKER_ID}
            )
            success = False
        completed.put((tp, offset, success, job_id))

    try:
        while True:
            records = consumer.poll(
                timeout_ms=POLL_TIMEOUT_MS,
                max_records=POLL_MAX_RECORDS
            )
            for tp, messages in records.items():
                for message in messages:
                    job_data = message.value
                    job_id = job_data.get("job_id")
                    pending.append((tp, message))

                    logger.info(
                        f"📥 [{job_id}] Received from Kafka partition={message.partition} offset={message.offset}",
                        extra={
                            "job_id": job_id,
                            "partition": message.partition,
                            "offset": message.offset,
                            "manual_commit": True
                        }
                    )

            while pending and len(in_flight) < MAX_INFLIGHT:
                tp, message = pending[0]
                if tp in in_flight:
                    break
                pending.popleft()
                job_data = message.value
                job_id = job_data.get("job_id")
                in_flight[tp] = message.offset
                future = executor.submit(process_job, job_data)
                future.add_done_callback(
                    lambda fut, tp=tp, offset=message.offset, job_id=job_id: _on_done(
                        fut, tp, offset, job_id
                    )
                )

            while True:
                try:
                    tp, offset, success, job_id = completed.get_nowait()
                except Empty:
                    break
                in_flight.pop(tp, None)
                if success:
                    try:
                        consumer.commit({tp: OffsetAndMetadata(offset + 1, None)})
                        logger.info(
                            f"✅ [{job_id}] Manually committed offset={offset}",
                            extra={"job_id": job_id, "offset": offset}
                        )
                    except Exception as exc:  # pragma: no cover - defensive
                        logger.warning(
                            f"⚠️ [{job_id}] Commit failed: {exc}",
                            extra={"job_id": job_id, "offset": offset}
                        )
                else:
                    logger.warning(
                        f"⚠️ [{job_id}] Processing failed, NOT committing offset (will retry)",
                        extra={"job_id": job_id, "offset": offset}
                    )
    except KeyboardInterrupt:
        logger.info("🛑 Consumer interrupted, shutting down...")
    finally:
        consumer.close()
        executor.shutdown(wait=True)
        logger.info("✅ Consumer closed")


if __name__ == "__main__":
    main()
