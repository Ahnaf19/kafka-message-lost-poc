# POC: Auto-Recovery Testing
# Worker: Baseline (Auto-Commit) - Reproduces the Problem

"""
Baseline Worker - Demonstrates the Problem

This worker uses Kafka's auto-commit feature, which reproduces the issues:
1. ❌ Message loss on crash (auto-commit happens before processing completes)
2. ❌ No hung job detection (infinite loops go undetected)

Expected Results:
- Normal jobs: ✅ Complete successfully
- Error jobs: ✅ Marked failed (auto-commit still on)
- Crash mid-training: ❌ Job stuck in 'training' (offset auto-committed)
- Hang jobs: ❌ Job stuck in 'training' forever (no timeout detection)
"""

from loguru import logger
import sys
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from collections import deque
import time

from app.kafka_utils import create_consumer
from app.db import SessionLocal, update_job_status, get_job
from app.simulator import simulate_training


# Worker configuration
WORKER_ID = f"baseline-{socket.gethostname()}-{os.getpid()}"
GROUP_ID = "training-workers-baseline"
MAX_INFLIGHT = int(os.getenv("BASELINE_CONCURRENCY", "1"))
POLL_TIMEOUT_MS = int(os.getenv("BASELINE_POLL_TIMEOUT_MS", "1000"))
POLL_MAX_RECORDS = int(os.getenv("BASELINE_POLL_MAX_RECORDS", "1"))
COMMIT_LOG_SECONDS = float(os.getenv("BASELINE_COMMIT_LOG_SECONDS", "2.0"))


def process_job(job_data: dict) -> bool:
    """
    Process a training job (baseline approach)

    Uses auto-commit, so message is committed BEFORE training completes.
    This reproduces the problem: crashes cause message loss.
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
            f"🎯 [{job_id}] Processing job (BASELINE - auto-commit): {mode} mode, {duration_seconds}s",
            extra={
                "job_id": job_id,
                "duration": duration_seconds,
                "mode": mode,
                "worker_id": WORKER_ID,
                "current_status": job.status,
                "version": job.version
            }
        )

        # Update status to 'training' with optimistic locking
        success = update_job_status(
            db=db,
            job_id=job_id,
            new_status="training",
            expected_version=job.version,
            worker_id=WORKER_ID
        )

        if not success:
            logger.warning(
                f"⚠️ [{job_id}] Already picked up by another worker (version mismatch)",
                extra={"job_id": job_id}
            )
            return False

        logger.success(
            f"✅ [{job_id}] Status updated to 'training'",
            extra={"job_id": job_id, "worker_id": WORKER_ID}
        )

        # ⚠️ PROBLEM: At this point, Kafka may auto-commit the offset!
        # If the worker crashes during training, the message is lost.
        # The job will be stuck in 'training' status forever.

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
                f"✅ [{job_id}] Completed successfully",
                extra={"job_id": job_id, "worker_id": WORKER_ID}
            )
            return True
        else:
            # Training failed (error mode)
            update_job_status(
                db=db,
                job_id=job_id,
                new_status="failed",
                expected_version=job.version,
                error_message=result.get("error", "Unknown error")
            )
            logger.error(
                f"❌ [{job_id}] Job failed: {result.get('error')}",
                extra={"job_id": job_id, "error": result.get("error")}
            )
            return False

    except Exception as e:
        logger.exception(
            f"💥 [{job_id}] Worker crashed while processing: {str(e)}",
            extra={"job_id": job_id, "error": str(e)}
        )
        # ❌ PROBLEM: Job stuck in 'training', Kafka message already auto-committed
        return False

    finally:
        db.close()


def main():
    """Main worker loop"""
    logger.remove()
    logger.add(
        sys.stdout,
        format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>[BASELINE]</cyan> | <level>{message}</level>",
        level="INFO"
    )

    logger.info(
        f"🚀 Starting BASELINE worker",
        extra={"worker_id": WORKER_ID, "group_id": GROUP_ID}
    )

    # Create consumer with AUTO-COMMIT enabled (reproduces the problem)
    consumer = create_consumer(
        group_id=GROUP_ID,
        enable_auto_commit=True  # ❌ PROBLEM: Auto-commit enabled
    )

    logger.warning(
        f"⚠️ AUTO-COMMIT ENABLED - This will reproduce the stuck job problem!",
        extra={"group_id": GROUP_ID}
    )

    # Start consuming and processing asynchronously so auto-commit happens
    # while jobs are still running (mirrors production behavior).
    executor = ThreadPoolExecutor(
        max_workers=MAX_INFLIGHT,
        thread_name_prefix="baseline-worker"
    )
    in_flight = set()
    pending = deque()
    last_commit_log = time.monotonic()

    def _on_done(fut, job_id: str) -> None:
        in_flight.discard(fut)
        try:
            fut.result()
        except Exception as exc:  # pragma: no cover - defensive
            logger.exception(
                f"💥 [{job_id}] Background processing crashed: {exc}",
                extra={"job_id": job_id, "worker_id": WORKER_ID}
            )

    try:
        while True:
            records = consumer.poll(
                timeout_ms=POLL_TIMEOUT_MS,
                max_records=POLL_MAX_RECORDS
            )
            for _, messages in records.items():
                for message in messages:
                    job_data = message.value
                    job_id = job_data.get("job_id")
                    pending.append(job_data)

                    logger.info(
                        f"📥 [{job_id}] Received from Kafka partition={message.partition} offset={message.offset}",
                        extra={
                            "job_id": job_id,
                            "partition": message.partition,
                            "offset": message.offset,
                            "manual_commit": False
                        }
                    )

            while pending and len(in_flight) < MAX_INFLIGHT:
                job_data = pending.popleft()
                job_id = job_data.get("job_id")
                future = executor.submit(process_job, job_data)
                in_flight.add(future)
                future.add_done_callback(
                    lambda fut, job_id=job_id: _on_done(fut, job_id)
                )

            if in_flight and time.monotonic() - last_commit_log >= COMMIT_LOG_SECONDS:
                assignments = consumer.assignment()
                if assignments:
                    committed = {}
                    for tp in assignments:
                        try:
                            committed[f"{tp.topic}:{tp.partition}"] = consumer.committed(tp)
                        except Exception as exc:  # pragma: no cover - defensive
                            committed[f"{tp.topic}:{tp.partition}"] = f"error: {exc}"
                    logger.info(
                        "📌 Committed offsets snapshot",
                        extra={"committed": committed}
                    )
                last_commit_log = time.monotonic()
    except KeyboardInterrupt:
        logger.info("🛑 Consumer interrupted, shutting down...")
    finally:
        consumer.close()
        executor.shutdown(wait=True)
        logger.info("✅ Consumer closed")


if __name__ == "__main__":
    main()
