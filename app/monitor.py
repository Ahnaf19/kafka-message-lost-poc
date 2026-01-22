# POC: Auto-Recovery Testing
# Monitor Service for Approach 3

"""
Timeout Monitor for Approach 3

This service runs periodically to detect hung training jobs:
- Finds jobs with status='training' and timeout_at < NOW()
- Marks them as 'timed_out' with optimistic locking
- This catches the 5% of cases (hangs) that Kafka manual commit doesn't handle

Run interval: Every 30 seconds (configurable)
"""

from loguru import logger
import sys
import time
import os

from app.db import SessionLocal, get_timed_out_jobs, update_job_status


# Monitor configuration
MONITOR_INTERVAL_SECONDS = int(os.getenv("MONITOR_INTERVAL_SECONDS", "30"))


def check_and_recover_timed_out_jobs():
    """
    Check for timed out jobs and mark them as 'timed_out'

    This is the "5% layer" that catches hung training jobs.
    """
    db = SessionLocal()

    try:
        # Find jobs that have timed out
        timed_out_jobs = get_timed_out_jobs(db)

        if not timed_out_jobs:
            logger.debug("✅ No timed out jobs found")
            return

        logger.warning(
            f"⚠️ Found {len(timed_out_jobs)} timed out job(s)",
            extra={"count": len(timed_out_jobs)}
        )

        # Mark each timed out job
        for job in timed_out_jobs:
            logger.warning(
                f"⏱️ [{job.id}] Job timed out: {job.mode} mode, expected {job.duration_seconds}s, worker={job.worker_id}",
                extra={
                    "job_id": job.id,
                    "timeout_at": job.timeout_at.isoformat() if job.timeout_at else None,
                    "worker_id": job.worker_id,
                    "duration_expected": job.duration_seconds,
                    "mode": job.mode
                }
            )

            # Update status with optimistic locking
            success = update_job_status(
                db=db,
                job_id=job.id,
                new_status="timed_out",
                expected_version=job.version,
                error_message="Training exceeded timeout threshold (likely hung)"
            )

            if success:
                logger.error(
                    f"❌ [{job.id}] Marked as timed_out (likely hung training)",
                    extra={"job_id": job.id, "worker_id": job.worker_id}
                )
            else:
                logger.info(
                    f"⚠️ [{job.id}] Already processed by another service (version mismatch)",
                    extra={"job_id": job.id}
                )

    except Exception as e:
        logger.exception(
            f"💥 Error checking timed out jobs",
            extra={"error": str(e)}
        )

    finally:
        db.close()


def main():
    """Main monitor loop"""
    logger.remove()
    logger.add(
        sys.stdout,
        format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <red>[MONITOR]</red> | <level>{message}</level>",
        level="INFO"
    )

    logger.info(
        f"🚀 Starting timeout monitor (Approach 3)",
        extra={"interval_seconds": MONITOR_INTERVAL_SECONDS}
    )

    logger.info(
        f"⏱️ Monitor will check for timed out jobs every {MONITOR_INTERVAL_SECONDS}s"
    )

    try:
        while True:
            logger.debug(f"🔍 Checking for timed out jobs...")

            # Check for timed out jobs
            check_and_recover_timed_out_jobs()

            # Sleep until next check
            time.sleep(MONITOR_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        logger.info("🛑 Monitor interrupted, shutting down...")

    logger.info("✅ Monitor shutdown complete")


if __name__ == "__main__":
    main()
