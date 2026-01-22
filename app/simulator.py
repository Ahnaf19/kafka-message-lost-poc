# POC: Auto-Recovery Testing
# Training simulator with configurable failure modes

import time
import random
from loguru import logger
from typing import Literal

TrainingMode = Literal["normal", "hang", "error"]


class TrainingSimulator:
    """
    Simulates training with three modes:
    - normal: Completes successfully after specified duration
    - hang: Hangs indefinitely (simulates infinite loop)
    - error: Raises exception after 50% of duration (simulates training crash)
    """

    def __init__(self, duration_seconds: int, mode: TrainingMode):
        self.duration_seconds = duration_seconds
        self.mode = mode

    def run(self, job_id: str) -> dict:
        """
        Run the training simulation

        Returns:
            dict with 'success': bool and optional 'error': str
        """
        logger.info(
            f"🎯 [{job_id}] Starting training simulation: {self.mode} mode, {self.duration_seconds}s",
            extra={
                "job_id": job_id,
                "duration_seconds": self.duration_seconds,
                "mode": self.mode
            }
        )

        if self.mode == "normal":
            return self._run_normal(job_id)
        elif self.mode == "hang":
            return self._run_hang(job_id)
        elif self.mode == "error":
            return self._run_error(job_id)
        else:
            raise ValueError(f"Unknown mode: {self.mode}")

    def _run_normal(self, job_id: str) -> dict:
        """Simulate normal successful training"""
        total_steps = 10
        step_duration = self.duration_seconds / total_steps

        for step in range(1, total_steps + 1):
            time.sleep(step_duration)
            progress = (step / total_steps) * 100

            logger.info(
                f"📊 [{job_id}] Training progress: {progress:.0f}%",
                extra={
                    "job_id": job_id,
                    "step": step,
                    "total_steps": total_steps,
                    "progress_pct": progress
                }
            )

        logger.success(
            f"✅ [{job_id}] Training completed successfully",
            extra={"job_id": job_id, "duration_seconds": self.duration_seconds}
        )

        return {"success": True}

    def _run_hang(self, job_id: str) -> dict:
        """
        Simulate hung training (infinite loop)

        This simulates the 5% case where training code gets stuck:
        - Actual infinite loop (while True)
        - Gradient explosion causing NaN
        - Deadlock on shared resource
        - Unexpectedly long training iteration
        """
        # Train normally for 50% of expected duration
        half_duration = self.duration_seconds / 2

        logger.info(
            f"📊 [{job_id}] Training progress: 50% (will hang now)",
            extra={
                "job_id": job_id,
                "mode": "hang",
                "simulating": "infinite_loop"
            }
        )

        time.sleep(half_duration)

        logger.warning(
            f"⚠️ [{job_id}] Training entering infinite loop (hang simulation)",
            extra={
                "job_id": job_id,
                "mode": "hang",
                "note": "This job will never complete without external intervention"
            }
        )

        # Infinite loop - this will never return
        while True:
            time.sleep(60)  # Sleep forever in 60s chunks
            logger.debug(
                f"💤 [{job_id}] Still hanging...",
                extra={"job_id": job_id, "mode": "hang"}
            )

    def _run_error(self, job_id: str) -> dict:
        """
        Simulate training error (crash)

        This simulates training code that crashes due to:
        - Out of memory
        - CUDA error
        - Invalid data
        - Assertion failure
        """
        # Train normally for 50% of expected duration
        half_duration = self.duration_seconds / 2

        logger.info(
            f"📊 [{job_id}] Training progress: 50% (will crash now)",
            extra={
                "job_id": job_id,
                "mode": "error",
                "simulating": "training_crash"
            }
        )

        time.sleep(half_duration)

        # Raise exception to simulate crash
        error_messages = [
            "CUDA out of memory",
            "RuntimeError: NaN detected in loss",
            "AssertionError: Invalid batch size",
            "MemoryError: Unable to allocate tensor"
        ]

        error_msg = random.choice(error_messages)

        logger.error(
            f"❌ [{job_id}] Training crashed: {error_msg}",
            extra={
                "job_id": job_id,
                "mode": "error",
                "error": error_msg
            }
        )

        raise RuntimeError(f"Training failed: {error_msg}")


def simulate_training(job_id: str, duration_seconds: int, mode: TrainingMode) -> dict:
    """
    Convenience function to run training simulation

    Usage:
        result = simulate_training(job_id="job-123", duration_seconds=30, mode="normal")
        if result["success"]:
            print("Training completed!")
        else:
            print(f"Training failed: {result['error']}")
    """
    simulator = TrainingSimulator(duration_seconds=duration_seconds, mode=mode)

    try:
        return simulator.run(job_id)
    except Exception as e:
        return {"success": False, "error": str(e)}
