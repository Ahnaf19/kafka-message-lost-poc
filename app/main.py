# POC: Auto-Recovery Testing
# FastAPI application for POC

from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session
from loguru import logger
import uuid
import sys

from app.db import init_db, get_db, create_job, get_job, get_all_jobs, get_job_counts_by_status
from app.kafka_utils import create_producer, send_training_job, close_producer

# Configure loguru
logger.remove()  # Remove default handler
logger.add(
    sys.stdout,
    format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <level>{message}</level>",
    level="INFO"
)

# Initialize FastAPI app
app = FastAPI(
    title="POC: Auto-Recovery Testing",
    description="API for testing training job auto-recovery approaches",
    version="1.0.0"
)

# Initialize Kafka producer (reused across requests)
producer = None


@app.on_event("startup")
async def startup_event():
    """Initialize database and Kafka producer on startup"""
    global producer

    logger.info("🚀 Starting POC API...")

    # Initialize database
    init_db()

    # Create Kafka producer
    producer = create_producer()

    logger.success("✅ POC API ready!")


@app.on_event("shutdown")
async def shutdown_event():
    """Close Kafka producer on shutdown"""
    global producer

    logger.info("🛑 Shutting down POC API...")

    if producer:
        close_producer(producer)

    logger.success("✅ POC API shutdown complete")


# Request/Response models
class TrainRequest(BaseModel):
    duration_seconds: int = Field(..., ge=1, le=300, description="Training duration in seconds (1-300)")
    mode: str = Field(..., pattern="^(normal|hang|error)$", description="Training mode: normal, hang, or error")
    approach: str = Field(
        default="baseline",
        pattern="^(baseline|approach1|approach3)$",
        description="Recovery approach to use"
    )


class TrainResponse(BaseModel):
    job_id: str
    status: str
    message: str


class JobStatusResponse(BaseModel):
    job_id: str
    status: str
    duration_seconds: int
    mode: str
    approach: str
    created_at: str
    started_at: str | None
    completed_at: str | None
    timeout_at: str | None
    worker_id: str | None
    error_message: str | None
    version: int


# Endpoints
@app.get("/")
async def root():
    """Health check endpoint"""
    return {
        "service": "POC Auto-Recovery Testing",
        "status": "healthy",
        "endpoints": {
            "POST /train": "Submit a training job",
            "GET /status/{job_id}": "Get job status",
            "GET /jobs": "List all jobs"
        }
    }


@app.post("/train", response_model=TrainResponse)
async def submit_training_job(
    request: TrainRequest,
    db: Session = Depends(get_db)
):
    """
    Submit a new training job

    The job will be:
    1. Created in database with status='queued'
    2. Sent to Kafka topic
    3. Picked up by appropriate worker (baseline/approach1/approach3)
    """
    # Generate unique job ID
    job_id = f"job-{uuid.uuid4().hex[:8]}"

    try:
        # Create job in database
        job = create_job(
            db=db,
            job_id=job_id,
            duration_seconds=request.duration_seconds,
            mode=request.mode,
            approach=request.approach
        )

        logger.info(
            f"📝 [{job_id}] Job created in database: {request.mode} mode, {request.duration_seconds}s, approach={request.approach}",
            extra={
                "job_id": job_id,
                "duration": request.duration_seconds,
                "mode": request.mode,
                "approach": request.approach
            }
        )

        # Send to Kafka
        success = send_training_job(
            producer=producer,
            job_id=job_id,
            duration_seconds=request.duration_seconds,
            mode=request.mode
        )

        if not success:
            raise HTTPException(status_code=500, detail="Failed to send job to Kafka")

        return TrainResponse(
            job_id=job_id,
            status="queued",
            message=f"Training job submitted successfully (approach: {request.approach})"
        )

    except Exception as e:
        logger.error(f"❌ Failed to submit job", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/status/{job_id}", response_model=JobStatusResponse)
async def get_job_status(
    job_id: str,
    db: Session = Depends(get_db)
):
    """Get status of a specific training job"""
    job = get_job(db=db, job_id=job_id)

    if not job:
        raise HTTPException(status_code=404, detail=f"Job not found: {job_id}")

    return JobStatusResponse(
        job_id=job.id,
        status=job.status,
        duration_seconds=job.duration_seconds,
        mode=job.mode,
        approach=job.approach or "unknown",
        created_at=job.created_at.isoformat() if job.created_at else None,
        started_at=job.started_at.isoformat() if job.started_at else None,
        completed_at=job.completed_at.isoformat() if job.completed_at else None,
        timeout_at=job.timeout_at.isoformat() if job.timeout_at else None,
        worker_id=job.worker_id,
        error_message=job.error_message,
        version=job.version
    )


@app.get("/jobs")
async def list_jobs(
    status: str = None,
    approach: str = None,
    mode: str = None,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """
    List all jobs with optional filtering

    Query Parameters:
    - status: Filter by status (queued, training, completed, failed, timed_out)
    - approach: Filter by approach (baseline, approach1, approach3)
    - mode: Filter by mode (normal, hang, error)
    - limit: Maximum number of jobs to return (default: 100)

    Examples:
    - GET /jobs - Get all jobs
    - GET /jobs?status=training - Get only jobs in training
    - GET /jobs?status=completed&approach=baseline - Get completed baseline jobs
    - GET /jobs?mode=hang - Get all hang jobs
    """
    jobs = get_all_jobs(
        db=db,
        status=status,
        approach=approach,
        mode=mode,
        limit=limit
    )

    # Get summary counts
    counts = get_job_counts_by_status(db=db)

    # Build filter info for response
    filters_applied = {}
    if status:
        filters_applied["status"] = status
    if approach:
        filters_applied["approach"] = approach
    if mode:
        filters_applied["mode"] = mode

    return {
        "total": len(jobs),
        "filters": filters_applied if filters_applied else None,
        "summary": {
            "by_status": counts,
            "total_jobs": sum(counts.values())
        },
        "jobs": [
            {
                "job_id": job.id,
                "status": job.status,
                "mode": job.mode,
                "approach": job.approach,
                "duration_seconds": job.duration_seconds,
                "created_at": job.created_at.isoformat() if job.created_at else None,
                "started_at": job.started_at.isoformat() if job.started_at else None,
                "completed_at": job.completed_at.isoformat() if job.completed_at else None,
                "timeout_at": job.timeout_at.isoformat() if job.timeout_at else None,
                "worker_id": job.worker_id,
                "error_message": job.error_message,
                "version": job.version
            }
            for job in jobs
        ]
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8002)
