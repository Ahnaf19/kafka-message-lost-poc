# POC: Auto-Recovery Testing
# Database models and connection (SQLite)

from sqlalchemy import create_engine, Column, String, DateTime, Integer, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from datetime import datetime, timedelta
import os
from typing import Optional

# SQLite database path
DATABASE_PATH = os.getenv("DATABASE_PATH", "./data/db.sqlite")
DATABASE_URL = f"sqlite:///{DATABASE_PATH}"

# Create engine with SQLite-specific settings
engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False},  # Allow multi-threaded access
    echo=False  # Set to True for SQL debugging
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class Job(Base):
    """Training job model"""
    __tablename__ = "training_jobs"

    id = Column(String, primary_key=True)
    status = Column(String, nullable=False, index=True)  # queued, training, completed, failed, timed_out
    duration_seconds = Column(Integer, nullable=False)  # Expected training duration
    mode = Column(String, nullable=False)  # normal, hang, error

    # Timing fields
    created_at = Column(DateTime, nullable=False)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    timeout_at = Column(DateTime, nullable=True, index=True)  # For Approach 3 monitor

    # Version for optimistic locking (idempotency)
    version = Column(Integer, nullable=False, default=1)

    # Metadata
    approach = Column(String, nullable=True)  # baseline, approach1, approach3
    worker_id = Column(String, nullable=True)  # Which worker picked it up
    error_message = Column(String, nullable=True)

    def __repr__(self):
        return f"<Job(id={self.id}, status={self.status}, mode={self.mode}, approach={self.approach})>"


def init_db():
    """Initialize database and create tables"""
    Base.metadata.create_all(bind=engine)
    print(f"✅ Database initialized at {DATABASE_PATH}")


def get_db() -> Session:
    """Dependency for FastAPI to get DB session"""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def create_job(
    db: Session,
    job_id: str,
    duration_seconds: int,
    mode: str,
    approach: Optional[str] = None
) -> Job:
    """Create a new training job"""
    # Use SQLite's datetime('now') function
    job = Job(
        id=job_id,
        status="queued",
        duration_seconds=duration_seconds,
        mode=mode,
        approach=approach,
        version=1
    )
    # Set created_at using Python (SQLite doesn't have NOW())
    job.created_at = datetime.utcnow()

    db.add(job)
    db.commit()
    db.refresh(job)
    return job


def update_job_status(
    db: Session,
    job_id: str,
    new_status: str,
    expected_version: int,
    worker_id: Optional[str] = None,
    error_message: Optional[str] = None,
    set_timeout: Optional[timedelta] = None
) -> bool:
    """
    Update job status with optimistic locking (idempotency guarantee)

    Returns True if update succeeded, False if version mismatch (already processed)
    """
    # Build update statement with version check
    now = datetime.utcnow()

    # Start with base update
    updates = {
        "status": new_status,
        "version": expected_version + 1
    }

    # Add optional fields
    if new_status == "training":
        updates["started_at"] = now
    elif new_status in ["completed", "failed", "timed_out"]:
        updates["completed_at"] = now

    if worker_id:
        updates["worker_id"] = worker_id

    if error_message:
        updates["error_message"] = error_message

    if set_timeout:
        updates["timeout_at"] = now + set_timeout

    # Execute update with version check (optimistic locking)
    result = db.execute(
        text("""
            UPDATE training_jobs
            SET status = :status,
                version = :version,
                started_at = COALESCE(:started_at, started_at),
                completed_at = COALESCE(:completed_at, completed_at),
                worker_id = COALESCE(:worker_id, worker_id),
                error_message = COALESCE(:error_message, error_message),
                timeout_at = COALESCE(:timeout_at, timeout_at)
            WHERE id = :job_id
              AND version = :expected_version
        """),
        {
            "job_id": job_id,
            "status": updates["status"],
            "version": updates["version"],
            "expected_version": expected_version,
            "started_at": updates.get("started_at"),
            "completed_at": updates.get("completed_at"),
            "worker_id": worker_id,
            "error_message": error_message,
            "timeout_at": updates.get("timeout_at")
        }
    )

    db.commit()

    # Check if update succeeded (rowcount > 0 means version matched)
    return result.rowcount > 0


def get_job(db: Session, job_id: str) -> Optional[Job]:
    """Get job by ID"""
    return db.query(Job).filter(Job.id == job_id).first()


def get_timed_out_jobs(db: Session) -> list[Job]:
    """
    Get jobs that have timed out (for Approach 3 monitor)

    Finds jobs where:
    - status = 'training'
    - timeout_at < NOW()
    """
    now = datetime.utcnow()
    return db.query(Job).filter(
        Job.status == "training",
        Job.timeout_at < now
    ).all()


def get_all_jobs(
    db: Session,
    status: Optional[str] = None,
    approach: Optional[str] = None,
    mode: Optional[str] = None,
    limit: int = 100
) -> list[Job]:
    """
    Get all jobs with optional filtering (for debugging/monitoring)

    Args:
        db: Database session
        status: Filter by status (queued, training, completed, failed, timed_out)
        approach: Filter by approach (baseline, approach1, approach3)
        mode: Filter by mode (normal, hang, error)
        limit: Maximum number of jobs to return

    Returns:
        List of Job objects matching the filters
    """
    query = db.query(Job)

    # Apply filters if provided
    if status:
        query = query.filter(Job.status == status)
    if approach:
        query = query.filter(Job.approach == approach)
    if mode:
        query = query.filter(Job.mode == mode)

    # Order by newest first and apply limit
    return query.order_by(Job.created_at.desc()).limit(limit).all()


def get_job_counts_by_status(db: Session) -> dict:
    """
    Get count of jobs grouped by status

    Returns:
        Dict with status as key and count as value
    """
    from sqlalchemy import func

    results = db.query(
        Job.status,
        func.count(Job.id).label('count')
    ).group_by(Job.status).all()

    return {status: count for status, count in results}
