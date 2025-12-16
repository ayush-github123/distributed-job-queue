from fastapi import FastAPI, APIRouter, status, Request, Depends, HTTPException
from schemas.job import JobCreate, JobResponse
from models.job import Job
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import select
from core.database import get_db
from utils.logging import get_logger
from job_queue.job_queue import QueueManager
import traceback


router = APIRouter(prefix="/jobs", tags=["jobs"])

logger = get_logger(__name__)

@router.post("/", response_model=JobResponse, status_code=status.HTTP_201_CREATED)
async def create_job(job_create: JobCreate, request: Request, db: AsyncSession=Depends(get_db)):
    """Creates new job, stores it in db and enqueues it in the queue"""
    queue_manager: QueueManager = request.app.state.queue_manager

    try:
        job=Job(
            command=job_create.command,
            priority=job_create.priority,
            max_retries=job_create.max_retries,
            cancellable=job_create.cancellable
        )

        db.add(job)
        await db.commit()
        await db.refresh(job)
        
        await queue_manager.enqueue(
            {
                "id": job.id,
                "priority": job.priority.value,
                "command": job.command,
                "max_retries": job.max_retries,
                "cancellable": job.cancellable,
                "status": job.status.value,
            }
        )


        logger.info("Job Created Successfully...")
        return job

    except SQLAlchemyError as e:
        await db.rollback()
        logger.error(f"failed to create job: {e}\n{traceback.format_exc()}")
        raise HTTPException(status_code=500, detail="db error while creating job.")





@router.get("/", response_model=list[JobResponse])
async def list_jobs(db: AsyncSession = Depends(get_db)):
    """Fetches all jobs"""
    try:
        result = await db.execute(select(Job).order_by(Job.created_at.desc()))  #sql commands to fetch result directly
        if not result:
            raise HTTPException(
                status_code=404,
                detail="Jobs not found"
            )
        jobs = result.scalars().all()
        return jobs
    
    except SQLAlchemyError as e:
        logger.error("Jobs not found")
        raise HTTPException(
            status_code=500,
            detail="Couldn't fetch the data"
        )




@router.get("/{job_id}", response_model=JobResponse)
async def get_job(job_id: int, db: AsyncSession = Depends(get_db)):
    """Fetch a single job by ID"""
    try:
        result = await db.execute(
            select(Job).where(Job.id == job_id)
        )
        job = result.scalar_one_or_none()

        if not job:
            raise HTTPException(
                status_code=404,
                detail=f"Job {job_id} not found"
            )

        return job

    except SQLAlchemyError as e:
        logger.error(f"Error fetching job {job_id}: {e}")
        raise HTTPException(
            status_code=500,
            detail="Database error while fetching job."
        )
