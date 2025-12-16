from utils.logging import get_logger
from core.database import get_db
from sqlalchemy import update, select
from type.type import JobStatus
from models.job import Job


logger = get_logger(__name__, worker=False)


async def restore_jobs(queue_manager):
    async for db in get_db():
        try:
            logger.info("Restoring jobs")

            result = await db.execute(
                select(Job).where(
                    Job.status.in_(
                        [JobStatus.pending, JobStatus.running]
                    )
                )
            )
            jobs = result.scalars().all()

            if not jobs:
                logger.info("NO JOBS LEFT PENDING")
                return 

            await db.execute(
                update(Job)
                .where(Job.status == JobStatus.running)
                .values(status=JobStatus.pending)
            )
            await db.commit()

            for job in jobs:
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

            logger.info(f"Restored {len(jobs)} jobs")

        except Exception as e:
            logger.exception(f"Failed to restore jobs: {e}")
            await db.rollback()


