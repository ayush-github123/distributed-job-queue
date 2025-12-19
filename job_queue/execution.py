from utils.logging import get_logger
from core.database import get_db
from type.type import JobStatus
from models.job import Job
from sqlalchemy import update, select
import asyncio

logger = get_logger(__name__, worker=True)



class ProcessJob:
    def __init__(self, queue_manager):
        self.queue_manager = queue_manager
        self.running = True

    async def run(self):
        logger.info("Exec process has started running")
        #restore pending jobs first
        
        try:
            while self.running:
                try:
                    priority, job = await asyncio.wait_for(self.queue_manager.dequeue(), timeout=1.0)
                except asyncio.TimeoutError:
                    await asyncio.sleep(0.1)
                    continue

                if not job:
                    logger.info("JOB NOT FOUND")
                    await asyncio.sleep(0.5)
                    continue

                logger.info(f"job picked : {job["id"]}")
                await self.process_job(job)

        except asyncio.CancelledError:
            logger.info(f"Job cancelled.")
            raise
        finally:
            logger.info(f"Process exiting gracefully.")


    #UPDATE: shifted all db related tasks to master
    #only master should update/access the db to avoid race condition + to apply retry logic efficiently
    #Worker should just execute tasks and not return the result


    async def process_job(self, job):
        # async for db in get_db():
            try:
                logger.info("Job processing has been started")

                # await db.execute(
                #     update(Job)
                #     .where(Job.id == job["id"])
                #     .values(status=JobStatus.running)
                # )
                # await db.commit()

                process = await asyncio.subprocess.create_subprocess_shell(         #didnt used _shell due to security reason as malicious command can be injected via string
                    job["command"],                                                 #but _exec cannot execute shell like -> echo "hello" >> hi.txt
                    stdin=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE
                )

                stdout, stderr = await process.communicate()

                if process.returncode == 0:
                    # await db.execute(
                    #     update(Job)
                    #     .where(Job.id == job["id"])
                    #     .values(
                    #         status=JobStatus.completed
                    #     )
                    # )
                    logger.info(f"Job {job["id"]} executed successfully")
                    result = {
                        "type": "result",
                        "job_id": job["id"],
                        "status": "success",
                        "error": "None"
                    }
                else:
                    # await db.execute(
                    #     update(Job)
                    #     .where(Job.id == job["id"])
                    #     .values(
                    #         status=JobStatus.failed
                    #     )
                    # )
                    logger.info(f"FAILED to execute Job {job["id"]}")
                    result = {
                        "type": "result",
                        "job_id": job["id"],
                        "status": "failed",
                        "error": process.returncode
                    }
                # await db.commit()
                return result
            except Exception as e:
                logger.error(f"Process Execution failed: {e}")
                # await db.rollback()
                return None

    async def stop(self):
        self.running = False
        logger.info(f"Process  stopping...")
