from fastapi import FastAPI
from contextlib import asynccontextmanager
from core.database import engine, Base
from utils.logging import get_logger
from job_queue.job_queue import QueueManager
from job_queue.execution import ProcessJob
from job_queue.restore_jobs import restore_jobs
from node.master import MasterNode
from api import job
import asyncio

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        logger.info("DB initialized successfully.")
    except Exception as e:
        logger.error(f"DB initialization error: {e}")

    queue_manager = QueueManager()
    app.state.queue_manager = queue_manager
    logger.info("Queue manager initiated")

    #restore pending jobs
    await restore_jobs(queue_manager)

    masterNode = MasterNode(queue_manager)              #BUG - running master_node inside lifespan is making it reset at every request
    master_task = asyncio.create_task(masterNode.start())

    # processor = ProcessJob(queue_manager)
    # process_task = asyncio.create_task(processor.run())

    try:
        yield
    finally:
        # process_task.cancel()
        master_task.cancel()
        try:
            # await process_task
            await master_task
        except asyncio.CancelledError:
            pass



app = FastAPI(lifespan=lifespan, title="Distributed Job Queue System")


@app.get("/")
async def root():
    """
    Health check endpoint.
    """
    return {"message": "Job Queue API is running!"}


app.include_router(job.router)







