from fastapi import FastAPI
from contextlib import asynccontextmanager
from core.database import engine, Base
from utils.logging import get_logger
from job_queue.job_queue import QueueManager
from api import job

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

    #restore pending jobs -> later implementation

    yield



app = FastAPI(lifespan=lifespan, title="Distributed Job Queue System")


@app.get("/")
async def root():
    """
    Health check endpoint.
    """
    return {"message": "Job Queue API is running!"}


app.include_router(job.router)







