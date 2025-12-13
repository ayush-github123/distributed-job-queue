import asyncio
import itertools
from utils.logging import get_logger
from type.type import PRIORITY_MAP


logger = get_logger(__name__)


class QueueManager:
    def __init__(self):
        self.queue = asyncio.PriorityQueue()
        self.lock = asyncio.Lock()
        self._counter = itertools.count()  # unique sequence number for tie-breaking

    async def enqueue(self, job: dict):
        if not job:
            logger.error("NO job to enqueue")
            return
        priority = PRIORITY_MAP.get(job.get("priority"), 2)
        count = next(self._counter)
        
        
        async with self.lock:
            logger.info(f"Enqueueing in QueueManager {id(self)} - job={job}")
            try:
                await self.queue.put((priority, count,job))
                logger.debug(f"enqueued job {job.get('id')} with priority={priority}")
            except Exception as e:
                logger.error(f"Error enqueuing the job {job.get("id")}")
            
    async def dequeue(self):
        async with self.lock:
            logger.info(f"Dequeuing the job {id(self)}")
            try:
                priority, count, job = await self.queue.get()
                logger.info(f"dequeued job {job.get('id')} with priority={priority}")
            except Exception as e:
                logger.error("Couldn't dequeue the job")
                return None

            return priority, job


    #more to implement later
    #qsize(), clear_queue, is_empty() 


