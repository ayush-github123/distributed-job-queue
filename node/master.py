import json
import asyncio
from utils.logging import get_logger
from core.database import get_db
from sqlalchemy import select, update
from models.job import Job, JobStatus

logger = get_logger(__name__, worker=False)



class MasterNode:
    def __init__(self, queue_manager, host: str = "0.0.0.0", port: str = "9000"):
        self.queue_manager = queue_manager
        self.workers = {}
        self.host = host
        self.port = port

        #round robin
        self.worker_order = []
        self.rr_index = 0
    
    async def start(self):
        logger.info(f"MasterNode running at {self.host}:{self.port}")

        server = await asyncio.start_server(
            self.handle_worker, self.host, self.port
        )

        async with server:
            await asyncio.gather(
                server.serve_forever(),
                self.dispatch_jobs(),
                self.monitor_worker()
            )


    async def handle_worker(self, reader, writer):
        try:
            data = await reader.readline()
            if not data:
                return 
            
            info = json.loads(data.decode())
            msg_type = info.get("type")

            if msg_type == "register":
                try:
                    worker_id = info["id"]
                    worker_host = info["host"]
                    worker_port = info["port"]

                    if worker_id not in self.workers:
                        logger.info(f"New worker -> {worker_id}")
                        self.worker_order.append(worker_id)
                    
                    self.workers[worker_id] = {
                        "host": worker_host,
                        "port": worker_port,
                        "last_seen": asyncio.get_event_loop().time()
                    }

                    logger.info(f"Worker {worker_id} registered at {worker_host}:{worker_port}")
                    try:
                        writer.write(b"REGISTERED\n")
                        await writer.drain()
                    finally:
                        writer.close()
                        await writer.wait_closed()
                    # print(f"Available workers: {self.workers}")
                except Exception as e:
                    logger.error(f"Error registering the worker: {e}")
            
            elif msg_type == "heartbeat":
                try:
                    worker_id = info["id"]
                    if worker_id in self.workers:
                        self.workers[worker_id]["last_seen"] = asyncio.get_event_loop().time()
                        writer.write(b"heartbeat: OK \n")
                        # print("updated last seen")
                    else:
                        writer.write(b"Unkown worker\n")

                    await writer.drain()
                    writer.close()
                    await writer.wait_closed()
                except Exception as e:
                    logger.error(f"Error recieving heartbeat: {e}")

            elif msg_type == "result":
                try:
                    job_id = info["job_id"]                                                                         
                    status = info["status"]

                    if status == "success":
                        await self.update_job_status(job_id, JobStatus.completed)
                    elif status == "failed":
                        await self.handle_retry(job_id)
                        # await self.update_job_status(job_id, JobStatus.failed)
                except Exception as e:
                    logger.error(f"Error getting the result: {e}")

        except Exception as e:
            logger.error(f"Error handling the worker: {e}")
            return 
        

    async def handle_retry(self, job_id):           #TODO: Backoff retry logic
        """Handle retry logic"""
        try:
            async for db in get_db():
                result = await db.execute(
                select(Job).where(Job.id == job_id)
                )
                job = result.scalar_one()

                if job.retry_count < job.max_retries:
                    # increment retry count
                    await db.execute(
                        update(Job)
                        .where(Job.id == job_id)
                        .values(
                            status=JobStatus.pending,
                            retry_count=job.retry_count + 1
                        )
                    )
                    await db.commit()

                    await self.queue_manager.enqueue({
                        "id": job.id,
                        "priority": job.priority.value,
                        "command": job.command,
                        "max_retries": job.max_retries,
                        "status": JobStatus.pending.value,
                    })
                    # print(job.retry_count)
                    logger.info(f"Retrying job {job_id} ({job.retry_count}/{job.max_retries})")

                else:
                    await db.execute(
                        update(Job)
                        .where(Job.id == job_id)
                        .values(status=JobStatus.failed)
                    )
                    await db.commit()

                    logger.error(f"Job {job_id} FAILED permanently")

        except Exception as e:
            logger.info(f"Error retrying the job: {e}")
            


    async def monitor_worker(self):
        """Monitor the heartbeat of workers and remove if dead/not responding"""
        while True:
            now = asyncio.get_event_loop().time()

            for worker_id in list(self.workers.keys()):
                if now - self.workers[worker_id]["last_seen"] > 10:
                    logger.error(f"Worker {worker_id} TIMED OUT — removing the worker")

                    del self.workers[worker_id]

                    if worker_id in self.worker_order:
                        self.worker_order.remove(worker_id)

                    self.rr_index = 0
                    
            await asyncio.sleep(5)


    async def dispatch_jobs(self):
        """Continuosly pull jobs from the queue and distribute it to workers"""
        logger.info("Job dispatcher started")

        while True:
            if not self.worker_order:
                logger.warning("No workers online")
                await asyncio.sleep(1)
                continue

            try:
                priority, job = await asyncio.wait_for(self.queue_manager.dequeue(), timeout=1.0)
            except asyncio.TimeoutError:
                await asyncio.sleep(0.1)
                continue

            if not job:
                logger.info("JOB NOT FOUND")
                await asyncio.sleep(0.5)
                continue

            worker_id = await self.get_next_worker()
            if worker_id is None:
                logger.warning("No workers available")
                continue

            logger.info(f"Dispatching job {job['id']} to Worker-{worker_id}")
            await self.send_job_to_worker(worker_id, job)


    async def update_job_status(self, job_id, status: JobStatus):
        try:
            async for db in get_db():
                await db.execute(
                        update(Job)
                        .where(Job.id == job_id)
                        .values(
                            status=status
                        )
                    )
                await db.commit()
                return
        except Exception as e:
            logger.error("Could not udpate job status")


    async def send_job_to_worker(self, worker_id, job):
        """send jobs to the workers"""
        try:
            await self.update_job_status(job["id"], JobStatus.running)
            info = self.workers[worker_id]
            host = info["host"]
            port = info["port"]

            reader, writer = await asyncio.open_connection(host, port)
            writer.write((json.dumps(job) + "\n").encode())
            await writer.drain()

            ack = await reader.readline()
            logger.info(f"Worker-{worker_id} ACK: {ack.decode().strip()}")

        except Exception as e:
            logger.error(f"Failed to send job {job['id']} → Worker-{worker_id}: {e}")

        finally:
            writer.close()
            await writer.wait_closed()


    async def get_next_worker(self):
        """round-robin algo to get the next worker"""
        if not self.worker_order:
            return None
        
        worker_id = self.worker_order[self.rr_index]
        # print(worker_id)
        self.rr_index = (self.rr_index + 1) % len(self.worker_order)
        return worker_id
    


    

