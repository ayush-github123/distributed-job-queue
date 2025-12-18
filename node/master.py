import json
import asyncio
from utils.logging import get_logger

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
            self.handle_registration, self.host, self.port
        )

        try:
            job_task = asyncio.create_task(self.dispatch_jobs())
        except asyncio.CancelledError as e:
            logger.info("Shutting down master due to cancellation/interruption")
        finally:
            logger.info("Shutting down master gracefully")
            job_task.cancel()
    
        async with server:
            await asyncio.gather(
                server.serve_forever(),
                self.dispatch_jobs()
            )


    async def handle_registration(self, reader, writer):
        try:
            data = await reader.readline()
            if not data:
                return 
            
            info = json.loads(data.decode())
            type = info.get("type")
            worker_id = info["id"]

            if type == "register":
                worker_host = info["host"]
                worker_port = info["port"]

                if worker_id not in self.workers:
                    logger.info(f"New worker -> {worker_id}")
                    self.worker_order.append(worker_id)
                
                self.workers[worker_id] = {
                    "host": worker_host,
                    "port": worker_port,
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
            return 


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



    async def send_job_to_worker(self, worker_id, job):
        """send jobs to the workers"""
        try:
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
    


    

