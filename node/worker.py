import asyncio
import json
import socket
import argparse
from utils.logging import get_logger
from job_queue.execution import ProcessJob

logger = get_logger(__name__, worker=True)



class Worker:
    def __init__(self, worker_id, worker_port, master_host: str, master_port: int):
        self.worker_id = worker_id
        self.worker_port = worker_port
        self.master_host = master_host
        self.master_port = master_port
        self.registered = False

        
    async def start(self):
        logger.info(f"Worker Node starting [{self.worker_id}] (listen={self.worker_port}, master={self.master_host}:{self.master_port})")
        
        await self.register()   #register the worker first

        if self.registered:     #if registered, then start the server
            server = await asyncio.start_server(self.recieve_jobs, "127.0.0.1", self.worker_port)
            logger.info(f"[{self.worker_id}] Listening for jobs on port {self.worker_port}")

        try:
            async with server:
                await asyncio.gather(
                    server.serve_forever(),
                    self.send_heartbeat(3)
                )
        except asyncio.CancelledError:
            logger.info(f"[{self.worker_id}] Server cancelled, shutting down")
        finally:
            logger.info(f"[{self.worker_id}] Worker stopped")


    async def send_message(self, payload, timeout: int = 3):
        """send message to master"""
        try:
            reader, writer = await asyncio.open_connection(self.master_host, self.master_port)
            writer.write((json.dumps(payload) + "\n").encode())
            await writer.drain()

            try:
                resp = await asyncio.wait_for(reader.readline(), timeout=timeout)
                text = resp.decode().strip() if resp else ""
            except asyncio.TimeoutError:
                text = ""

            writer.close()
            await writer.wait_closed()

            return text
        except Exception as e:
            logger.error(f"Error sending message to master: {e}")
            return None

        


    async def register(self, timeout: float = 3.0):
        worker_host = "127.0.0.1"   #fixed the worker_host for ease fn
        if worker_host not in ["127.0.0.1", "localhost"]:
            try:
                worker_host =  socket.gethostbyname(socket.gethostname())
            except Exception as e:
                logger.error("Could not resolve the hostname")
                worker_host = "127.0.0.1"

        payload = {
            "type": "register",
            "id": self.worker_id,
            "host": worker_host,
            "port": self.worker_port,
        }

        try:
            reader, writer = await asyncio.open_connection(self.master_host, self.master_port)
            writer.write((json.dumps(payload) + "\n").encode())
            await writer.drain()

            try:
                resp = await asyncio.wait_for(reader.readline(), timeout=timeout)
                text = resp.decode().strip() if resp else ""
            except asyncio.TimeoutError:
                text = ""

            writer.close()
            await writer.wait_closed()

        except Exception as e:
            logger.error(f"[{self.worker_id}] send_message error: {e}")
            return None

        if text:
            logger.info(f"[{self.worker_id}] Registered to master ({self.master_host}:{self.master_port}) -> resp: {text}")
            self.registered = True
        else:
            logger.error(f"[{self.worker_id}] Registration attempt failed (master unreachable)")

    
    async def recieve_jobs(self, reader, writer):               #should i give job directly to worker or should maintain an internal queue ?
        """recieve jobs from the master"""             
        try:
            data = await reader.readline()
            if not data:
                logger.error("No jobs to recieve")
                return

            job = json.loads(data.decode())
            logger.info(f"[{self.worker_id}] Received job {job.get('id')} from master")

            writer.write(b"OK\n")
            await writer.drain()

            #process_job
            try:
                process_jobs = ProcessJob(queue_manager=None)
                result = await process_jobs.process_job(job)
                if result:
                    resp = await self.send_message(result)
            except Exception as e:
                logger.error(f"[{self.worker_id}] Error processing job {job.get('id')}: {e}")

        except Exception as e:
            logger.error(f"[{self.worker_id}] Error receiving job: {e}")

        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    
    async def send_heartbeat(self, timeout: int=5):
        """sends heartbeats to the master to validate its presence"""
        while True:
            try:
                payload = {
                    "type": "heartbeat",
                    "id": self.worker_id
                }

                reader, writer = await asyncio.open_connection(self.master_host, self.master_port)
                writer.write((json.dumps(payload) + "\n").encode())
                await writer.drain()

                try:
                    resp = await asyncio.wait_for(reader.readline(), timeout=timeout)
                    text = resp.decode().strip() if resp else ""
                except asyncio.TimeoutError:
                    text = ""

                writer.close()
                await writer.wait_closed()

                if text:
                    logger.info(f"[{self.worker_id}] Heartbeat ack: {text}")
                else:
                    logger.error("Heartbeat Response not recieved")
            except Exception as e:
                logger.info(f"Error sending heartbeat: {e}")

            await asyncio.sleep(timeout)



async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True, help="Worker node ID (unique)")
    parser.add_argument("--port", type=int, required=True, help="Port to listen for jobs")
    parser.add_argument("--master_host", default="0.0.0.0", help="Master host")
    parser.add_argument("--master_port", type=int, default=9000, help="Master port")
    # parser.add_argument("--workers", type=int, default=2, help="Number of local workers")

    args = parser.parse_args()

    worker = Worker(
        worker_id=args.id,
        worker_port=args.port,
        master_host=args.master_host,
        master_port=args.master_port
    )

    await worker.start()



if __name__ == "__main__":
    asyncio.run(main())
