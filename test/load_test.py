import asyncio
import aiohttp
import time
import json
import logging
from logging.handlers import RotatingFileHandler



handler = RotatingFileHandler(
        filename='output.log',  
        maxBytes=1024 * 1024,  
        backupCount=1,       
        encoding='utf-8'    
)


logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO) 

formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

handler.setFormatter(formatter)

logger.addHandler(handler)


API_URL = "http://127.0.0.1:8000/jobs/"
TOTAL_JOBS = 5000
CONCURRENCY = 50
PRIORITY = "high"
LOG_FILE = "load_test_results.json"

async def create_job(session, job_id):
    payload = {
        "command": f"echo 'Job {job_id} executed successfully' >> test-job.txt",
        "priority": PRIORITY,
        "max_retries": 2,
        "cancellable": True
    }

    start_time = time.perf_counter()
    async with session.post(API_URL, json=payload) as response:
        end_time = time.perf_counter()
        latency = end_time - start_time
        data = await response.text()

        return {
            "id": job_id,
            "status": response.status,
            "latency": latency,
            "response": data
        }

async def run_load_test():
    logger.info(f"Starting load test: {TOTAL_JOBS} jobs with concurrency={CONCURRENCY}")
    start_time = time.perf_counter()

    async with aiohttp.ClientSession() as session:
        semaphore = asyncio.Semaphore(CONCURRENCY)
        results = []

        async def bound_create(job_id):
            async with semaphore:
                result = await create_job(session, job_id)
                results.append(result)

        await asyncio.gather(*(bound_create(i) for i in range(TOTAL_JOBS)))

    total_time = time.perf_counter() - start_time
    avg_latency = sum(r["latency"] for r in results) / len(results)

    logger.info(f"Completed {TOTAL_JOBS} jobs in {total_time:.2f}s (avg latency: {avg_latency:.3f}s)")
    with open(LOG_FILE, "w") as f:
        json.dump({
            "total_jobs": TOTAL_JOBS,
            "concurrency": CONCURRENCY,
            "total_time": total_time,
            "avg_latency": avg_latency,
            "results": results
        }, f, indent=4)

    logger.info(f"Results saved to {LOG_FILE}")

if __name__ == "__main__":
    asyncio.run(run_load_test())
