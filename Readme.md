# Distributed Job Queue System

A robust, distributed job queue system built with **FastAPI**, **SQLAlchemy**, and **asyncio** that enables reliable, scalable job processing across multiple worker nodes. The system implements priority-based job scheduling, automatic retry logic, fault tolerance, and worker health monitoring.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Project Structure](#project-structure)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [API Endpoints](#api-endpoints)
- [Worker Management](#worker-management)
- [Job Lifecycle](#job-lifecycle)
- [Design Principles](#design-principles)

---

## Overview

This system solves the problem of distributing long-running or resource-intensive tasks across multiple worker nodes while maintaining job state, handling failures gracefully, and ensuring reliable execution. It's designed following industry best practices for distributed systems.

**Key Use Cases:**
- Background task processing
- Data processing pipelines
- Report generation
- Image/video transcoding
- Email batch sending
- Heavy computational tasks

---

## Architecture

The system follows a **Master-Worker architecture**:

```
┌─────────────────────────────────────────────────────┐
│                    FastAPI Server                    │
│                    (Master Node)                     │
├─────────────────────────────────────────────────────┤
│  • REST API for job submission                      │
│  • Job scheduling & dispatching                     │
│  • Worker health monitoring (heartbeat)             │
│  • Retry logic & failure handling                   │
│  • Database state management                        │
└─────────────────┬───────────────────────────────────┘
                  │
        ┌─────────┴──────────┬────────────┐
        │                    │            │
   ┌────▼────┐          ┌────▼────┐  ┌──▼─────┐
   │ Worker 1 │          │ Worker 2 │  │Worker N│
   ├──────────┤          ├──────────┤  ├────────┤
   │• Register│          │• Register│  │Register│
   │• Execute │          │• Execute │  │Execute │
   │• Report  │          │• Report  │  │Report  │
   └──────────┘          └──────────┘  └────────┘

        ┌─────────────────────────────┐
        │    PostgreSQL Database       │
        │  (Job State Persistence)     │
        └─────────────────────────────┘
```

### Core Components

1. **Master Node (FastAPI Server)**
   - Exposes REST API for job submission
   - Manages priority queue in memory
   - Distributes jobs to workers using round-robin
   - Monitors worker health via heartbeats
   - Manages job retries and state transitions
   - Single source of truth for job state

2. **Worker Nodes**
   - Register themselves with the master
   - Listen for job assignments
   - Execute commands asynchronously
   - Report execution results back to master
   - Send periodic heartbeats to indicate availability

3. **Queue Manager**
   - Priority queue implementation using `asyncio.PriorityQueue`
   - Thread-safe enqueue/dequeue operations
   - Maintains job ordering by priority

4. **Database**
   - Persistent storage for job state
   - PostgreSQL with SQLAlchemy ORM
   - Tracks job history, retries, and results

---

## Features

### ✅ Priority Scheduling
- **Three priority levels**: High (1), Medium (2), Low (3)
- Jobs with higher priority are executed first
- Prevents low-priority jobs from starving the queue

### 🔄 Automatic Retry Logic
- Configurable per-job retry attempts (default: 3)
- Failed jobs are automatically re-enqueued
- Maintains retry count in database
- Only marked as failed after max retries exceeded

### 💪 Fault Tolerance
- **Worker health monitoring**: Master tracks worker heartbeats
- **Dead worker detection**: Workers failing to send heartbeats are marked as inactive
- **Job persistence**: Pending/running jobs restored on system restart
- **Graceful shutdown**: Proper cancellation and cleanup of tasks

### 🎯 Round-Robin Distribution
- Fair distribution of jobs across available workers
- Prevents overloading any single worker
- Maintains worker order for consistent distribution

### 📊 Job Lifecycle Management
Tracks jobs through multiple states:
- **Pending**: Awaiting execution
- **Running**: Currently being executed
- **Completed**: Successfully executed
- **Failed**: Execution failed after retries
- **Cancelled**: Job was cancelled by user

### 🔍 Job Monitoring
- Query all jobs or individual job status
- View execution results and logs
- Historical tracking of job attempts

---

## Project Structure

```
distJobQueue/
├── main.py                      # FastAPI application entry point
├── .env                        # Environment variables (DATABASE_URL)
├── requirements.txt            # Python dependencies
│
├── api/
│   └── job.py                 # REST API endpoints for job management
│
├── core/
│   ├── config.py              # Configuration & settings
│   └── database.py            # SQLAlchemy async engine & session setup
│
├── models/
│   └── job.py                 # SQLAlchemy ORM models (Job table schema)
│
├── schemas/
│   └── job.py                 # Pydantic models for request/response validation
│
├── job_queue/
│   ├── job_queue.py           # QueueManager - priority queue implementation
│   ├── execution.py           # ProcessJob - job execution logic
│   └── restore_jobs.py        # Restore pending jobs on startup
│
├── node/
│   ├── master.py              # Master node - orchestration & scheduling
│   └── worker.py              # Worker node - job execution & reporting
│
├── type/
│   └── type.py                # Enums for Priority, JobStatus, and mappings
│
├── utils/
│   ├── logging.py             # Centralized logging setup
│   └── __init__.py
│
└── test/
    ├── load_test.py           # Load testing script
    └── test.rest              # REST API test file (for REST Client extension)
```

---

## Installation

### Prerequisites
- Python 3.8+
- PostgreSQL 12+
- pip or poetry for dependency management

### Step 1: Clone and Setup

```bash
cd distJobQueue
uv venv 
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

### Step 2: Install Dependencies

```bash
uv pip install -r requirements.txt
```

### Step 3: Database Setup

Create a PostgreSQL database:

```sql
create database job_queue_db;
```

### Step 4: Configure Environment

Create a `.env` file:

```env
DATABASE_URL=postgresql+asyncpg://user:password@localhost:5432/job_queue_db
```

Replace `user`, `password` with your PostgreSQL credentials.

---

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `DATABASE_URL` | PostgreSQL async connection string | Required |

### Core Settings

Modify `core/config.py` for additional configuration:

```python
class Settings(BaseSettings):
    DATABASE_URL: str
    # Add more settings as needed
    
    class Config:
        env_file = ".env"
```

### Worker Configuration

When starting a worker, you can customize:

```python
Worker(
    worker_id="worker-1",          # Unique identifier
    worker_port=9001,              # Port to listen on
    master_host="127.0.0.1",       # Master address
    master_port=9000               # Master port
)
```

---

## Usage

### 1. Start the Master Node

```bash
python main.py
```

The master will:
- Initialize the database schema
- Start the FastAPI server on `http://localhost:8000`
- Restore any pending jobs from the database
- Begin listening for worker registrations
- Start the job dispatcher

### 2. Start Worker Nodes

In separate terminals:

```bash
python -m node.worker worker-1 9001
python -m node.worker worker-2 9002
python -m node.worker worker-3 9003
```

Each worker will:
- Register with the master
- Listen for job assignments
- Send periodic heartbeats (every 5 seconds)
- Execute assigned jobs and report results

---

## API Endpoints

All endpoints are prefixed with `/jobs` and use JSON.

### Create a Job

**POST** `/jobs/`

Creates a new job and enqueues it for processing.

**Request Body:**
```json
{
  "command": "echo 'Hello World'",
  "priority": "high",
  "max_retries": 3,
  "cancellable": false
}
```

**Parameters:**
- `command` (string, required): Shell command to execute
- `priority` (string): `high`, `medium`, or `low` (default: `medium`)
- `max_retries` (integer): Max retry attempts on failure (default: 3)
- `cancellable` (boolean): Whether job can be cancelled (default: false)

**Response (201 Created):**
```json
{
  "id": 1,
  "command": "echo 'Hello World'",
  "priority": "high",
  "result": null,
  "logs": null
}
```

### List All Jobs

**GET** `/jobs/`

Retrieves all jobs ordered by creation date (newest first).

**Response:**
```json
[
  {
    "id": 1,
    "command": "echo 'Job 1'",
    "priority": "high",
    "result": null,
    "logs": null
  },
  {
    "id": 2,
    "command": "echo 'Job 2'",
    "priority": "medium",
    "result": null,
    "logs": null
  }
]
```

### Get Job Details

**GET** `/jobs/{job_id}`

Retrieves details of a specific job.

**Response:**
```json
{
  "id": 1,
  "command": "echo 'Hello World'",
  "priority": "high",
  "result": null,
  "logs": null
}
```

**Errors:**
- `404`: Job not found
- `500`: Database error

---

## Worker Management

### Worker Registration

Workers must register with the master before receiving jobs.

**Registration Flow:**
1. Worker sends JSON message: `{"type": "register", "id": "worker-1", "host": "127.0.0.1", "port": 9001}`
2. Master stores worker metadata and adds to round-robin distribution list
3. Master responds with: `REGISTERED\n`

### Health Monitoring

**Heartbeat Protocol:**
- Workers send heartbeats every 5 seconds
- Format: `{"type": "heartbeat", "id": "worker-1"}`
- Master updates `last_seen` timestamp
- Workers inactive for >60 seconds are considered dead (configurable)

**Master Heartbeat Tracking:**
```python
# In master.py
if worker_id in self.workers:
    self.workers[worker_id]["last_seen"] = asyncio.get_event_loop().time()
```

### Job Distribution

Jobs are distributed using **round-robin** across active workers:

```python
# Round-robin algorithm
next_worker = self.worker_order[self.rr_index % len(self.worker_order)]
self.rr_index += 1
```

---

## Job Lifecycle

### Complete Flow

```
1. User submits job via REST API
   ↓
2. Job stored in database with status=PENDING
   ↓
3. Job enqueued in priority queue (ordered by priority)
   ↓
4. Master dispatcher dequeues job
   ↓
5. Master selects worker (round-robin)
   ↓
6. Job sent to worker over TCP socket
   ↓
7. Worker updates job status to RUNNING (in DB via master)
   ↓
8. Worker executes command using asyncio.subprocess
   ↓
9. Worker captures stdout/stderr
   ↓
10. Worker sends result to master:
    - Success: {"type": "result", "job_id": 1, "status": "success"}
    - Failure: {"type": "result", "job_id": 1, "status": "failed"}
   ↓
11. Master receives result and updates database:
    - Success → status = COMPLETED
    - Failure → Retry logic:
      * If retry_count < max_retries: re-enqueue as PENDING
      * Else: status = FAILED
   ↓
12. Job is retrievable via GET /jobs/{job_id}
```

### State Transitions

```
PENDING → RUNNING → COMPLETED
  ↓                    ↑
  └─── FAILED ◄────────┤
       (after max retries)
```

### Retry Logic

- Default max retries: 3
- Configurable per job
- Failed job re-enqueued with same priority
- Retry count incremented in database
- After max retries, status set to FAILED

---

## Design Principles

### 1. Single Source of Truth

**Master is the only component that modifies job state.**

- Database is the source of truth for persistent state
- Master owns all state transitions
- Workers are "dumb executors" - they report facts, not decisions

```python
# GOOD: Master decides retry
if status == "failed" and retry_count < max_retries:
    # Re-enqueue job
    
# BAD: Worker deciding to retry would cause race conditions
```

### 2. Single Writer Pattern

Only the master writes to the database to avoid:
- Race conditions
- Inconsistent state
- Deadlocks
- Lost updates

### 3. Separation of Concerns

| Component | Responsibility |
|-----------|-----------------|
| **Worker** | Execute job, report result |
| **Master** | Decide retry, update state, dispatch |
| **Queue** | Hold jobs ordered by priority |
| **Database** | Persist state & history |

### 4. Idempotency

Jobs should be idempotent (safe to retry):
- Duplicate execution shouldn't cause side effects
- Example: `echo "data" >> file.txt` is idempotent if deduplication is handled

### 5. Asynchronous Design

Built on asyncio for efficient I/O:
- Non-blocking network operations
- Concurrent job processing
- Scalable to thousands of concurrent operations

---

## Testing

### Run Load Tests

```bash
cd test
python load_test.py
```

This generates multiple job submissions and measures throughput/latency.

### Manual API Testing

Use the REST client file:

```bash
# Open test/test.rest in VS Code with REST Client extension
# Run individual requests or organize them in the file
```

Example requests:

```rest
### Create a job
POST http://localhost:8000/jobs/
Content-Type: application/json

{
  "command": "echo 'Test Job'",
  "priority": "high",
  "max_retries": 2
}

### Get all jobs
GET http://localhost:8000/jobs/

### Get specific job
GET http://localhost:8000/jobs/1
```

---

## Monitoring & Debugging

### Logging

Centralized logging to both console and files:

```python
# View logs in logs/ directory
# Each component (master, worker, api) has its own log
```

### Common Issues

| Issue | Solution |
|-------|----------|
| Workers can't connect to master | Check master is running on correct host/port |
| Jobs stuck in PENDING | Check if workers are registered and healthy |
| Database errors | Verify DATABASE_URL in .env and PostgreSQL is running |
| Jobs not retrying | Check max_retries setting and retry logic in master.py |

---

## Performance Considerations

- **Priority Queue**: O(log n) enqueue/dequeue
- **Round-robin**: O(1) worker selection
- **Database**: Index on job.id, job.status, job.priority
- **Async Operations**: Non-blocking I/O for scalability

### Scaling Tips

1. **More Workers**: Add more worker nodes for better throughput
2. **Database Optimization**: Add connection pooling, tune indices
3. **Monitoring**: Track queue depth, job latency, worker utilization

---
## Future Enhancements

- [ ] Raft consensus algo for proper master-slave arch
- [ ] Job scheduling (cron-like jobs)
- [ ] Job dependencies (Job A must complete before Job B)
- [ ] Weighted round-robin (distribute based on worker capacity)
- [ ] Job timeout & cancellation
- [ ] Authentication & authorization
- [ ] Metrics & Prometheus integration
- [ ] Dead letter queue for permanent failures

---

## License

MIT License - feel free to use this project for personal or commercial purposes.

---

## Contributing

Contributions are welcome! Please:
1. Fork the repository
2. Create a feature branch
3. Submit a pull request with detailed description

---

## Support

For questions or issues:
1. Check existing issues/documentation
2. Create a GitHub issue with:
   - Clear description
   - Steps to reproduce
   - Relevant logs/error messages
   - System information

---