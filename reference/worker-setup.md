# Worker Setup: Lifecycle & Graceful Shutdown

Understand worker lifecycle, registration, polling, and graceful shutdown patterns for production deployments.

## Worker Basics

A worker connects to Temporal server, registers workflows and activities, then polls for work:

```python
from temporalio.client import Client
from temporalio.worker import Worker
from workflows import MyWorkflow
from activities import my_activity

async def main():
    # 1. Connect to Temporal server
    client = await Client.connect("localhost:7233")
    
    # 2. Create worker with workflows and activities
    async with Worker(
        client,
        task_queue="my-queue",              # Task queue to listen on
        workflows=[MyWorkflow],              # Register workflows
        activities=[my_activity],            # Register activities
    ):
        # 3. Worker runs indefinitely, polling for work
        print("Worker running. Press Ctrl+C to stop.")
        # Worker keeps running until interrupted

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

Key points:
- `Client.connect()` connects to Temporal server
- `Worker()` registers workflows and activities
- `async with Worker` starts polling and cleans up on exit
- Worker polls the task queue for work

## Worker Configuration

```python
from temporalio.worker import Worker
from temporalio.worker import UnsandboxedWorkflow

async def main():
    client = await Client.connect("localhost:7233")
    
    worker = Worker(
        client,
        # Required
        task_queue="my-queue",
        
        # Workflows to register
        workflows=[MyWorkflow, AnotherWorkflow],
        
        # Activities to register
        activities=[activity1, activity2, activity3],
        
        # Optional: Worker configuration
        max_concurrent_activity_executions=100,  # Parallel activities
        max_concurrent_workflow_executions=100,  # Parallel workflows
        
        # Optional: Namespace and timeout
        namespace="default",
        activities_list=[],  # Alternative way to register
        
        # Optional: Session (for sticky workers)
        max_sticky_worker_cache_size=10000,
        max_concurrent_workflow_executions=100,
    )
    
    async with worker:
        print("Worker polling task queue...")

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

## Multiple Task Queues

Workers can listen on multiple queues or serve different priorities:

```python
from temporalio.worker import Worker

async def worker_high_priority():
    """Worker for high-priority tasks."""
    client = await Client.connect("localhost:7233")
    async with Worker(
        client,
        task_queue="high-priority-queue",
        workflows=[MyWorkflow],
        activities=[critical_activity],
    ):
        print("High-priority worker running")

async def worker_low_priority():
    """Worker for low-priority tasks."""
    client = await Client.connect("localhost:7233")
    async with Worker(
        client,
        task_queue="low-priority-queue",
        workflows=[MyWorkflow],
        activities=[background_activity],
    ):
        print("Low-priority worker running")

async def main():
    # Run both workers
    import asyncio
    await asyncio.gather(
        worker_high_priority(),
        worker_low_priority(),
    )

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

## Graceful Shutdown

Handle interrupts gracefully:

```python
import asyncio
import signal
from temporalio.client import Client
from temporalio.worker import Worker

class WorkerManager:
    def __init__(self):
        self.worker = None
        self.client = None
        self.shutdown_event = asyncio.Event()
    
    async def connect(self):
        """Connect to Temporal server."""
        self.client = await Client.connect("localhost:7233")
    
    async def start(self):
        """Start the worker."""
        self.worker = Worker(
            self.client,
            task_queue="my-queue",
            workflows=[MyWorkflow],
            activities=[my_activity],
        )
        
        try:
            async with self.worker:
                # Wait for shutdown signal
                await self.shutdown_event.wait()
        finally:
            await self.shutdown()
    
    async def shutdown(self):
        """Graceful shutdown."""
        print("Shutting down worker...")
        if self.client:
            await self.client.aclose()
        print("Worker stopped")
    
    def signal_handler(self):
        """Called on SIGTERM/SIGINT."""
        print("Received shutdown signal")
        self.shutdown_event.set()

async def main():
    manager = WorkerManager()
    await manager.connect()
    
    # Register signal handlers
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(
            sig,
            manager.signal_handler
        )
    
    try:
        await manager.start()
    except KeyboardInterrupt:
        manager.signal_handler()

if __name__ == "__main__":
    asyncio.run(main())
```

## Health Checks

Add health check endpoints:

```python
from temporalio.client import Client
from fastapi import FastAPI
import asyncio

app = FastAPI()

class TemporalWorker:
    def __init__(self):
        self.client = None
        self.healthy = False
    
    async def start(self):
        """Start worker."""
        try:
            self.client = await Client.connect("localhost:7233")
            self.healthy = True
            print("Worker started")
        except Exception as e:
            print(f"Failed to start: {e}")
            self.healthy = False
    
    def is_healthy(self):
        """Check if worker is healthy."""
        return self.healthy

worker = TemporalWorker()

@app.get("/health")
async def health_check():
    """Health check endpoint."""
    if worker.is_healthy():
        return {"status": "healthy"}
    else:
        return {"status": "unhealthy"}, 503

@app.on_event("startup")
async def startup():
    """Start worker on app startup."""
    await worker.start()

# Run with: uvicorn app:app --reload
```

## Connection Management

```python
from temporalio.client import Client
import logging

logger = logging.getLogger(__name__)

async def create_worker_with_retry():
    """Create worker with connection retry logic."""
    max_retries = 5
    retry_delay = 1
    
    for attempt in range(max_retries):
        try:
            client = await Client.connect(
                "localhost:7233",
                namespace="default",
            )
            logger.info("Connected to Temporal server")
            return client
        
        except Exception as e:
            logger.warning(f"Connection attempt {attempt + 1} failed: {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 30)  # Exponential backoff
            else:
                raise RuntimeError("Failed to connect to Temporal server")
```

## Production Worker Setup

```python
import asyncio
import logging
import signal
from temporalio.client import Client
from temporalio.worker import Worker
from workflows import MyWorkflow
from activities import my_activity

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class ProductionWorker:
    def __init__(self, host: str = "localhost", port: int = 7233):
        self.host = host
        self.port = port
        self.client = None
        self.worker = None
        self.shutdown = False
    
    async def connect(self):
        """Connect with retry logic."""
        logger.info(f"Connecting to Temporal at {self.host}:{self.port}")
        
        try:
            self.client = await Client.connect(
                f"{self.host}:{self.port}",
                namespace="default",
            )
            logger.info("Connected to Temporal server")
        except Exception as e:
            logger.error(f"Connection failed: {e}")
            raise
    
    async def start(self):
        """Start worker."""
        if not self.client:
            await self.connect()
        
        self.worker = Worker(
            self.client,
            task_queue="my-queue",
            workflows=[MyWorkflow],
            activities=[my_activity],
            max_concurrent_activity_executions=50,
            max_concurrent_workflow_executions=50,
        )
        
        logger.info("Starting worker...")
        try:
            async with self.worker:
                logger.info("Worker running")
                # Wait for shutdown signal
                while not self.shutdown:
                    await asyncio.sleep(1)
        except Exception as e:
            logger.error(f"Worker error: {e}")
            raise
        finally:
            await self.stop()
    
    async def stop(self):
        """Stop worker gracefully."""
        logger.info("Stopping worker...")
        self.shutdown = True
        if self.client:
            await self.client.aclose()
        logger.info("Worker stopped")
    
    def signal_handler(self, sig, frame):
        """Handle signals."""
        logger.info(f"Received signal {sig}")
        self.shutdown = True

async def main():
    """Main entry point."""
    worker = ProductionWorker(
        host="localhost",  # Use env var in production
        port=7233,
    )
    
    # Register signal handlers
    import signal
    signal.signal(signal.SIGINT, worker.signal_handler)
    signal.signal(signal.SIGTERM, worker.signal_handler)
    
    try:
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Interrupted")

if __name__ == "__main__":
    asyncio.run(main())
```

## Worker in Docker

```dockerfile
FROM python:3.11

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install -r requirements.txt

# Copy application
COPY . .

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

# Run worker
CMD ["python", "worker.py"]
```

Run with:
```bash
docker run \
  -e TEMPORAL_HOST=temporal-server \
  -e TEMPORAL_PORT=7233 \
  -e TASK_QUEUE=my-queue \
  my-worker-image
```

## Key Takeaways

1. **Connect first** - establish client connection
2. **Register activities/workflows** - tell worker what to execute
3. **Async context** - use `async with Worker` for cleanup
4. **Multiple queues** - scale with priority-based workers
5. **Graceful shutdown** - handle SIGTERM properly
6. **Health checks** - monitor worker availability
7. **Connection retry** - handle transient connection failures
8. **Logging** - track worker activity

See `SKILL.md` for quick reference or `common-patterns.md` for deployment examples.
