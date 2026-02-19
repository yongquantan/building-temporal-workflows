# Worker & Production: Lifecycle, Heartbeating, Deployment

Worker setup, graceful shutdown, heartbeating for long-running activities, concurrency tuning, and Docker deployment.

## Worker Basics

A worker connects to Temporal, registers workflows and activities, and polls for work:

```python
import asyncio
from temporalio.client import Client
from temporalio.worker import Worker

async def main():
    client = await Client.connect("localhost:7233")

    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[MyWorkflow],
        activities=[my_activity],
    ):
        print("Worker polling my-queue")
        await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main())
```

## Worker Configuration

```python
Worker(
    client,
    task_queue="my-queue",
    workflows=[MyWorkflow],
    activities=[my_activity],

    # Concurrency tuning
    max_concurrent_activity_executions=100,   # Parallel activities
    max_concurrent_workflow_executions=100,    # Parallel workflow tasks
    max_concurrent_local_activities=100,      # Local activities

    # Sticky cache (workflow replay optimization)
    max_cached_workflows=1000,
)
```

**Tuning guidance:**
- CPU-bound activities: set `max_concurrent_activity_executions` to core count
- I/O-bound activities (API calls): set higher (100-500)
- Memory-bound: lower the count, monitor RSS

## Multiple Task Queues

Use separate queues for priority or resource isolation:

```python
async def main():
    client = await Client.connect("localhost:7233")

    # Run both workers concurrently
    await asyncio.gather(
        run_worker(client, "high-priority-queue", [CriticalWorkflow], [critical_activity]),
        run_worker(client, "batch-queue", [BatchWorkflow], [batch_activity]),
    )

async def run_worker(client, queue, workflows, activities):
    async with Worker(client, task_queue=queue, workflows=workflows, activities=activities):
        await asyncio.Event().wait()
```

## Graceful Shutdown

Handle SIGTERM/SIGINT so in-flight activities complete before exit:

```python
import asyncio
import signal
from temporalio.client import Client
from temporalio.worker import Worker

async def main():
    client = await Client.connect("localhost:7233")
    shutdown_event = asyncio.Event()

    def signal_handler():
        print("Shutdown signal received")
        shutdown_event.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)

    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[MyWorkflow],
        activities=[my_activity],
    ):
        print("Worker running")
        await shutdown_event.wait()
        # Worker.__aexit__ waits for in-flight work to complete

    print("Worker stopped cleanly")

if __name__ == "__main__":
    asyncio.run(main())
```

The `async with Worker` context manager handles cleanup: when the `with` block exits, the worker stops accepting new tasks and waits for in-flight work to finish.

## Activity Heartbeating

Long-running activities should heartbeat to signal liveness. If a heartbeat is missed beyond `heartbeat_timeout`, Temporal considers the activity failed and may retry it on another worker.

```python
@activity.defn
async def long_running_etl(source: str) -> str:
    rows = fetch_all_rows(source)

    for i, batch in enumerate(chunk(rows, 1000)):
        process_batch(batch)
        # Report progress — also acts as liveness signal
        activity.heartbeat(f"Processed batch {i+1}")

    return f"Processed {len(rows)} rows"
```

Call it from a workflow with a heartbeat timeout:

```python
result = await workflow.execute_activity(
    long_running_etl,
    args=["s3://data/input.csv"],
    start_to_close_timeout=timedelta(hours=1),
    heartbeat_timeout=timedelta(seconds=30),  # Must heartbeat every 30s
)
```

### Heartbeat Details

Use `activity.info().heartbeat_details` to resume from where a previous attempt left off:

```python
@activity.defn
async def resumable_etl(source: str) -> str:
    info = activity.info()
    start_offset = 0

    # Resume from last heartbeat if this is a retry
    if info.heartbeat_details:
        start_offset = info.heartbeat_details[0]

    rows = fetch_rows(source, offset=start_offset)
    for i, batch in enumerate(chunk(rows, 1000)):
        process_batch(batch)
        activity.heartbeat(start_offset + (i + 1) * 1000)

    return "Complete"
```

## Connection Retry

Handle transient connection failures on startup:

```python
async def connect_with_retry(host: str = "localhost:7233", max_retries: int = 5) -> Client:
    delay = 1
    for attempt in range(max_retries):
        try:
            client = await Client.connect(host, namespace="default")
            logger.info("Connected to Temporal")
            return client
        except Exception as e:
            logger.warning(f"Connection attempt {attempt + 1} failed: {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            else:
                raise RuntimeError(f"Failed to connect after {max_retries} attempts")
```

## Health Check Endpoint

Expose a health check alongside the worker:

```python
from aiohttp import web

async def health_handler(request):
    return web.json_response({"status": "healthy"})

async def main():
    client = await Client.connect("localhost:7233")

    # Health check server
    app = web.Application()
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", 8080)
    await site.start()

    # Worker
    async with Worker(
        client, task_queue="my-queue",
        workflows=[MyWorkflow], activities=[my_activity],
    ):
        await asyncio.Event().wait()
```

## Production Worker Template

```python
import asyncio
import logging
import signal
from temporalio.client import Client
from temporalio.worker import Worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

async def main():
    shutdown_event = asyncio.Event()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown_event.set)

    client = await connect_with_retry()

    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[MyWorkflow],
        activities=[my_activity],
        max_concurrent_activity_executions=50,
        max_concurrent_workflow_executions=50,
    ):
        logger.info("Worker running on my-queue")
        await shutdown_event.wait()
        logger.info("Shutting down...")

    logger.info("Worker stopped")

if __name__ == "__main__":
    asyncio.run(main())
```

## Docker Deployment

```dockerfile
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

CMD ["python", "worker.py"]
```

```bash
docker run \
  -e TEMPORAL_HOST=temporal-server:7233 \
  -e TASK_QUEUE=my-queue \
  -p 8080:8080 \
  my-worker-image
```

## Key Takeaways

1. **`async with Worker`** handles lifecycle and cleanup automatically
2. **Signal handlers** enable graceful shutdown — in-flight work completes
3. **Heartbeat long-running activities** to prevent false timeout failures
4. **Use heartbeat details** to resume from last checkpoint on retry
5. **Tune concurrency** based on workload type (CPU vs I/O bound)
6. **Connection retry** prevents startup failures from transient network issues
7. **Health checks** enable container orchestration liveness/readiness probes
