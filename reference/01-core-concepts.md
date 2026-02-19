# Core Concepts: Workflows, Activities, Determinism

The fundamentals of Temporal: what workflows and activities are, how determinism works, and the basic orchestration patterns.

## What Is a Workflow?

A workflow is **deterministic orchestration logic** that defines how work happens and in what order.

- Cannot perform side effects directly (no API calls, database writes)
- Must be deterministic: same input always produces same sequence of commands
- Can pause and resume over hours or days without losing state
- Survives infrastructure failures — Temporal replays from event history

```python
from temporalio import workflow
from datetime import timedelta

@workflow.defn
class MyWorkflow:
    @workflow.run
    async def run(self, input_data: MyRequest) -> MyResponse:
        result = await workflow.execute_activity(
            my_activity,
            args=[input_data.task_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return MyResponse(success=True, result=result)
```

Key decorators:
- `@workflow.defn` — registers the class as a Temporal workflow
- `@workflow.run` — marks the entry point method

## What Is an Activity?

An activity performs **actual work** — the side effects that workflows cannot do.

- Calls APIs, databases, external systems
- Can fail and be automatically retried with backoff
- Runs on worker instances (scales horizontally)
- Has access to context via `activity.info()`

```python
from temporalio import activity
import logging

logger = logging.getLogger(__name__)

@activity.defn
async def process_task(task_id: str) -> str:
    logger.info(f"Processing {task_id}")
    result = await call_external_api(task_id)
    return result
```

### Activity Context

Access runtime information inside an activity:

```python
@activity.defn
async def smart_activity(task_id: str) -> str:
    info = activity.info()
    attempt = info.attempt        # 1 on first try, 2 on first retry, etc.
    activity_id = info.activity_id
    workflow_id = info.workflow_id

    if info.attempt > 1:
        logger.warning(f"Retry {info.attempt - 1} for {activity_id}")

    return await do_work(task_id)
```

## Executing Activities from Workflows

```python
result = await workflow.execute_activity(
    my_activity,
    args=[task_id, name],
    schedule_to_close_timeout=timedelta(seconds=30),  # Required
    retry_policy=RetryPolicy(maximum_attempts=3),      # Optional
    start_to_close_timeout=timedelta(seconds=25),      # Optional
    heartbeat_timeout=timedelta(seconds=10),            # Optional
)
```

**Timeout types:**
- `schedule_to_close_timeout` — Total time from scheduling to completion (at least one is required)
- `start_to_close_timeout` — Time from when the activity actually starts running
- `heartbeat_timeout` — Max time between heartbeat calls from long-running activities

## Determinism Rules

Workflows are replayed from event history to recover state. Non-deterministic code breaks replay.

### DO NOT use in workflows:

```python
# ❌ random — different value on replay
import random
if random.random() > 0.5: ...

# ❌ datetime.now() — different value on replay
from datetime import datetime
now = datetime.now()

# ❌ uuid4 — different value on replay
import uuid
id = uuid.uuid4()

# ❌ Direct I/O — network, file system, environment variables
import os
val = os.environ["KEY"]
```

### DO use:

```python
# ✅ workflow.now() instead of datetime.now()
current_time = workflow.now()

# ✅ workflow.random() instead of random
value = workflow.random().random()

# ✅ workflow.uuid4() instead of uuid.uuid4()
id = workflow.uuid4()

# ✅ Put all I/O in activities
result = await workflow.execute_activity(read_env_var, ...)
```

### Pydantic and the Workflow Sandbox

Workflows run in a sandbox that restricts imports. Pydantic models break the sandbox because they use `annotated_types` and other blocked modules.

**Rule:** Keep Pydantic in activities. Use `dataclass` or `dict` in workflows.

```python
# ✅ Workflow uses plain types
@workflow.defn
class GoodWorkflow:
    @workflow.run
    async def run(self, request_data: dict) -> dict:
        return await workflow.execute_activity(
            my_activity, args=[request_data],
            schedule_to_close_timeout=timedelta(seconds=60),
        )

# ✅ Activity validates with Pydantic
@activity.defn
async def my_activity(request_data: dict) -> dict:
    request = MyPydanticModel.model_validate(request_data)
    result = await do_work(request)
    return result.model_dump()
```

## Basic Patterns

### Sequential (A → B → C)

```python
@workflow.defn
class SequentialWorkflow:
    @workflow.run
    async def run(self, items: list[str]) -> list[str]:
        results = []
        for item in items:
            result = await workflow.execute_activity(
                process, args=[item],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
        return results
```

### Parallel (A ‖ B ‖ C)

```python
import asyncio

@workflow.defn
class ParallelWorkflow:
    @workflow.run
    async def run(self, items: list[str]) -> list[str]:
        futures = [
            workflow.execute_activity(
                process, args=[item],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            for item in items
        ]
        return list(await asyncio.gather(*futures))
```

### Dependency DAG

Execute tasks respecting their dependency graph. Tasks whose dependencies are satisfied run in parallel.

```python
from dataclasses import dataclass

@dataclass
class Task:
    task_id: str
    dependencies: list[str]

@workflow.defn
class DAGWorkflow:
    @workflow.run
    async def run(self, tasks: list[Task]) -> dict[str, str]:
        results = {}
        completed: set[str] = set()

        while len(completed) < len(tasks):
            ready = [
                t for t in tasks
                if t.task_id not in completed
                and all(d in completed for d in t.dependencies)
            ]

            if not ready:
                remaining = [t.task_id for t in tasks if t.task_id not in completed]
                raise RuntimeError(f"Circular dependency detected: {remaining}")

            futures = {
                t.task_id: workflow.execute_activity(
                    execute_task, args=[t.task_id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                )
                for t in ready
            }

            for task_id, future in futures.items():
                try:
                    results[task_id] = await future
                except Exception as e:
                    results[task_id] = f"FAILED: {e}"
                completed.add(task_id)

        return results
```

## Worker Registration

Workflows and activities must be registered with a worker:

```python
from temporalio.client import Client
from temporalio.worker import Worker

async def main():
    client = await Client.connect("localhost:7233")

    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[MyWorkflow],
        activities=[process_task, execute_task],
    ):
        print("Worker running — polling my-queue")
        await asyncio.Event().wait()  # Run forever

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

## Starting a Workflow

```python
from temporalio.client import Client

async def main():
    client = await Client.connect("localhost:7233")

    handle = await client.start_workflow(
        MyWorkflow.run,
        args=[{"task_id": "123"}],
        id="my-workflow-1",           # Unique per execution
        task_queue="my-queue",        # Must match worker
    )

    result = await handle.result()
    print(result)
```

## Key Takeaways

1. **Workflows orchestrate** — they define order and logic, never do I/O
2. **Activities execute** — they do the actual work and can be retried
3. **Determinism is non-negotiable** — use `workflow.now()`, `workflow.random()`, `workflow.uuid4()`
4. **Pydantic stays in activities** — the sandbox blocks it in workflows
5. **Parallelize when possible** — use `asyncio.gather()` with activity futures
