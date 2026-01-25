---
name: building-temporal-workflows
description: Builds serverless workflows with Temporal using Python SDK. Covers workflows, activities, retries, timeouts, error handling, and testing. Use when implementing durable workflows that survive infrastructure failures, orchestrating multi-step processes, or building fault-tolerant services.
---

# Building Temporal Workflows

Build production-grade distributed task orchestration systems that survive infrastructure failures, automatically retry on transient errors, and manage complex task dependencies.

## When to Use This Skill

- **Task orchestration**: Multi-step processes that need to survive infrastructure failures (ETL, data validation, approval workflows)
- **Fault tolerance**: Services requiring automatic retries with exponential backoff and timeout handling
- **Long-running operations**: Workflows that pause/resume over hours or days without losing state
- **Dependency management**: Tasks with complex interdependencies that must execute in correct order
- **Error recovery**: Systems that need dead-letter queues, comprehensive error handling, and monitoring
- **Durable execution**: Jobs that must complete even if workers crash or restart

## Quick Start

### 1. Install Temporal (one-time setup)

```bash
# Install Temporal CLI
brew install temporal

# Start Temporal development server (keeps running)
temporal server start-dev
```

### 2. Create Your First Workflow

```python
from temporalio import workflow, activity
from dataclasses import dataclass

# Define your data
@dataclass
class MyTask:
    task_id: str
    name: str

# Define an activity (does actual work)
@activity.defn
async def process_task(task_id: str) -> str:
    print(f"Processing {task_id}")
    return f"Result: {task_id}"

# Define a workflow (orchestrates work)
@workflow.defn
class MyWorkflow:
    @workflow.run
    async def run(self, task: MyTask) -> str:
        # Activities can fail and be retried automatically
        result = await workflow.execute_activity(
            process_task,
            args=[task.task_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return result
```

### 3. Run the Worker

**Worker code** (`worker.py`):
```python
from temporalio.client import Client
from temporalio.worker import Worker

async def main():
    client = await Client.connect("localhost:7233")
    
    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[MyWorkflow],
        activities=[process_task],
    ):
        print("Worker running. Submit workflows with starter.py")
        # Worker polls for work until interrupted
```

**Start the worker**:
```bash
# Load environment variables (required if activities use external APIs)
source .venv/bin/activate
set -a && source .env && set +a

# macOS: Also set SSL cert path
SSL_CERT_FILE=$(python3 -m certifi) python -m your_module.worker

# Linux/Production: Just run
python -m your_module.worker
```

**Why load `.env`?** Some libraries (like BAML CLI) read env vars directly instead of through pydantic-settings.

See `reference/workflows-101.md` for detailed walkthrough.

## Core Concepts

### Workflows vs Activities

**Workflows** = Orchestration logic (must be deterministic)
- Define how work flows and in what order
- Can pause/resume execution across days
- Cannot directly call APIs or databases
- Run on Temporal server

**Activities** = Actual work (can fail and be retried)
- Call APIs, databases, external systems
- Can fail and be automatically retried with backoff
- Run on worker instances (can scale horizontally)
- Can be long-running or quick

### Why Determinism Matters

Workflows are replayed from history to recover state after crashes. If a workflow behaves differently on replay, it can corrupt state.

```python
# ❌ DON'T: Non-deterministic
import random
@workflow.defn
class BadWorkflow:
    @workflow.run
    async def run(self, task):
        if random.random() > 0.5:  # Different on replay!
            await workflow.execute_activity(...)
        
# ✅ DO: Put randomness in activities
@activity.defn
async def decide():
    return random.random() > 0.5

@workflow.defn
class GoodWorkflow:
    @workflow.run
    async def run(self, task):
        choice = await workflow.execute_activity(decide)
        if choice:
            await workflow.execute_activity(...)
```

### Pydantic and Workflow Sandbox

**Workflows run in a sandbox** that restricts imports to ensure determinism. Pydantic models can break this because:
- Pydantic uses `annotated_types` and other modules blocked by sandbox
- Pydantic's internal state mutations can cause non-determinism on replay

**Best Practice**: Keep Pydantic in activities only, use `dict` or `dataclass` in workflows.

```python
# ❌ DON'T: Pydantic in workflows (sandbox errors, replay issues)
from compound_api.models import MyPydanticModel  # Breaks sandbox!

@workflow.defn
class BadWorkflow:
    @workflow.run
    async def run(self, request_data: dict) -> dict:
        request = MyPydanticModel.model_validate(request_data)  # ❌
        ...

# ✅ DO: Pydantic validation at activity boundary only
@workflow.defn
class GoodWorkflow:
    """Workflow uses only dict/primitives."""
    @workflow.run
    async def run(self, request_data: Dict[str, Any]) -> Dict[str, Any]:
        # Pass raw dicts to activities
        result = await workflow.execute_activity(
            my_activity,
            args=[request_data],
            schedule_to_close_timeout=timedelta(seconds=60),
        )
        return {"status": "done", "result": result}

@activity.defn
async def my_activity(request_data: dict) -> dict:
    # Pydantic validation happens here, at I/O boundary
    request = MyPydanticModel.model_validate(request_data)
    result = await do_work(request)
    return result.model_dump()  # Return dict, not Pydantic model
```

**Alternatives** (if you must use Pydantic in workflows):
1. **Custom Pydantic converter** (SDK >= v1.10.0): Use `pydantic_converter` sample
2. **Passthrough modules** (not recommended): Bypasses sandbox checks, risks replay issues

### Dependency Management

Execute tasks in correct order based on dependencies:

```python
tasks = [
    Task("A", dependencies=[]),        # No deps, runs first
    Task("B", dependencies=["A"]),     # Runs after A
    Task("C", dependencies=["A", "B"]), # Runs after both A and B
]

# Workflow checks dependencies before executing each task
while not all_done:
    for task in tasks:
        if all_deps_completed(task):
            execute_task(task)
```

## Common Patterns

### 1. Sequential Execution (A → B → C)

```python
@workflow.defn
class SequentialWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        results = {}
        for task in tasks:
            result = await workflow.execute_activity(
                execute_task,
                args=[task.task_id],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results[task.task_id] = result
        return results
```

### 2. Parallel Execution (A || B || C)

```python
@workflow.defn
class ParallelWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        # All activities execute in parallel
        futures = []
        for task in tasks:
            future = workflow.execute_activity(
                execute_task,
                args=[task.task_id],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            futures.append(future)
        
        # Wait for all to complete
        results = {}
        for task, future in zip(tasks, futures):
            results[task.task_id] = await future
        return results
```

### 3. Dependency Management (Complex DAG)

See `reference/workflows-101.md` for detailed implementation.

### 4. Idempotent Caching (Hash-Based Workflow IDs)

Prevent duplicate executions and return cached results for identical requests:

```python
import hashlib
import json
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy

def _workflow_id(request: dict) -> str:
    """Generate deterministic workflow ID from request payload."""
    payload = json.dumps(request, sort_keys=True).encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()
    return f"my-workflow:{digest}"

async def execute_or_cache(client, request: dict):
    workflow_id = _workflow_id(request)
    
    try:
        handle = await client.start_workflow(
            MyWorkflow.run,
            request,
            id=workflow_id,
            task_queue="my-queue",
            # REJECT_DUPLICATE: Don't re-run if workflow already completed
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            # USE_EXISTING: Attach to running workflow instead of failing
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
    except WorkflowAlreadyStartedError:
        # Workflow completed before, return cached result
        handle = client.get_workflow_handle(workflow_id)
    
    return await handle.result()
```

**How it works**:
1. **Workflow ID = hash of request** — Identical inputs produce identical workflow IDs
2. **`REJECT_DUPLICATE`** — Temporal rejects starting a new workflow if one with that ID already completed
3. **Catch and fetch** — When rejected, get the existing handle and return its stored result
4. **Retention** — Results persist in Temporal's history (default: 7 days, configurable per namespace)

**Use cases**: API endpoints that should cache expensive LLM calls, idempotent webhooks, deduplication of user requests.

### 5. Error Handling with Dead-Letter Queue

```python
from temporalio.exceptions import ActivityError

def _extract_error_message(exc: Exception) -> str:
    """Extract detailed error message from Temporal exceptions."""
    if isinstance(exc, ActivityError):
        # Temporal wraps the actual error; extract the cause
        if exc.cause:
            return str(exc.cause)
    return str(exc)

@workflow.defn
class RobustWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        results = {}
        dead_letter = []
        
        for task in tasks:
            try:
                result = await workflow.execute_activity(
                    execute_task,
                    args=[task.task_id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(
                        max_attempts=3,
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                    ),
                )
                results[task.task_id] = result
            except Exception as e:
                # Max retries exhausted, move to dead-letter
                # Extract actual error cause instead of generic "Activity task failed"
                error_msg = _extract_error_message(e)
                dead_letter.append(task.task_id)
                results[task.task_id] = f"FAILED: {error_msg}"
        
        return results
```

**Note**: By default, Temporal wraps activity errors. Use `_extract_error_message()` to unwrap and show the actual cause (e.g., "invalid x-api-key", "429 Too Many Requests") instead of generic "Activity task failed".

## Testing Approach

### Unit Tests (No Server Required)

Test workflows without running Temporal server:

```python
@pytest.mark.asyncio
async def test_workflow_success():
    # Call workflow directly
    workflow = MyWorkflow()
    result = await workflow.run(MyTask("123", "Test"))
    assert result == "Result: 123"
```

### Integration Tests (Server Required)

Test complete workflow execution with real Temporal server:

```python
@pytest.mark.asyncio
async def test_workflow_with_retries():
    client = await Client.connect("localhost:7233")
    
    handle = await client.start_workflow(
        MyWorkflow.run,
        args=[MyTask("123", "Test")],
        id="test-workflow",
        task_queue="test-queue",
    )
    
    result = await handle.result()
    assert result == "Result: 123"
```

See `reference/testing-strategies.md` for comprehensive testing patterns.

## Troubleshooting

| Issue | Solution |
|-------|----------|
| "Connection refused" | Start Temporal server: `temporal server start-dev` |
| "Workflow already registered" | Use unique names: `@workflow.defn(name="workflow-v2")` |
| "Activity timed out" | Increase timeout: `schedule_to_close_timeout=timedelta(seconds=120)` |
| "Task queue not being polled" | Ensure worker is running with correct queue name |
| "Workflow determinism error" | Move non-deterministic code (random, datetime) to activities |
| "No module named 'annotated_types'" | Remove Pydantic from workflows; validate in activities only |
| "Circular dependency detected" | Check task dependencies for cycles |
| "Extra inputs are not permitted" | Add missing env vars to your pydantic-settings `Settings` class |
| `WorkflowAlreadyStartedError` import fails | Import from `temporalio.exceptions`, not `temporalio.client` |
| API hangs but Temporal UI shows success | Wrong API endpoint path; check route prefixes match |
| Second request returns 500 | Handle `WorkflowAlreadyStartedError` to return cached results (see Pattern 4) |

See `reference/troubleshooting.md` for detailed diagnosis.

## Directory Structure

```
~/.agents/skills/building-temporal-workflows/
├── SKILL.md                          # This file
├── reference/                        # Progressive learning docs
│   ├── workflows-101.md             # Workflow fundamentals
│   ├── activities-101.md            # Activity patterns
│   ├── testing-strategies.md        # Testing approaches
│   ├── error-handling.md            # Retry/timeout/dead-letter
│   ├── worker-setup.md              # Worker lifecycle
│   ├── common-patterns.md           # ETL, approval, validation
│   └── troubleshooting.md           # Common issues
├── templates/                        # Copy-paste examples
│   ├── minimal-workflow.py          # Simplest working example
│   ├── activity-patterns.py         # 6 activity patterns
│   └── workflow-patterns.py         # 6 workflow patterns
└── scripts/
    └── create-workflow.sh           # Scaffold new project
```

## Reference Links

- **Temporal Docs**: https://docs.temporal.io/
- **Python SDK**: https://docs.temporal.io/develop/python
- **Best Practices**: https://docs.temporal.io/develop/python/foundations
- **Samples**: https://github.com/temporalio/samples-python

See `reference/` for deep dives on each topic. Start with `workflows-101.md` for fundamentals.
