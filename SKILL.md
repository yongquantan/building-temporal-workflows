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

### 4. Error Handling with Dead-Letter Queue

```python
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
                        maximum_attempts=3,
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                    ),
                )
                results[task.task_id] = result
            except Exception as e:
                # Max retries exhausted, move to dead-letter
                dead_letter.append(task.task_id)
                results[task.task_id] = f"FAILED: {e}"
        
        return results
```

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
| "Circular dependency detected" | Check task dependencies for cycles |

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
