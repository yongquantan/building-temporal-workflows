# Building Temporal Workflows

A comprehensive guide and skill for building production-grade distributed task orchestration systems with [Temporal](https://temporal.io/) and Python. Learn to create workflows that survive infrastructure failures, automatically retry on transient errors, and manage complex task dependencies.

## What You'll Learn

- **Workflow Fundamentals**: Design durable workflows that pause/resume over days without losing state
- **Activity Patterns**: Execute actual work (API calls, database ops) with automatic retries and timeouts
- **Error Handling**: Implement dead-letter queues, comprehensive error recovery, and resilience patterns
- **Testing**: Unit test workflows without a server; integration test with full Temporal deployment
- **Real-World Patterns**: ETL pipelines, approval workflows, data validation, dependency management

## Quick Start

### 1. Start Temporal Server

```bash
# Install Temporal CLI (one-time)
brew install temporal

# Start development server (keep this running)
temporal server start-dev
```

### 2. Read the Docs

Start with the **Learning Path** below to understand core concepts:

1. [workflows-101.md](reference/workflows-101.md) — Workflow fundamentals
2. [activities-101.md](reference/activities-101.md) — Activity patterns  
3. [worker-setup.md](reference/worker-setup.md) — Worker lifecycle
4. [error-handling.md](reference/error-handling.md) — Retries, timeouts, dead-letters
5. [testing-strategies.md](reference/testing-strategies.md) — Unit & integration tests

### 3. Copy a Template

Choose a starting point from [templates/](templates/):

```bash
# Minimal working example (simplest)
cp templates/minimal-workflow.py my_workflow.py

# OR copy & customize activity patterns
cp templates/activity-patterns.py my_activities.py

# OR copy & customize workflow patterns
cp templates/workflow-patterns.py my_workflows.py
```

### 4. Run Your First Workflow

```python
# In one terminal, start the worker:
python my_workflow.py

# In another terminal, submit a workflow:
from temporalio.client import Client

async def main():
    client = await Client.connect("localhost:7233")
    handle = await client.start_workflow(
        MyWorkflow.run,
        args=[MyTask("task-1", "My Task")],
        id="workflow-1",
        task_queue="my-queue",
    )
    result = await handle.result()
    print(f"Result: {result}")
```

## Directory Structure

```
├── README.md                      # This file
├── SKILL.md                       # Skill definition for Amp
│
├── reference/                     # Progressive learning docs
│   ├── workflows-101.md          # Core concepts & patterns
│   ├── activities-101.md         # Activity best practices
│   ├── worker-setup.md           # Worker lifecycle management
│   ├── error-handling.md         # Retries, timeouts, dead-letters
│   ├── testing-strategies.md     # Unit & integration testing
│   ├── common-patterns.md        # ETL, approval, validation workflows
│   └── troubleshooting.md        # Common issues & solutions
│
├── templates/                     # Copy-paste examples
│   ├── minimal-workflow.py       # Simplest working example
│   ├── activity-patterns.py      # 6 activity patterns
│   └── workflow-patterns.py      # 6 workflow patterns
│
└── scripts/
    └── create-workflow.sh        # Scaffold a new project
```

## Key Concepts

### Workflows vs Activities

| Aspect | Workflow | Activity |
|--------|----------|----------|
| **Purpose** | Orchestrate work | Do actual work |
| **Behavior** | Must be deterministic | Can be non-deterministic |
| **Calls** | Calls activities | Calls APIs, databases, etc. |
| **Failures** | Retried from start | Retried individually |
| **Location** | Temporal server | Worker instances |
| **Duration** | Minutes to years | Seconds to hours |

### Determinism Requirement

Workflows are replayed from history to recover state. If a workflow behaves differently on replay, state corrupts:

```python
# ❌ DON'T: Non-deterministic
import random
@workflow.defn
class BadWorkflow:
    @workflow.run
    async def run(self, task):
        if random.random() > 0.5:  # Different each replay!
            await workflow.execute_activity(process)

# ✅ DO: Put randomness in activities
@activity.defn
async def make_decision():
    return random.random() > 0.5

@workflow.defn
class GoodWorkflow:
    @workflow.run
    async def run(self, task):
        decision = await workflow.execute_activity(make_decision)
        if decision:
            await workflow.execute_activity(process)
```

## Common Patterns

### Sequential (A → B → C)

```python
@workflow.defn
class SequentialWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        results = {}
        for task in tasks:
            result = await workflow.execute_activity(
                process_task,
                args=[task.id],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results[task.id] = result
        return results
```

### Parallel (A || B || C)

```python
@workflow.defn
class ParallelWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        # Submit all activities concurrently
        futures = [
            workflow.execute_activity(
                process_task,
                args=[task.id],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            for task in tasks
        ]
        
        # Collect results in order
        results = {}
        for task, future in zip(tasks, futures):
            results[task.id] = await future
        return results
```

### Error Handling with Dead-Letter Queue

```python
@workflow.defn
class RobustWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> WorkflowResult:
        results = {}
        dead_letter = []
        
        for task in tasks:
            try:
                result = await workflow.execute_activity(
                    process_task,
                    args=[task.id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(
                        maximum_attempts=3,
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                    ),
                )
                results[task.id] = result
            except Exception as e:
                dead_letter.append({"task_id": task.id, "error": str(e)})
        
        return WorkflowResult(results=results, dead_letter=dead_letter)
```

### Dependency Management

See [workflows-101.md](reference/workflows-101.md) for advanced DAG execution.

## Testing

### Unit Tests (No Server)

```python
@pytest.mark.asyncio
async def test_workflow_logic():
    workflow = MyWorkflow()
    result = await workflow.run(MyTask("id", "name"))
    assert result == expected
```

### Integration Tests (With Server)

```python
@pytest.mark.asyncio
async def test_workflow_end_to_end():
    client = await Client.connect("localhost:7233")
    
    handle = await client.start_workflow(
        MyWorkflow.run,
        args=[MyTask("id", "name")],
        id="test-workflow-1",
        task_queue="test-queue",
    )
    
    result = await handle.result()
    assert result == expected
```

See [testing-strategies.md](reference/testing-strategies.md) for comprehensive patterns.

## Troubleshooting

| Problem | Solution |
|---------|----------|
| "Connection refused" | Start Temporal: `temporal server start-dev` |
| "Workflow already registered" | Use unique names: `@workflow.defn(name="v2")` |
| "Activity timed out" | Increase timeout: `schedule_to_close_timeout=timedelta(seconds=120)` |
| "Task queue not being polled" | Ensure worker runs with matching queue name |
| "Determinism error" | Move `random()`, `now()`, etc. to activities |
| "Circular dependencies" | Check task dependencies for cycles |

See [troubleshooting.md](reference/troubleshooting.md) for detailed diagnosis.

## Resources

- **Temporal Docs**: https://docs.temporal.io/
- **Python SDK**: https://docs.temporal.io/develop/python
- **Best Practices**: https://docs.temporal.io/develop/python/foundations
- **Examples**: https://github.com/temporalio/samples-python

## When to Use Temporal

✅ **Good use cases:**
- Multi-step processes that must complete reliably (ETL, data validation)
- Tasks requiring automatic retry with exponential backoff
- Workflows pausing/resuming over hours or days
- Complex dependencies between tasks (DAGs)
- Long-running operations that must survive crashes
- Systems needing comprehensive error tracking & monitoring

❌ **Avoid if:**
- Single-step, quick operations (use task queues instead)
- Real-time streaming (use event processors)
- Simple cron jobs (use schedulers)
- ACID transactions (use databases)

## Getting Help

1. Check [troubleshooting.md](reference/troubleshooting.md)
2. Review relevant docs in `reference/`
3. Copy a template from `templates/`
4. Check [Temporal community Slack](https://temporal.io/slack)
5. File issues on [GitHub](https://github.com/temporalio/temporal-python-sdk)

---

**Start here**: [workflows-101.md](reference/workflows-101.md)
