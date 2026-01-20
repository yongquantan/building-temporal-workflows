# Workflows 101: Fundamentals & Patterns

Master the basics of building deterministic Temporal workflows that orchestrate complex task dependencies.

## What is a Workflow?

A workflow is **deterministic orchestration logic** that defines how work should happen and in what order. It:

- Cannot perform side effects directly (no API calls, database writes)
- Must be deterministic (same input → same output, always)
- Can pause and resume over hours/days without losing state
- Runs on the Temporal server, not on workers

## Workflow Anatomy

Every Temporal workflow has this structure:

```python
from temporalio import workflow
from datetime import timedelta

@workflow.defn  # Registers this as a Temporal workflow
class MyWorkflow:
    
    @workflow.run  # The entry point when workflow starts
    async def run(self, input_data: MyRequest) -> MyResponse:
        # 1. Call activities to do work
        result = await workflow.execute_activity(
            my_activity,
            args=[input_data.task_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        
        # 2. Process results
        processed = process_result(result)
        
        # 3. Return final result
        return MyResponse(success=True, result=processed)
```

Key points:
- `@workflow.defn` decorator registers the workflow
- `@workflow.run` method is the entry point
- `async def` because workflows are asynchronous
- Return type is what clients receive

## Executing Activities

Activities do the actual work. Call them from workflows:

```python
from datetime import timedelta

# Simple activity execution
result = await workflow.execute_activity(
    my_activity,
    args=[task_id, name],  # Arguments to activity
    schedule_to_close_timeout=timedelta(seconds=30),
)
```

**Key parameters:**
- `args`: Arguments passed to the activity
- `schedule_to_close_timeout`: Maximum time from when activity is scheduled to when it must complete
- `retry_policy`: (optional) How to retry on failure
- `start_to_close_timeout`: (optional) Maximum time for activity to run

## Task Dependencies

Execute tasks in correct order based on dependencies:

```python
@dataclass
class Task:
    task_id: str
    dependencies: List[str]  # IDs of tasks that must complete first

# Example:
tasks = [
    Task("A", dependencies=[]),         # A has no dependencies
    Task("B", dependencies=["A"]),      # B depends on A
    Task("C", dependencies=["A", "B"]), # C depends on both A and B
]
```

The workflow respects dependencies by checking before execution:

```python
@workflow.defn
class DependencyWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        results = {}
        completed = set()
        
        # Keep executing until all tasks are done
        while len(completed) < len(tasks):
            
            # Find tasks ready to execute
            for task in tasks:
                if task.task_id in completed:
                    continue  # Already done
                
                # Check if all dependencies are done
                deps_satisfied = all(
                    dep_id in completed for dep_id in task.dependencies
                )
                
                if deps_satisfied:
                    # Execute the task
                    result = await workflow.execute_activity(
                        execute_task,
                        args=[task.task_id],
                        schedule_to_close_timeout=timedelta(seconds=30),
                    )
                    results[task.task_id] = result
                    completed.add(task.task_id)
        
        return results
```

## Error Handling Basics

Handle activity failures gracefully:

```python
from temporalio.exceptions import ActivityError

@workflow.defn
class RobustWorkflow:
    @workflow.run
    async def run(self, task: Task) -> Dict:
        results = {}
        
        try:
            # Try to execute activity
            result = await workflow.execute_activity(
                execute_task,
                args=[task.task_id],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results[task.task_id] = result
        
        except ActivityError as e:
            # Activity failed (even after retries)
            results[task.task_id] = f"Failed: {e}"
            # Workflow continues, doesn't crash
        
        return results
```

## Circular Dependency Detection

Prevent infinite loops by detecting when no progress can be made:

```python
@workflow.defn
class SafeDependencyWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        results = {}
        completed = set()
        
        while len(completed) < len(tasks):
            # Find ready tasks
            ready = [
                t for t in tasks
                if t.task_id not in completed and
                all(d in completed for d in t.dependencies)
            ]
            
            # No ready tasks = circular dependency
            if not ready:
                remaining = [t.task_id for t in tasks if t.task_id not in completed]
                raise RuntimeError(
                    f"Circular dependency! Completed: {completed}, "
                    f"Remaining: {remaining}"
                )
            
            # Execute all ready tasks
            for task in ready:
                result = await workflow.execute_activity(
                    execute_task,
                    args=[task.task_id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                )
                results[task.task_id] = result
                completed.add(task.task_id)
        
        return results
```

## Complete Example: ETL with Dependencies

Real-world example: Extract data, validate, transform, then load.

```python
from dataclasses import dataclass
from typing import List, Dict
from temporalio import workflow, activity
from datetime import timedelta

# Model
@dataclass
class Task:
    task_id: str
    name: str
    dependencies: List[str] = None

# Activities
@activity.defn
async def extract_data(source: str) -> str:
    """Extract data from source."""
    print(f"Extracting from {source}")
    await asyncio.sleep(1)  # Simulate work
    return f"Extracted from {source}"

@activity.defn
async def validate_data(data: str) -> str:
    """Validate extracted data."""
    print(f"Validating: {data}")
    await asyncio.sleep(0.5)
    return "Validation passed"

@activity.defn
async def transform_data(data: str) -> str:
    """Transform data."""
    print(f"Transforming: {data}")
    await asyncio.sleep(0.5)
    return f"Transformed: {data}"

@activity.defn
async def load_data(data: str) -> str:
    """Load data to destination."""
    print(f"Loading: {data}")
    await asyncio.sleep(1)
    return "Load complete"

# Workflow
@workflow.defn
class ETLWorkflow:
    @workflow.run
    async def run(self, source: str) -> Dict[str, str]:
        """
        ETL workflow with dependency chain:
        extract → validate → transform → load
        """
        results = {}
        
        # Extract
        extracted = await workflow.execute_activity(
            extract_data,
            args=[source],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        results["extract"] = extracted
        
        # Validate (depends on extract)
        validated = await workflow.execute_activity(
            validate_data,
            args=[extracted],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        results["validate"] = validated
        
        # Transform (depends on validate)
        transformed = await workflow.execute_activity(
            transform_data,
            args=[validated],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        results["transform"] = transformed
        
        # Load (depends on transform)
        loaded = await workflow.execute_activity(
            load_data,
            args=[transformed],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        results["load"] = loaded
        
        return results
```

Run this workflow:

```python
client = await Client.connect("localhost:7233")

handle = await client.start_workflow(
    ETLWorkflow.run,
    args=["s3://my-bucket/data.csv"],
    id="etl-workflow-1",
    task_queue="etl-queue",
)

result = await handle.result()
print(result)
# Output: {
#   'extract': 'Extracted from s3://...',
#   'validate': 'Validation passed',
#   'transform': 'Transformed: ...',
#   'load': 'Load complete'
# }
```

## Key Takeaways

1. **Workflows orchestrate** - they define order and logic
2. **Activities execute** - they do the actual work
3. **Dependencies control order** - check before executing
4. **Errors don't crash workflows** - catch and handle gracefully
5. **Circular dependencies cause hangs** - detect and fail fast
6. **Must be deterministic** - same input always gives same output

See `SKILL.md` for quick reference or move to `activities-101.md` for deep dive on activity patterns.
