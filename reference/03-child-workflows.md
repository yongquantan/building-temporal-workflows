# Child Workflows

Sub-orchestration: when to use child workflows vs activities, execution semantics, parallel children, and cancellation behavior.

## When to Use Child Workflows

| Use Case | Activity | Child Workflow |
|----------|----------|----------------|
| Call an API | ✅ | |
| Run a database query | ✅ | |
| Orchestrate multiple steps | | ✅ |
| Need independent retry of a sub-pipeline | | ✅ |
| Need separate event history | | ✅ |
| Need to signal or query a sub-process | | ✅ |
| Simple compute with no coordination | ✅ | |
| Fan-out that may exceed history limits | | ✅ |

**Rule of thumb:** If the sub-task involves orchestration (multiple activities, timers, signals), use a child workflow. If it's a single side-effect, use an activity.

## Basic Child Workflow

```python
from temporalio import workflow
from datetime import timedelta

@workflow.defn
class ChildWorkflow:
    @workflow.run
    async def run(self, item: str) -> str:
        result = await workflow.execute_activity(
            process_item, args=[item],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return f"Processed: {result}"

@workflow.defn
class ParentWorkflow:
    @workflow.run
    async def run(self, items: list[str]) -> list[str]:
        results = []
        for item in items:
            result = await workflow.execute_child_workflow(
                ChildWorkflow.run,
                args=[item],
                id=f"child-{item}",
                task_queue="my-queue",
            )
            results.append(result)
        return results
```

### `execute_child_workflow` Parameters

```python
result = await workflow.execute_child_workflow(
    ChildWorkflow.run,
    args=[item],                                      # Arguments
    id=f"child-{workflow.info().workflow_id}-{item}",  # Unique child ID
    task_queue="my-queue",                             # Can differ from parent
    execution_timeout=timedelta(hours=1),              # Total child lifetime
    retry_policy=RetryPolicy(maximum_attempts=3),      # Retry the entire child
    parent_close_policy=ParentClosePolicy.TERMINATE,   # What happens if parent closes
)
```

## Parallel Child Workflows

Fan out work across children for parallel execution:

```python
import asyncio

@workflow.defn
class ParallelParentWorkflow:
    @workflow.run
    async def run(self, items: list[str]) -> dict[str, str]:
        # Launch all children in parallel
        futures = {
            item: workflow.execute_child_workflow(
                ChildWorkflow.run,
                args=[item],
                id=f"child-{workflow.info().workflow_id}-{item}",
            )
            for item in items
        }

        # Collect results
        results = {}
        for item, future in futures.items():
            try:
                results[item] = await future
            except Exception as e:
                results[item] = f"FAILED: {e}"

        return results
```

## Sliding Window Pattern

Process a large list with bounded concurrency:

```python
import asyncio

@workflow.defn
class SlidingWindowWorkflow:
    @workflow.run
    async def run(self, items: list[str], max_concurrent: int = 10) -> list[str]:
        results = []
        semaphore = asyncio.Semaphore(max_concurrent)

        async def process_with_limit(item: str) -> str:
            async with semaphore:
                return await workflow.execute_child_workflow(
                    ChildWorkflow.run,
                    args=[item],
                    id=f"child-{workflow.info().workflow_id}-{item}",
                )

        tasks = [process_with_limit(item) for item in items]
        results = list(await asyncio.gather(*tasks, return_exceptions=True))

        return [
            r if isinstance(r, str) else f"FAILED: {r}"
            for r in results
        ]
```

## Parent Close Policy

Controls what happens to children when the parent workflow closes (completes, fails, times out, or is cancelled):

```python
from temporalio.workflow import ParentClosePolicy

await workflow.execute_child_workflow(
    ChildWorkflow.run,
    args=[item],
    parent_close_policy=ParentClosePolicy.TERMINATE,  # Default
)
```

| Policy | Behavior |
|--------|----------|
| `TERMINATE` | Child is terminated when parent closes (default) |
| `REQUEST_CANCEL` | Child receives a cancellation request but can handle it gracefully |
| `ABANDON` | Child continues running independently after parent closes |

Use `ABANDON` when child workflows should complete regardless of the parent (e.g., cleanup tasks, notifications).

## Cancellation

### Parent cancels child

When a parent workflow is cancelled, children are cancelled by default (`TERMINATE`). To handle cancellation gracefully in a child:

```python
@workflow.defn
class GracefulChildWorkflow:
    @workflow.run
    async def run(self, item: str) -> str:
        try:
            result = await workflow.execute_activity(
                slow_process, args=[item],
                schedule_to_close_timeout=timedelta(minutes=10),
            )
            return result
        except asyncio.CancelledError:
            # Parent cancelled us — do cleanup
            await workflow.execute_activity(
                cleanup, args=[item],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            raise
```

### Explicitly cancel a child

```python
@workflow.defn
class TimeoutParentWorkflow:
    @workflow.run
    async def run(self, item: str) -> str:
        # Start child without awaiting
        handle = await workflow.start_child_workflow(
            ChildWorkflow.run,
            args=[item],
            id=f"child-{item}",
        )

        # Wait with timeout
        done = await workflow.wait_condition(
            lambda: handle.first_execution_run_id is not None,
            timeout=timedelta(minutes=30),
        )

        if not done:
            await handle.cancel()
            return "Child timed out"

        return await handle.result()
```

## Child Workflow vs Activity: Decision Matrix

```
Does the sub-task need:
├─ Multiple steps / activities? → Child Workflow
├─ Its own retry policy?        → Child Workflow
├─ Signals / queries?           → Child Workflow
├─ Independent event history?   → Child Workflow
├─ Just a single API call?      → Activity
└─ Just computation?            → Activity
```

## Key Takeaways

1. **Child workflows have their own event history** — keeps parent history small
2. **Parallel children** via `asyncio.gather()` or semaphore for bounded concurrency
3. **Register children in the worker** — both parent and child workflow classes
4. **Use unique child IDs** — typically derived from parent workflow ID + item key
5. **Parent close policy** controls child lifecycle when parent ends
6. **For large fan-outs**, combine child workflows with continue-as-new (see `04-continue-as-new.md`)
