# Error Handling: Retries, Timeouts, Dead-Letter Queues

Resilience patterns for production workflows: automatic retries with exponential backoff, timeout handling, non-retryable errors, and dead-letter queues.

## Retry Policy

Temporal automatically retries failed activities based on a `RetryPolicy`:

```python
from temporalio.common import RetryPolicy
from datetime import timedelta

retry_policy = RetryPolicy(
    maximum_attempts=3,                         # Total attempts (not retries)
    initial_interval=timedelta(seconds=1),      # Wait after first failure
    backoff_coefficient=2.0,                    # Multiply interval each retry
    maximum_interval=timedelta(seconds=60),     # Cap on wait time
)

result = await workflow.execute_activity(
    my_activity,
    args=[task_id],
    schedule_to_close_timeout=timedelta(seconds=30),
    retry_policy=retry_policy,
)
```

### How Backoff Works

```
initial_interval=1s, backoff_coefficient=2.0, maximum_interval=60s

Attempt 1 fails → wait min(1s × 2⁰, 60s) = 1s
Attempt 2 fails → wait min(1s × 2¹, 60s) = 2s
Attempt 3 fails → wait min(1s × 2², 60s) = 4s
Attempt 4 fails → wait min(1s × 2³, 60s) = 8s
...
Attempt 7 fails → wait min(1s × 2⁶, 60s) = 60s (capped)
```

### Retry Policy Presets

**Conservative** — quick operations, expensive retries:
```python
RetryPolicy(maximum_attempts=2, initial_interval=timedelta(seconds=0.5), backoff_coefficient=1.0)
```

**Standard** — most workflows:
```python
RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=1), backoff_coefficient=2.0, maximum_interval=timedelta(seconds=60))
```

**Aggressive** — critical operations:
```python
RetryPolicy(maximum_attempts=5, initial_interval=timedelta(seconds=0.5), backoff_coefficient=2.0, maximum_interval=timedelta(seconds=120))
```

## Non-Retryable Errors

Some errors should never be retried (bad input, auth failures):

```python
RetryPolicy(
    maximum_attempts=3,
    non_retryable_error_types=[
        "ValueError",            # Validation errors
        "AuthenticationError",   # Auth problems
        "InvalidDataError",      # Permanent data issues
    ],
)
```

Activity-side pattern:

```python
@activity.defn
async def validate_and_process(data: str) -> str:
    if not data:
        raise ValueError("Empty data")  # Won't be retried
    try:
        return await call_api(data)
    except ConnectionError:
        raise  # Will be retried (transient)
```

## Timeout Types

```python
result = await workflow.execute_activity(
    my_activity,
    args=[task_id],
    schedule_to_close_timeout=timedelta(seconds=30),  # Total time from schedule to completion
    start_to_close_timeout=timedelta(seconds=25),      # Time from activity start to completion
    heartbeat_timeout=timedelta(seconds=10),            # Max gap between heartbeat() calls
)
```

- **`schedule_to_close_timeout`**: Entire lifecycle including queue wait + retries. At least one timeout is required.
- **`start_to_close_timeout`**: Per-attempt execution time. Useful when queue wait is unpredictable.
- **`heartbeat_timeout`**: For long-running activities that call `activity.heartbeat()`. If a heartbeat is missed, the activity is considered failed.

### Handling Timeouts in Workflows

```python
from temporalio.exceptions import ActivityError, TimeoutError

@workflow.defn
class TimeoutAwareWorkflow:
    @workflow.run
    async def run(self, task_id: str) -> dict:
        try:
            result = await workflow.execute_activity(
                slow_activity, args=[task_id],
                schedule_to_close_timeout=timedelta(seconds=10),
            )
            return {"status": "ok", "result": result}
        except TimeoutError:
            return {"status": "timeout", "task_id": task_id}
```

### Respecting Cancellation in Activities

```python
@activity.defn
async def long_operation(data: str) -> str:
    try:
        await asyncio.sleep(300)
        return f"Done: {data}"
    except asyncio.CancelledError:
        # Timeout or cancellation — clean up resources
        await cleanup()
        raise  # Re-raise to signal failure
```

## Dead-Letter Queue Pattern

Continue processing remaining tasks when one fails permanently:

```python
from temporalio.exceptions import ActivityError

def _extract_error_message(exc: Exception) -> str:
    """Unwrap Temporal's ActivityError to get the actual cause."""
    if isinstance(exc, ActivityError) and exc.cause:
        return str(exc.cause)
    return str(exc)

@workflow.defn
class RobustWorkflow:
    @workflow.run
    async def run(self, tasks: list[dict]) -> dict:
        results = {}
        dead_letter = []

        for task in tasks:
            try:
                result = await workflow.execute_activity(
                    execute_task, args=[task["id"]],
                    schedule_to_close_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(
                        maximum_attempts=3,
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                    ),
                )
                results[task["id"]] = result
            except Exception as e:
                error_msg = _extract_error_message(e)
                dead_letter.append({
                    "task_id": task["id"],
                    "error": error_msg,
                    "timestamp": str(workflow.now()),
                })
                results[task["id"]] = f"FAILED: {error_msg}"

        return {"completed": results, "dead_letter": dead_letter}
```

**Why `_extract_error_message()`?** Temporal wraps activity errors in `ActivityError`. Without unwrapping, you see "Activity task failed" instead of the actual cause like "429 Too Many Requests".

## Categorized Error Handling

```python
from temporalio.exceptions import ActivityError, TimeoutError

@workflow.defn
class SmartErrorWorkflow:
    @workflow.run
    async def run(self, tasks: list[str]) -> dict:
        results = {"success": [], "timeout": [], "permanent_failure": [], "retries_exhausted": []}

        for task_id in tasks:
            try:
                await workflow.execute_activity(
                    execute_task, args=[task_id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(
                        maximum_attempts=3,
                        non_retryable_error_types=["ValueError"],
                    ),
                )
                results["success"].append(task_id)
            except TimeoutError:
                results["timeout"].append(task_id)
            except ActivityError as e:
                if "ValueError" in str(e):
                    results["permanent_failure"].append(task_id)
                else:
                    results["retries_exhausted"].append(task_id)

        return results
```

## Monitoring Retries from Activities

```python
@activity.defn
async def monitored_activity(data: str) -> str:
    info = activity.info()
    if info.attempt > 1:
        logger.warning(f"Retry {info.attempt - 1} for activity {info.activity_id}")
    try:
        return await process(data)
    except TransientError:
        logger.warning(f"Transient error on attempt {info.attempt}")
        raise
```

## Key Principles

1. **RetryPolicy for transient errors** — network, timeouts, 503s
2. **`non_retryable_error_types` for permanent errors** — validation, auth, bad data
3. **Handle `TimeoutError` explicitly** in workflows
4. **Dead-letter queue** — don't block the whole workflow on one failure
5. **Unwrap `ActivityError`** — use `exc.cause` to get the real error
6. **Log retry attempts** — `activity.info().attempt` tracks the count
7. **Match timeouts to activity type** — quick activities get short timeouts
