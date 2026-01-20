# Error Handling: Retries, Timeouts, Dead-Letter Queues

Master resilience patterns: automatic retries with exponential backoff, timeout handling, and dead-letter queues for permanent failures.

## Retry Policy Basics

Temporal automatically retries failed activities using a retry policy:

```python
from temporalio.common import RetryPolicy
from datetime import timedelta

retry_policy = RetryPolicy(
    maximum_attempts=3,                        # Retry up to 3 times
    initial_interval=timedelta(seconds=1), # Wait 1s after first failure
    backoff_coefficient=2.0,               # Double wait time each retry
    maximum_interval=timedelta(seconds=60),# Cap max wait at 60s
)

result = await workflow.execute_activity(
    my_activity,
    args=[task_id],
    schedule_to_close_timeout=timedelta(seconds=30),
    retry_policy=retry_policy,
)
```

## How Retries Work

```
Attempt 1: Start → Fail
           ↓ wait 1s
Attempt 2: Start → Fail
           ↓ wait 2s
Attempt 3: Start → Fail
           ↓
           GIVE UP (maximum_attempts=3 reached)
```

**Total wait time:** 1s + 2s = 3 seconds (plus activity execution time)

## Retry Policy Configuration

### Conservative (Less Resilient, Lower Cost)

For quick operations or when retries are expensive:

```python
RetryPolicy(
    maximum_attempts=2,  # Only retry once
    initial_interval=timedelta(seconds=0.5),
    backoff_coefficient=1.0,  # No backoff
)
```

### Standard (Good Balance)

For most workflows:

```python
RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=60),
)
```

### Aggressive (More Resilient, Higher Cost)

For critical operations:

```python
RetryPolicy(
    maximum_attempts=5,
    initial_interval=timedelta(seconds=0.5),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=120),
)
```

## Non-Retryable Errors

Some errors should never be retried:

```python
RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    # Don't retry these specific errors
    non_retryable_error_types=[
        "ValueError",       # Validation errors
        "AuthenticationError",  # Auth problems
        "InvalidDataError",  # Permanent data issues
    ]
)
```

Example activity that raises non-retryable error:

```python
@activity.defn
async def validate_task(task_id: str) -> str:
    """Validate task - fail permanently on bad data."""
    try:
        task = fetch_task(task_id)
        if not task.is_valid():
            # This error won't be retried
            raise ValueError(f"Invalid task: {task}")
        return "Valid"
    except ConnectionError:
        # This will be retried (transient)
        raise
```

## Timeout Handling

Configure timeouts for activities:

```python
from datetime import timedelta

result = await workflow.execute_activity(
    slow_activity,
    args=[task_id],
    # Total time from schedule to completion
    schedule_to_close_timeout=timedelta(seconds=30),
    # Actual activity runtime (more lenient)
    start_to_close_timeout=timedelta(seconds=25),
    # Max time between heartbeats
    heartbeat_timeout=timedelta(seconds=10),
)
```

**Timeout types:**

- `schedule_to_close_timeout`: Total time from when activity is scheduled until it must complete
- `start_to_close_timeout`: Time from when activity actually starts until it must complete
- `heartbeat_timeout`: Max time between heartbeats from long-running activities

## Handling Timeout in Workflow

```python
from temporalio.exceptions import TimeoutError as TemporalTimeoutError

@workflow.defn
class TimeoutAwareWorkflow:
    @workflow.run
    async def run(self, task_id: str) -> Dict[str, str]:
        results = {}
        
        try:
            result = await workflow.execute_activity(
                slow_activity,
                args=[task_id],
                schedule_to_close_timeout=timedelta(seconds=10),
            )
            results["result"] = result
        
        except TemporalTimeoutError:
            # Activity took too long
            logger.error(f"Activity timeout for {task_id}")
            results["result"] = "TIMEOUT"
            # Can continue with other tasks or fail workflow
            # Don't crash - handle gracefully
        
        return results
```

## Timeout in Activity

Long-running activities should respect timeouts:

```python
import asyncio
from temporalio import activity

@activity.defn
async def long_operation(data: str, duration_seconds: int) -> str:
    """Long operation that respects timeouts."""
    try:
        # Simulate long work
        await asyncio.sleep(duration_seconds)
        return f"Completed: {data}"
    
    except asyncio.CancelledError:
        # Timeout occurred - clean up
        logger.warning(f"Operation cancelled for {data}")
        # Could save progress, release resources
        await cleanup()
        raise  # Re-raise to signal timeout to workflow
```

## Dead-Letter Queue Pattern

Move permanently failed tasks aside:

```python
from temporalio.exceptions import ActivityError

@workflow.defn
class RobustWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        results = {}
        dead_letter = []
        
        for task in tasks:
            try:
                # Activity with retries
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
            
            except ActivityError as e:
                # Max retries exhausted
                logger.error(f"Task {task.task_id} failed: {e}")
                dead_letter.append({
                    "task_id": task.task_id,
                    "error": str(e),
                    "timestamp": workflow.now(),
                })
                # Don't crash - continue with other tasks
                results[task.task_id] = f"FAILED: {e}"
        
        # Return results including dead-letter queue
        return {
            "completed": results,
            "dead_letter": dead_letter,
        }
```

## Exponential Backoff Calculation

```
initial_interval = 1s
backoff_coefficient = 2.0
maximum_interval = 60s

Attempt 1 fails → Wait: min(1s * 2^0, 60s) = 1s
Attempt 2 fails → Wait: min(1s * 2^1, 60s) = 2s
Attempt 3 fails → Wait: min(1s * 2^2, 60s) = 4s
Attempt 4 fails → Wait: min(1s * 2^3, 60s) = 8s
Attempt 5 fails → Wait: min(1s * 2^4, 60s) = 16s
Attempt 6 fails → Wait: min(1s * 2^5, 60s) = 32s
Attempt 7 fails → Wait: min(1s * 2^6, 60s) = 60s (capped)
```

Total wait time for 7 attempts: 1 + 2 + 4 + 8 + 16 + 32 + 60 = 123 seconds

## Complex Error Handling Strategy

```python
from temporalio.exceptions import ActivityError, TimeoutError

@workflow.defn
class SmartErrorWorkflow:
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict:
        results = {
            "success": [],
            "retried": [],
            "timeout": [],
            "permanent_failure": [],
        }
        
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
                        non_retryable_error_types=["ValueError"],
                    ),
                )
                results["success"].append(task.task_id)
            
            except TimeoutError:
                # Activity timed out
                logger.warning(f"Timeout for {task.task_id}")
                results["timeout"].append(task.task_id)
                # Could retry with longer timeout
            
            except ActivityError as e:
                # Activity failed permanently
                if "validation" in str(e).lower():
                    # Permanent error
                    logger.error(f"Permanent failure: {task.task_id}")
                    results["permanent_failure"].append(task.task_id)
                else:
                    # Transient error exhausted retries
                    logger.error(f"Retries exhausted: {task.task_id}")
                    results["retried"].append(task.task_id)
        
        return results
```

## Monitoring Retries

Check activity info to monitor retry behavior:

```python
@activity.defn
async def monitored_activity(data: str) -> str:
    """Activity that monitors its own retries."""
    info = activity.info()
    
    logger.info(f"Activity {info.activity_id}")
    logger.info(f"  Attempt: {info.attempt}")
    logger.info(f"  Workflow: {info.workflow_id}")
    logger.info(f"  Task Queue: {info.task_queue}")
    
    if info.attempt > 1:
        logger.warning(f"Retry {info.attempt - 1} for {data}")
    
    try:
        result = process(data)
        return result
    except TransientError as e:
        logger.warning(f"Transient error (will retry): {e}")
        raise
```

## Key Principles

1. **Use RetryPolicy for transient errors** - network, timeouts, service unavailable
2. **Non-retryable for permanent errors** - validation, auth, bad data
3. **Handle timeouts explicitly** - catch TimeoutError in workflow
4. **Use dead-letter queue** - don't block on one failure
5. **Monitor retry attempts** - log when retrying
6. **Exponential backoff** - prevents overwhelming failed services
7. **Set appropriate timeouts** - per activity type (quick vs slow)

See `SKILL.md` for quick reference or `common-patterns.md` for real-world examples.
