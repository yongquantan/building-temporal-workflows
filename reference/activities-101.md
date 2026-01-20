# Activities 101: Patterns & Best Practices

Learn how to design, implement, and test activities that are resilient, retryable, and production-grade.

## What is an Activity?

An activity is a function that **performs actual work**. Activities:

- Call APIs, databases, external systems
- Can fail and be automatically retried
- Cannot directly affect workflow logic (determinism)
- Run on worker instances (can scale horizontally)
- Can be short or long-running

## Basic Activity

Every activity has this structure:

```python
from temporalio import activity
import logging

logger = logging.getLogger(__name__)

@activity.defn  # Registers as a Temporal activity
async def my_activity(input_param: str) -> str:
    """
    Perform work here.
    
    Args:
        input_param: Input from workflow
    
    Returns:
        Result to return to workflow
    
    Raises:
        Exception: Raised if work fails (will be retried)
    """
    logger.info(f"Processing {input_param}")
    
    # Do the actual work
    result = f"Processed: {input_param}"
    
    return result
```

Key points:
- `@activity.defn` decorator registers the activity
- `async def` for concurrency
- Can raise exceptions (triggers retries)
- Return value goes back to workflow

## Activity Anatomy

Access activity context inside your activity:

```python
from temporalio import activity

@activity.defn
async def smart_activity(task_id: str) -> str:
    """Activity with full context awareness."""
    
    # Get activity info
    info = activity.info()
    
    # Current attempt number (1, 2, 3, ... on retries)
    attempt = info.attempt
    
    # Retry count (0, 1, 2, ...)
    retry_count = info.attempt - 1
    
    # Activity ID
    activity_id = info.activity_id
    
    # Workflow ID
    workflow_id = info.workflow_id
    
    # Use in your logic
    if attempt > 1:
        logger.warning(f"Retry {retry_count} for activity {activity_id}")
    
    try:
        result = do_work(task_id)
        return result
    except TransientError as e:
        if attempt < 3:
            logger.info(f"Transient error on attempt {attempt}, will retry")
            raise  # Triggers retry
        else:
            logger.error(f"Failed after {attempt} attempts")
            raise
```

## Common Activity Patterns

### Pattern 1: Simple Work

```python
@activity.defn
async def simple_work(name: str) -> str:
    """Simplest activity: do work and return result."""
    print(f"Processing {name}")
    return f"Done: {name}"
```

### Pattern 2: Error Detection

```python
@activity.defn
async def work_with_errors(data: str) -> str:
    """Activity that detects and handles errors."""
    try:
        result = process(data)
        if not validate(result):
            raise ValueError("Validation failed")
        return result
    except ValueError as e:
        # Don't retry validation errors
        logger.error(f"Validation error: {e}")
        raise  # Workflow will catch, no retry
    except ConnectionError as e:
        # Do retry connection errors
        logger.warning(f"Connection error: {e}")
        raise  # Will trigger retry
```

### Pattern 3: Long-Running with Timeout

```python
import asyncio

@activity.defn
async def long_task(duration_seconds: int) -> str:
    """Activity that takes time, respects timeouts."""
    info = activity.info()
    
    try:
        # Do long work
        await asyncio.sleep(duration_seconds)
        return f"Completed after {duration_seconds}s"
    
    except asyncio.CancelledError:
        # Timeout occurred - clean up
        logger.warning("Task cancelled due to timeout")
        # Could save progress, cleanup connections, etc.
        raise
```

### Pattern 4: Retryable with Exponential Backoff

Workflow controls retries, but activity can detect retry attempt:

```python
@activity.defn
async def smart_retry(api_endpoint: str) -> str:
    """Activity aware of retry attempt."""
    info = activity.info()
    attempt = info.attempt
    
    try:
        response = await call_api(api_endpoint)
        return response.data
    
    except APIError as e:
        if attempt >= 3:
            # Last attempt, don't retry
            logger.error(f"Failed after {attempt} attempts: {e}")
            raise
        
        if is_transient(e):
            logger.info(f"Transient error (attempt {attempt}): {e}")
            raise  # Will retry
        else:
            logger.error(f"Non-transient error: {e}")
            raise  # Will retry per policy, but might fail
```

### Pattern 5: Batch Processing

```python
@activity.defn
async def process_batch(items: List[str]) -> Dict[str, str]:
    """Process multiple items, tracking results."""
    results = {}
    errors = {}
    
    for item in items:
        try:
            result = process_item(item)
            results[item] = result
        except Exception as e:
            errors[item] = str(e)
    
    if errors:
        logger.warning(f"Failed items: {errors}")
    
    return {
        "success": results,
        "failed": errors,
    }
```

### Pattern 6: Status Polling

```python
@activity.defn
async def poll_status(job_id: str, maximum_attempts: int = 10) -> str:
    """Poll external system until job completes."""
    for attempt in range(maximum_attempts):
        status = check_job_status(job_id)
        
        if status == "complete":
            return "Job completed"
        elif status == "failed":
            raise RuntimeError("Job failed")
        else:
            # Still running, wait and retry
            logger.info(f"Job still running (attempt {attempt})")
            await asyncio.sleep(5)
    
    raise TimeoutError("Job polling timeout")
```

## Registering Activities

Activities must be registered with the worker:

```python
from temporalio.client import Client
from temporalio.worker import Worker

async def main():
    client = await Client.connect("localhost:7233")
    
    # List all activities
    activities = [
        my_activity,
        work_with_errors,
        long_task,
        smart_retry,
        process_batch,
        poll_status,
    ]
    
    async with Worker(
        client,
        task_queue="my-queue",
        activities=activities,  # Register here
        workflows=[MyWorkflow],  # Also register workflows
    ):
        print("Worker running with 6 activities")
```

## Testing Activities

Unit test activities without Temporal:

```python
import pytest

@pytest.mark.asyncio
async def test_simple_work():
    """Test activity directly."""
    result = await simple_work("test")
    assert result == "Done: test"

@pytest.mark.asyncio
async def test_work_with_errors():
    """Test error handling."""
    with pytest.raises(ValueError):
        await work_with_errors("invalid")

@pytest.mark.asyncio
async def test_batch_processing():
    """Test batch activity."""
    items = ["a", "b", "c"]
    result = await process_batch(items)
    
    assert len(result["success"]) > 0
    assert "failed" in result
```

## Key Takeaways

1. **Activities perform side effects** - call APIs, databases, etc.
2. **Exceptions trigger retries** - raise to retry, handle to continue
3. **Use activity.info()** - access attempt, activity_id, workflow_id
4. **Handle timeouts gracefully** - catch CancelledError for cleanup
5. **Detect transient errors** - raise those, handle permanent errors
6. **Test independently** - unit test without Temporal

See `error-handling.md` for retry policies and timeout configuration.
