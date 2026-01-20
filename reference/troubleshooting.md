# Troubleshooting: Common Issues & Solutions

Quickly diagnose and fix common Temporal workflow problems.

## Connection Issues

### "Connection refused" when connecting to Temporal

**Symptoms:**
```
ConnectionError: [Errno 111] Connection refused
```

**Causes:**
1. Temporal server not running
2. Server running on different host/port
3. Network connectivity issue

**Solutions:**

```bash
# 1. Start Temporal server
temporal server start-dev

# 2. Verify server is running
curl http://localhost:8233/api/namespaces

# 3. Check if port is in use
lsof -i :7233

# 4. Connect to different host
client = await Client.connect("192.168.1.100:7233")
```

## Workflow Registration Issues

### "Workflow already registered"

**Symptoms:**
```
WorkflowAlreadyRegistered: Workflow 'MyWorkflow' is already registered
```

**Causes:**
1. Workflow registered multiple times
2. Multiple workers with same workflows on same queue
3. Stale workflow definition

**Solutions:**

```python
# Use unique names for different versions
@workflow.defn(name="my-workflow-v1")
class MyWorkflow:
    ...

# Or use unique workflow names per instance
import uuid
workflow_name = f"my-workflow-{uuid.uuid4()}"

@workflow.defn(name=workflow_name)
class MyWorkflow:
    ...
```

### Workflow not found when starting

**Symptoms:**
```
Workflow not found: MyWorkflow
```

**Causes:**
1. Workflow not registered in worker
2. Wrong workflow name
3. Worker not polling task queue

**Solutions:**

```python
# Verify registration
async with Worker(
    client,
    task_queue="my-queue",
    workflows=[MyWorkflow],  # ← Include here
    activities=[...],
):
    ...

# Check task queue name matches
await client.start_workflow(
    MyWorkflow.run,
    task_queue="my-queue",  # ← Must match worker queue
)

# Verify worker is running
# Check logs for "Worker running"
```

## Activity Issues

### "Activity timed out"

**Symptoms:**
```
ActivityError: Activity failed: Schedule to close timeout
```

**Causes:**
1. Activity takes longer than timeout
2. Activity hanging indefinitely
3. Worker is overloaded

**Solutions:**

```python
# Increase timeout
result = await workflow.execute_activity(
    slow_activity,
    args=[...],
    schedule_to_close_timeout=timedelta(minutes=10),  # ← Increase
)

# Or split into faster activities
@activity.defn
async def fast_activity_part1():
    # Do 1/3 of work
    ...

@activity.defn
async def fast_activity_part2():
    # Do 1/3 of work
    ...

# Check activity logs
# Verify worker has enough resources
```

### "Activity not found"

**Symptoms:**
```
Activity not found: my_activity
```

**Causes:**
1. Activity not registered in worker
2. Wrong activity name
3. Import path issue

**Solutions:**

```python
# Verify import
from activities import my_activity  # ← Check import

# Verify registration
async with Worker(
    client,
    task_queue="my-queue",
    activities=[my_activity],  # ← Include here
):
    ...

# Check activity name
@activity.defn
async def my_activity():  # ← Matches usage
    ...
```

### "Activity execution failed" with max retries exhausted

**Symptoms:**
```
ActivityError: Activity failed after 3 attempts
```

**Causes:**
1. Activity permanently failing
2. Retry policy too aggressive
3. Non-transient error retried

**Solutions:**

```python
# Check activity logs for actual error
logger.error(f"Activity failed: {e}")

# Don't retry non-transient errors
@activity.defn
async def my_activity(data):
    if not validate(data):
        raise ValueError("Invalid data")  # Won't be retried
    ...

# Use non_retryable_error_types
retry_policy=RetryPolicy(
    maximum_attempts=3,
    non_retryable_error_types=["ValueError", "AuthError"],
)

# Or handle in workflow
try:
    result = await workflow.execute_activity(...)
except ActivityError as e:
    if "validation" in str(e).lower():
        # Don't retry, move to dead-letter
        results[task_id] = "VALIDATION_FAILED"
    else:
        raise  # Retry
```

## Workflow Logic Issues

### "Circular dependency detected"

**Symptoms:**
```
RuntimeError: Circular dependency detected
```

**Causes:**
1. Task A depends on B, B depends on A
2. Complex circular chain in dependencies

**Solutions:**

```python
# Check dependencies
tasks = [
    Task("A", ["B"]),  # A depends on B
    Task("B", ["A"]),  # B depends on A ← Circular!
]

# Fix by removing cycle
tasks = [
    Task("A", []),  # A has no deps
    Task("B", ["A"]),  # B depends on A
]

# Validate before workflow
def has_cycle(tasks):
    """Check for circular dependencies."""
    visited = set()
    rec_stack = set()
    
    def visit(task_id):
        visited.add(task_id)
        rec_stack.add(task_id)
        
        task = {t.task_id: t for t in tasks}[task_id]
        for dep in task.dependencies:
            if dep not in visited:
                if visit(dep):
                    return True
            elif dep in rec_stack:
                return True
        
        rec_stack.remove(task_id)
        return False
    
    return any(visit(t.task_id) for t in tasks)
```

### "Workflow determinism error"

**Symptoms:**
```
NonDeterministicWorkflowError: Workflow not deterministic
```

**Causes:**
1. Using `random.random()` in workflow
2. Using `datetime.now()` in workflow
3. Non-deterministic control flow

**Solutions:**

```python
# ❌ DON'T: Non-deterministic
@workflow.defn
class BadWorkflow:
    @workflow.run
    async def run(self):
        delay = random.randint(1, 10)  # Non-deterministic!
        if datetime.now().hour > 12:  # Non-deterministic!
            ...

# ✅ DO: Put randomness in activities
@activity.defn
async def get_random_delay():
    return random.randint(1, 10)

@workflow.defn
class GoodWorkflow:
    @workflow.run
    async def run(self):
        delay = await workflow.execute_activity(get_random_delay)
        
        # Use workflow.now() instead of datetime.now()
        current_time = workflow.now()
        if current_time.hour > 12:
            ...
```

### Workflow doesn't progress

**Symptoms:**
- Workflow stuck in running state
- Activities not executing
- No errors in logs

**Causes:**
1. Worker not running or not polling
2. Task queue name mismatch
3. Infinite loop in workflow

**Solutions:**

```bash
# 1. Verify worker is running
ps aux | grep "python worker.py"

# 2. Check worker logs
tail -f logs/worker.log

# 3. Verify task queue
# In workflow
task_queue="my-queue"
# In worker
task_queue="my-queue"  # Must match!

# 4. Check for infinite loops
@workflow.defn
class ProblematicWorkflow:
    @workflow.run
    async def run(self, tasks):
        # ❌ Infinite loop
        while True:  # Never exits!
            for task in tasks:
                ...
        
        # ✅ Fixed
        while len(completed) < len(tasks):
            for task in tasks:
                ...
            if no_progress_made:
                break
```

## Testing Issues

### Tests hang/timeout

**Symptoms:**
- Test runs forever
- Test times out after 30 seconds
- No error message

**Causes:**
1. Workflow waiting for activity that never completes
2. Circular dependency in test workflow
3. Worker not running (for integration tests)

**Solutions:**

```python
# Add timeout to tests
@pytest.mark.asyncio
async def test_workflow():
    # This test will timeout after 10 seconds
    workflow = MyWorkflow()
    
    # Set timeout
    import asyncio
    try:
        result = await asyncio.wait_for(
            workflow.run(tasks),
            timeout=10.0,  # 10 second timeout
        )
    except asyncio.TimeoutError:
        pytest.fail("Workflow timed out")

# For integration tests, ensure server is running
# Terminal 1: temporal server start-dev
# Terminal 2: pytest test_integration.py
```

### ImportError in tests

**Symptoms:**
```
ImportError: cannot import name 'my_activity'
```

**Causes:**
1. Wrong import path
2. Module not in Python path
3. Circular imports

**Solutions:**

```bash
# Check import path
python -c "from activities import my_activity"

# Add to Python path if needed
export PYTHONPATH=/path/to/project:$PYTHONPATH

# Fix circular imports
# activities.py → workflows.py → activities.py
# Solution: Move shared models to separate file
```

## Monitoring & Debugging

### Check workflow execution

```bash
# List recent workflows
temporal workflow list

# Show workflow details
temporal workflow describe --workflow-id=my-workflow-123

# Get workflow history
temporal workflow show --workflow-id=my-workflow-123 --follow

# Get activity details
temporal activity describe --workflow-id=my-workflow-123
```

### View logs

```bash
# Worker logs
tail -f logs/worker.log

# Get specific workflow logs
temporal workflow show --workflow-id=my-workflow-123 | grep -i error

# Stream logs (follow)
tail -f logs/*.log | grep "my-workflow"
```

### Enable debug logging

```python
import logging

# Enable debug logging
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("temporalio")
logger.setLevel(logging.DEBUG)
```

## Performance Issues

### Slow workflow execution

**Symptoms:**
- Workflow takes longer than expected
- High CPU usage
- Many activities queued

**Solutions:**

```python
# 1. Check for sequential bottlenecks
# ❌ Sequential (A then B then C)
await workflow.execute_activity(A)
await workflow.execute_activity(B)
await workflow.execute_activity(C)

# ✅ Parallel when possible
futures = [
    workflow.execute_activity(A),
    workflow.execute_activity(B),
    workflow.execute_activity(C),
]
await asyncio.gather(*futures)

# 2. Increase worker concurrency
async with Worker(
    client,
    max_concurrent_activity_executions=200,  # ← Increase
    max_concurrent_workflow_executions=200,  # ← Increase
):
    ...

# 3. Use multiple workers
# Start multiple worker processes on different machines
```

### High memory usage

**Causes:**
1. Too many pending activities
2. Large workflow state
3. Memory leak in activity

**Solutions:**

```python
# 1. Batch process instead of all at once
for batch in chunks(items, 100):
    results = await process_batch(batch)

# 2. Clear large objects
@activity.defn
async def process_large_data(data):
    try:
        result = process(data)
        return result
    finally:
        del data  # Free memory

# 3. Monitor memory
import psutil
process = psutil.Process()
print(process.memory_info())
```

## Quick Diagnostic Checklist

```
□ Temporal server running? → temporal server start-dev
□ Worker running? → python worker.py
□ Correct task queue name? → Worker queue == Workflow queue
□ All activities registered? → activities=[...]
□ All workflows registered? → workflows=[...]
□ Deterministic workflow? → Use workflow.now(), not datetime.now()
□ Activity timeout sufficient? → schedule_to_close_timeout=...
□ No circular dependencies? → Check task.dependencies
□ Correct error handling? → Try/except around execute_activity
□ Logs accessible? → tail -f logs/worker.log
```

See `SKILL.md` for quick reference or specific guides for detailed information.
