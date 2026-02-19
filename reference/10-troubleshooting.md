# Troubleshooting: Common Issues & Solutions

Diagnose and fix common Temporal workflow problems quickly.

## Quick Diagnostic Checklist

```
□ Temporal server running?         → temporal server start-dev
□ Worker running?                  → python worker.py
□ Task queue names match?          → Worker queue == starter queue
□ All activities registered?       → activities=[...] in Worker()
□ All workflows registered?        → workflows=[...] in Worker()
□ Deterministic workflow?          → No random/datetime.now/uuid4
□ Timeout sufficient?              → schedule_to_close_timeout=...
□ No circular dependencies?        → Check task.dependencies graph
□ Error handling present?          → try/except around execute_activity
□ Logs accessible?                 → Check worker stdout/stderr
```

## Connection Issues

### "Connection refused"

```
ConnectionError: [Errno 111] Connection refused
```

**Causes:** Temporal server not running, wrong host/port, network issue.

```bash
# Start server
temporal server start-dev

# Verify it's running
curl http://localhost:8233/api/namespaces

# Check port
lsof -i :7233
```

## Workflow Issues

### Workflow not found

```
Workflow not found: MyWorkflow
```

Worker doesn't have the workflow registered, or task queue doesn't match.

```python
# Verify registration
async with Worker(
    client,
    task_queue="my-queue",         # Must match starter
    workflows=[MyWorkflow],        # Must include your workflow
    activities=[my_activity],
): ...

# Verify starter matches
await client.start_workflow(
    MyWorkflow.run,
    task_queue="my-queue",         # Must match worker
    ...
)
```

### Workflow determinism error

```
NonDeterministicWorkflowError: Workflow not deterministic
```

Workflow code behaves differently on replay.

```python
# ❌ Non-deterministic
if random.random() > 0.5: ...
now = datetime.now()
id = uuid.uuid4()

# ✅ Deterministic alternatives
if workflow.random().random() > 0.5: ...
now = workflow.now()
id = workflow.uuid4()
```

If this happens after a deployment, you likely changed workflow code without using `workflow.patched()`. See `07-versioning.md`.

### Workflow stuck / not progressing

- Worker not running or crashed
- Task queue name mismatch
- Infinite loop in workflow logic
- Deadlock from waiting on something that can't complete

```bash
# Check worker
ps aux | grep worker.py

# Inspect workflow in Temporal UI
open http://localhost:8233

# Use CLI
temporal workflow describe --workflow-id=my-workflow-123
temporal workflow show --workflow-id=my-workflow-123
```

### Circular dependency detected

```
RuntimeError: Circular dependency detected
```

Task A depends on B, B depends on A (directly or transitively). Validate your dependency graph before passing it to the workflow.

## Activity Issues

### Activity timed out

```
ActivityError: Activity failed: Schedule to close timeout
```

Activity takes longer than its timeout, or worker is overloaded.

```python
# Increase timeout
result = await workflow.execute_activity(
    slow_activity, args=[...],
    schedule_to_close_timeout=timedelta(minutes=10),  # Was 30s
)

# Or split into smaller activities
# Or add heartbeating for long activities (see 08-worker-production.md)
```

### Activity not found

```
Activity not found: my_activity
```

Activity not registered in worker or wrong import path.

```python
from activities import my_activity  # Check import

async with Worker(
    client,
    task_queue="my-queue",
    activities=[my_activity],  # Must be listed
): ...
```

### Retries exhausted

```
ActivityError: Activity failed after 3 attempts
```

Activity permanently failing. Check activity logs for root cause. Consider:
- Is the error transient? If not, add it to `non_retryable_error_types`
- Is the timeout too short?
- Is the external service down?

## Signal & Query Issues

### Signal not received

- Workflow already completed — signals only work on running workflows
- Wrong workflow ID — double-check `client.get_workflow_handle(workflow_id)`
- Signal handler not registered — missing `@workflow.signal` decorator

```python
# Check workflow status before signaling
handle = client.get_workflow_handle("my-workflow-id")
desc = await handle.describe()
print(desc.status)  # Should be RUNNING
```

### Query returns stale data

Queries reflect the workflow's current state as of the last workflow task completion. If the workflow is waiting on a timer or activity, the state won't update until the next event.

## Child Workflow Issues

### Child workflow not found

The child workflow class must be registered in the worker, just like top-level workflows.

```python
async with Worker(
    client,
    task_queue="my-queue",
    workflows=[ParentWorkflow, ChildWorkflow],  # Both registered
    activities=[...],
): ...
```

### Parent-child cancellation

By default, cancelling a parent cancels its children. If you want children to outlive the parent, set `parent_close_policy`:

```python
from temporalio.workflow import ParentClosePolicy

await workflow.execute_child_workflow(
    ChildWorkflow.run, args=[...],
    parent_close_policy=ParentClosePolicy.ABANDON,
)
```

## Continue-As-New Issues

### State lost after continue-as-new

Only data explicitly passed to `workflow.continue_as_new()` survives. Local variables, signal handlers, and query state are reset.

```python
# ✅ Pass all needed state
workflow.continue_as_new(args=[updated_state])
```

### Infinite continue-as-new loop

Ensure there's a termination condition:

```python
if state.iteration >= MAX_ITERATIONS:
    return final_result
workflow.continue_as_new(args=[state])
```

## Versioning Issues

### Non-determinism after deployment

You changed workflow code that affects running workflows. Use `workflow.patched()`:

```python
if workflow.patched("add-validation-step"):
    await workflow.execute_activity(validate, ...)
await workflow.execute_activity(process, ...)
```

See `07-versioning.md` for the full patching lifecycle.

## Testing Issues

### Tests hang / timeout

- Workflow waiting for activity that never completes (mock not set up)
- Circular dependency in test data
- Using real Temporal server but worker not started

```python
# Time-skipping environment handles timers automatically
async with await WorkflowEnvironment.start_time_skipping() as env:
    ...
```

### Import errors in tests

```
ImportError: cannot import name 'my_activity'
```

Check import paths and ensure `PYTHONPATH` includes your project root:

```bash
PYTHONPATH=. pytest -v
```

## Performance Issues

### Slow workflow execution

```python
# ❌ Sequential when parallel is possible
await workflow.execute_activity(A, ...)
await workflow.execute_activity(B, ...)
await workflow.execute_activity(C, ...)

# ✅ Parallel
await asyncio.gather(
    workflow.execute_activity(A, ...),
    workflow.execute_activity(B, ...),
    workflow.execute_activity(C, ...),
)
```

### History growing too large

Workflows with >10K events get slow, >50K events may hit limits. Use `workflow.continue_as_new()` for long-running workflows. See `04-continue-as-new.md`.

### Worker memory issues

- Reduce `max_concurrent_activity_executions`
- Process data in batches instead of loading everything at once
- Monitor with `psutil.Process().memory_info()`

## Temporal CLI Commands

```bash
# List workflows
temporal workflow list

# Describe a specific workflow
temporal workflow describe --workflow-id=my-workflow-123

# Show event history
temporal workflow show --workflow-id=my-workflow-123

# Signal a workflow
temporal workflow signal --workflow-id=my-workflow-123 --name=my_signal --input='{"key":"value"}'

# Query a workflow
temporal workflow query --workflow-id=my-workflow-123 --name=my_query

# Cancel a workflow
temporal workflow cancel --workflow-id=my-workflow-123
```
