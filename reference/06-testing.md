# Testing: WorkflowEnvironment, Mocking, Time-Skipping

Test workflows correctly using Temporal's testing utilities. The primary tool is `WorkflowEnvironment` — it runs a real Temporal test server so your tests exercise the full workflow machinery (replay, timers, retries).

## Why Not Call `workflow.run()` Directly?

```python
# ❌ WRONG — bypasses Temporal entirely
workflow = MyWorkflow()
result = await workflow.run(input_data)
```

This skips:
- Activity scheduling and execution
- Retry policies
- Timeouts
- Signals and queries
- Determinism checking
- Event history replay

**Always use `WorkflowEnvironment` for workflow tests.**

## WorkflowEnvironment

### Time-Skipping Environment (Recommended)

Automatically skips timers so tests complete instantly:

```python
import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

@pytest.fixture
async def env():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env

@pytest.fixture
async def client(env):
    return env.client

@pytest.mark.asyncio
async def test_workflow_completes(env, client):
    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[MyWorkflow],
        activities=[my_activity],
    ):
        result = await client.execute_workflow(
            MyWorkflow.run,
            args=["input-data"],
            id="test-wf-1",
            task_queue="test-queue",
        )
        assert result == "expected-output"
```

**Platform note:** The time-skipping server is a native binary. On Apple Silicon (ARM), it may need Rosetta. If you see issues, fall back to `start_local()`.

### Local Environment (Full Temporal Server)

Uses a real Temporal server. Slower but most accurate:

```python
@pytest.fixture
async def env():
    async with await WorkflowEnvironment.start_local() as env:
        yield env
```

## Activity Mocking

Mock activities to test workflow logic in isolation:

```python
from unittest.mock import AsyncMock
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

@pytest.mark.asyncio
async def test_workflow_with_mocked_activities(env, client):
    # Create mock activities
    mock_process = AsyncMock(return_value="mock-result")
    mock_process.__name__ = "process_task"
    mock_process.__temporal_activity_definition = process_task.__temporal_activity_definition

    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[MyWorkflow],
        activities=[mock_process],  # Use mock instead of real activity
    ):
        result = await client.execute_workflow(
            MyWorkflow.run,
            args=["test-input"],
            id="test-wf-mock",
            task_queue="test-queue",
        )

    assert result == "mock-result"
    mock_process.assert_called_once_with("test-input")
```

### Simpler Mocking Pattern

Define a mock activity with the same name:

```python
@activity.defn(name="process_task")
async def mock_process_task(data: str) -> str:
    return f"mocked: {data}"

@pytest.mark.asyncio
async def test_with_replacement_activity(env, client):
    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[MyWorkflow],
        activities=[mock_process_task],  # Same name, different implementation
    ):
        result = await client.execute_workflow(
            MyWorkflow.run, args=["input"],
            id="test-wf-2", task_queue="test-queue",
        )
        assert "mocked" in result
```

## Testing Activities in Isolation

Use `ActivityEnvironment` to test activities with Temporal context (e.g., `activity.info()`, heartbeating):

```python
from temporalio.testing import ActivityEnvironment

@pytest.mark.asyncio
async def test_activity_with_heartbeat():
    env = ActivityEnvironment()
    heartbeats = []
    env.on_heartbeat = lambda details: heartbeats.append(details)

    result = await env.run(long_running_activity, "test-data")

    assert result == "expected"
    assert len(heartbeats) > 0  # Verify heartbeats were sent
```

### Testing Activity Retry Behavior

```python
@pytest.mark.asyncio
async def test_activity_reports_attempt():
    env = ActivityEnvironment()
    env.info.attempt = 3  # Simulate third attempt

    result = await env.run(retry_aware_activity, "test-endpoint")
    # Verify behavior changes on retry
```

## Time-Skipping Tests

Test workflows with timers without waiting:

```python
@pytest.mark.asyncio
async def test_workflow_with_timer(env, client):
    """Workflow that sleeps 24 hours completes instantly in time-skipping env."""
    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[DailyCheckWorkflow],
        activities=[check_status],
    ):
        result = await client.execute_workflow(
            DailyCheckWorkflow.run,
            args=["item-1"],
            id="test-timer-wf",
            task_queue="test-queue",
        )
        # This returns immediately despite 24h sleep in workflow
        assert result["status"] == "complete"
```

## Testing Signals

```python
@pytest.mark.asyncio
async def test_signal_workflow(env, client):
    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[ApprovalWorkflow],
        activities=[notify_approver, execute_request],
    ):
        handle = await client.start_workflow(
            ApprovalWorkflow.run,
            args=["request-1"],
            id="test-signal-wf",
            task_queue="test-queue",
        )

        # Send signal
        await handle.signal(ApprovalWorkflow.approve, "Approved by test")

        # Get result
        result = await handle.result()
        assert result["status"] == "approved"
```

## Testing Queries

```python
@pytest.mark.asyncio
async def test_query_workflow(env, client):
    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[BatchWorkflow],
        activities=[process_item],
    ):
        handle = await client.start_workflow(
            BatchWorkflow.run,
            args=[["a", "b", "c"]],
            id="test-query-wf",
            task_queue="test-queue",
        )

        # Wait for completion
        result = await handle.result()

        # Query final state
        progress = await handle.query(BatchWorkflow.progress)
        assert progress["processed"] == 3
```

## Testing Updates

```python
@pytest.mark.asyncio
async def test_update_workflow(env, client):
    async with Worker(
        client,
        task_queue="test-queue",
        workflows=[CartWorkflow],
        activities=[process_checkout],
    ):
        handle = await client.start_workflow(
            CartWorkflow.run,
            args=["cart-1"],
            id="test-update-wf",
            task_queue="test-queue",
        )

        # Send update and get result
        update_result = await handle.execute_update(
            CartWorkflow.add_item, args=["SKU-001", 2],
        )
        assert update_result["quantity"] == 2

        # Signal checkout to complete workflow
        await handle.signal(CartWorkflow.checkout)
        result = await handle.result()
        assert "SKU-001" in result["items"]
```

## Integration Tests

Mark tests that need a running Temporal server:

```python
@pytest.mark.integration
@pytest.mark.asyncio
async def test_full_pipeline():
    client = await Client.connect("localhost:7233")

    async with Worker(
        client,
        task_queue="integration-queue",
        workflows=[ETLWorkflow],
        activities=[extract, transform, load],
    ):
        result = await client.execute_workflow(
            ETLWorkflow.run,
            args=["s3://test-data"],
            id="integration-test-1",
            task_queue="integration-queue",
        )
        assert result["load"] == "complete"
```

```ini
# pytest.ini or pyproject.toml
[tool.pytest.ini_options]
markers = [
    "integration: tests requiring real Temporal server",
]
asyncio_mode = "auto"
```

```bash
# Unit tests only (fast)
pytest -m "not integration" -v

# Integration tests only
pytest -m integration -v

# All tests
pytest -v
```

## Test Fixtures Template

```python
# conftest.py
import pytest
from temporalio.testing import WorkflowEnvironment

@pytest.fixture(scope="session")
async def env():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env

@pytest.fixture
async def client(env):
    return env.client
```

## Key Takeaways

1. **Always use `WorkflowEnvironment`** — never call `workflow.run()` directly
2. **Time-skipping environment** is the default choice — fast, exercises full machinery
3. **Mock activities by name** — register a mock with `@activity.defn(name="...")`
4. **`ActivityEnvironment`** for isolated activity tests with heartbeat support
5. **Test signals, queries, and updates** via workflow handles
6. **Mark integration tests** with `@pytest.mark.integration` to separate from unit tests
