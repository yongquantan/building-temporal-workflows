# Testing Strategies: Unit & Integration Testing

Master testing Temporal workflows and activities at all levels: unit tests, integration tests, and end-to-end scenarios.

## Testing Pyramid

```
         ┌─────────────┐
         │  E2E Tests  │  Slow, full environment
         │ (1-2 tests) │
         ├─────────────┤
         │Integration  │  Medium, real Temporal
         │  Tests      │
         │(5-10 tests) │
         ├─────────────┤
         │  Unit Tests │  Fast, isolated
         │(50+ tests)  │
         └─────────────┘
```

## Unit Tests: Activities

Test activities in isolation without Temporal:

```python
import pytest
from activities import execute_task, validate_data

@pytest.mark.asyncio
async def test_execute_task_success():
    """Test successful task execution."""
    result = await execute_task("task-123")
    assert "task-123" in result
    assert "success" in result.lower()

@pytest.mark.asyncio
async def test_execute_task_failure():
    """Test task failure behavior."""
    with pytest.raises(RuntimeError):
        # Activity designed to fail 50% of the time
        # This test might pass or fail randomly
        result = await execute_task("task-456")

@pytest.mark.asyncio
async def test_validate_data_valid():
    """Test validation of valid data."""
    valid_data = {"name": "test", "value": 100}
    result = await validate_data(valid_data)
    assert result["valid"] is True

@pytest.mark.asyncio
async def test_validate_data_invalid():
    """Test validation of invalid data."""
    invalid_data = {"name": "", "value": -1}
    result = await validate_data(invalid_data)
    assert result["valid"] is False
    assert len(result["errors"]) > 0
```

## Unit Tests: Workflows

Test workflows without running Temporal server:

```python
import pytest
from dataclasses import dataclass
from workflows import TaskSchedulerWorkflow
from models import Task

@pytest.mark.asyncio
async def test_workflow_empty_tasks():
    """Test workflow with no tasks."""
    workflow = TaskSchedulerWorkflow()
    result = await workflow.run([])
    assert result == {}

@pytest.mark.asyncio
async def test_workflow_single_task():
    """Test workflow with one task."""
    workflow = TaskSchedulerWorkflow()
    tasks = [Task("A", "Task A", [])]
    result = await workflow.run(tasks)
    
    assert "A" in result
    assert result["A"] is not None

@pytest.mark.asyncio
async def test_workflow_sequential_tasks():
    """Test sequential task execution."""
    workflow = TaskSchedulerWorkflow()
    tasks = [
        Task("A", "First", []),
        Task("B", "Second", ["A"]),
        Task("C", "Third", ["B"]),
    ]
    result = await workflow.run(tasks)
    
    # All tasks completed
    assert len(result) == 3
    assert all(t in result for t in ["A", "B", "C"])

@pytest.mark.asyncio
async def test_workflow_parallel_tasks():
    """Test parallel task execution."""
    workflow = TaskSchedulerWorkflow()
    tasks = [
        Task("A", "First", []),
        Task("B", "First", []),
        Task("C", "First", []),
    ]
    result = await workflow.run(tasks)
    
    assert len(result) == 3

@pytest.mark.asyncio
async def test_workflow_circular_dependency():
    """Test circular dependency detection."""
    workflow = TaskSchedulerWorkflow()
    tasks = [
        Task("A", "First", ["B"]),  # A depends on B
        Task("B", "Second", ["A"]),  # B depends on A (circular!)
    ]
    
    with pytest.raises(RuntimeError, match="Circular dependency"):
        await workflow.run(tasks)
```

## Integration Tests: Full Workflow Execution

Test with real Temporal server running:

```python
import pytest
from temporalio.client import Client
from workflows import TaskSchedulerWorkflow
from models import Task

@pytest.fixture
async def client():
    """Connect to Temporal server."""
    c = await Client.connect("localhost:7233")
    yield c
    await c.aclose()

@pytest.mark.asyncio
async def test_workflow_integration_single_task(client):
    """Test workflow with real Temporal server."""
    tasks = [Task("task-1", "Test Task", [])]
    
    # Submit workflow
    handle = await client.start_workflow(
        TaskSchedulerWorkflow.run,
        args=[tasks],
        id="test-workflow-1",
        task_queue="test-queue",
    )
    
    # Wait for completion
    result = await handle.result(timeout=30)
    
    # Verify result
    assert "task-1" in result
    assert result["task-1"] is not None

@pytest.mark.asyncio
async def test_workflow_integration_with_retries(client):
    """Test workflow with activity retries."""
    tasks = [
        Task("task-1", "Retryable", []),  # 50% failure rate
        Task("task-2", "Retryable", []),  # 50% failure rate
    ]
    
    handle = await client.start_workflow(
        TaskSchedulerWorkflow.run,
        args=[tasks],
        id="test-workflow-retry",
        task_queue="test-queue",
        execution_timeout=300,  # 5 minutes
    )
    
    # Task should eventually succeed via retries
    result = await handle.result(timeout=120)
    assert len(result) == 2

@pytest.mark.asyncio
async def test_workflow_integration_dependency_chain(client):
    """Test complex dependency chain."""
    tasks = [
        Task("A", "First", []),
        Task("B", "Second", ["A"]),
        Task("C", "Third", ["A", "B"]),
        Task("D", "Fourth", ["C"]),
    ]
    
    handle = await client.start_workflow(
        TaskSchedulerWorkflow.run,
        args=[tasks],
        id="test-workflow-chain",
        task_queue="test-queue",
    )
    
    result = await handle.result(timeout=60)
    
    # All tasks completed
    assert len(result) == 4
    for task_id in ["A", "B", "C", "D"]:
        assert task_id in result

@pytest.mark.asyncio
async def test_workflow_integration_parallel_branches(client):
    """Test parallel branches joining."""
    tasks = [
        # Branch A
        Task("A1", "Branch A Step 1", []),
        Task("A2", "Branch A Step 2", ["A1"]),
        # Branch B
        Task("B1", "Branch B Step 1", []),
        Task("B2", "Branch B Step 2", ["B1"]),
        # Join
        Task("Join", "Join branches", ["A2", "B2"]),
    ]
    
    handle = await client.start_workflow(
        TaskSchedulerWorkflow.run,
        args=[tasks],
        id="test-workflow-parallel",
        task_queue="test-queue",
    )
    
    result = await handle.result(timeout=60)
    assert len(result) == 5
```

## Fixture Setup

Common fixtures for testing:

```python
import pytest
from temporalio.client import Client
from temporalio.worker import Worker
from workflows import TaskSchedulerWorkflow
from activities import execute_task, check_status, slow_task

@pytest.fixture(scope="session")
def event_loop():
    """Create event loop for session."""
    import asyncio
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()

@pytest.fixture
async def client():
    """Connect to Temporal server."""
    c = await Client.connect("localhost:7233")
    yield c
    await c.aclose()

@pytest.fixture
async def worker_context(client):
    """Start worker for tests."""
    worker = Worker(
        client,
        task_queue="test-queue",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task, check_status, slow_task],
    )
    
    async with worker:
        yield worker

@pytest.fixture
async def test_client(client, worker_context):
    """Combined fixture with client and worker."""
    return client
```

## Running Tests

### Unit Tests Only (Fast)

```bash
# Run all unit tests
pytest test_workflows.py test_activities.py -v

# Run specific test
pytest test_workflows.py::test_workflow_circular_dependency -v

# Run with coverage
pytest test_workflows.py --cov=workflows --cov=activities
```

### Integration Tests (Requires Server)

```bash
# Start server in one terminal
temporal server start-dev

# Run integration tests in another
pytest test_integration.py -v

# Run specific integration test
pytest test_integration.py::test_workflow_integration_dependency_chain -v
```

### All Tests

```bash
# Run everything
pytest -v

# Run with output
pytest -v -s

# Show timing
pytest -v --durations=10
```

## Pytest Configuration

Create `conftest.py`:

```python
import pytest
import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from workflows import TaskSchedulerWorkflow
from activities import execute_task, check_status, slow_task

def pytest_configure(config):
    """Configure pytest."""
    config.addinivalue_line(
        "markers", "integration: marks tests as integration (need server)"
    )

@pytest.fixture(scope="session")
def event_loop():
    """Create event loop for entire session."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()

@pytest.fixture
async def client():
    """Client fixture for tests."""
    c = await Client.connect("localhost:7233")
    yield c
    await c.aclose()

@pytest.fixture
async def worker(client):
    """Worker fixture for tests."""
    w = Worker(
        client,
        task_queue="test-queue",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task, check_status, slow_task],
    )
    async with w:
        yield w
```

## Test Categories

### Mark tests by type:

```python
# Unit test - fast, no server needed
@pytest.mark.asyncio
def test_workflow_logic():
    ...

# Integration test - needs server
@pytest.mark.integration
@pytest.mark.asyncio
async def test_full_workflow(client, worker):
    ...

# Run only unit tests
pytest -m "not integration" -v

# Run only integration tests
pytest -m integration -v
```

## Key Testing Principles

1. **Test workflow logic** - unit tests without server
2. **Test error paths** - ensure proper error handling
3. **Test edge cases** - empty lists, circular deps, etc.
4. **Integration tests** - verify with real Temporal
5. **Use fixtures** - reuse client and worker setup
6. **Mark by type** - separate unit from integration
7. **Test determinism** - same input → same output

See `SKILL.md` for quick reference or `error-handling.md` for testing timeout/retry scenarios.
