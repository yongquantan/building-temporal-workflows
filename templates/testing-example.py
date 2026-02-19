"""
Testing Example — WorkflowEnvironment tests with time-skipping and mocking.

Demonstrates:
    - WorkflowEnvironment.start_time_skipping()
    - Activity mocking via replacement
    - ActivityEnvironment for isolated activity tests
    - Signal testing
    - Query testing

Run:
    pip install temporalio pytest pytest-asyncio
    pytest testing-example.py -v
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

import pytest
from temporalio import workflow, activity
from temporalio.client import Client
from temporalio.common import RetryPolicy
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker


# ---------------------------------------------------------------------------
# Application code (normally in separate modules)
# ---------------------------------------------------------------------------

@dataclass
class TaskInput:
    task_id: str
    data: str


@activity.defn
async def process_task(task_id: str, data: str) -> str:
    """Real activity — calls external service."""
    # In production this would call an API, DB, etc.
    return f"processed:{task_id}:{data}"


@activity.defn
async def slow_activity(seconds: int) -> str:
    """Activity with a long timer."""
    await asyncio.sleep(seconds)
    return f"done after {seconds}s"


@activity.defn
async def heartbeating_activity(item_count: int) -> str:
    """Activity that heartbeats progress."""
    for i in range(item_count):
        activity.heartbeat(f"item {i+1}/{item_count}")
    return f"processed {item_count} items"


@workflow.defn
class SimpleWorkflow:
    @workflow.run
    async def run(self, task: TaskInput) -> str:
        return await workflow.execute_activity(
            process_task,
            args=[task.task_id, task.data],
            schedule_to_close_timeout=timedelta(seconds=30),
        )


@workflow.defn
class TimerWorkflow:
    @workflow.run
    async def run(self, delay_seconds: int) -> str:
        await asyncio.sleep(delay_seconds)  # Temporal timer
        return await workflow.execute_activity(
            process_task,
            args=["after-timer", "data"],
            schedule_to_close_timeout=timedelta(seconds=30),
        )


@workflow.defn
class SignalQueryWorkflow:
    def __init__(self):
        self._items: list[str] = []
        self._done = False

    @workflow.signal
    async def add_item(self, item: str) -> None:
        self._items.append(item)

    @workflow.signal
    async def complete(self) -> None:
        self._done = True

    @workflow.query
    def items(self) -> list[str]:
        return list(self._items)

    @workflow.run
    async def run(self) -> list[str]:
        await workflow.wait_condition(lambda: self._done)
        return self._items


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
async def env():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env


@pytest.fixture
async def client(env):
    return env.client


# ---------------------------------------------------------------------------
# Test 1: Basic workflow execution
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_simple_workflow(client):
    async with Worker(
        client,
        task_queue="test-q",
        workflows=[SimpleWorkflow],
        activities=[process_task],
    ):
        result = await client.execute_workflow(
            SimpleWorkflow.run,
            TaskInput("t1", "hello"),
            id="test-simple-1",
            task_queue="test-q",
        )
    assert result == "processed:t1:hello"


# ---------------------------------------------------------------------------
# Test 2: Activity mocking
# ---------------------------------------------------------------------------

@activity.defn(name="process_task")
async def mock_process_task(task_id: str, data: str) -> str:
    """Mock: returns predictable result without external calls."""
    return f"MOCKED:{task_id}"


@pytest.mark.asyncio
async def test_workflow_with_mocked_activity(client):
    async with Worker(
        client,
        task_queue="test-q",
        workflows=[SimpleWorkflow],
        activities=[mock_process_task],  # Mock instead of real
    ):
        result = await client.execute_workflow(
            SimpleWorkflow.run,
            TaskInput("t2", "data"),
            id="test-mock-1",
            task_queue="test-q",
        )
    assert result == "MOCKED:t2"


# ---------------------------------------------------------------------------
# Test 3: Time-skipping (24h timer completes instantly)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_timer_workflow_skips_time(client):
    async with Worker(
        client,
        task_queue="test-q",
        workflows=[TimerWorkflow],
        activities=[process_task],
    ):
        result = await client.execute_workflow(
            TimerWorkflow.run,
            86400,  # 24 hours
            id="test-timer-1",
            task_queue="test-q",
        )
    assert result == "processed:after-timer:data"


# ---------------------------------------------------------------------------
# Test 4: Signals and queries
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_signal_and_query(client):
    async with Worker(
        client,
        task_queue="test-q",
        workflows=[SignalQueryWorkflow],
        activities=[],
    ):
        handle = await client.start_workflow(
            SignalQueryWorkflow.run,
            id="test-signal-1",
            task_queue="test-q",
        )

        # Send signals
        await handle.signal(SignalQueryWorkflow.add_item, "item-a")
        await handle.signal(SignalQueryWorkflow.add_item, "item-b")

        # Query state
        items = await handle.query(SignalQueryWorkflow.items)
        assert "item-a" in items
        assert "item-b" in items

        # Complete workflow
        await handle.signal(SignalQueryWorkflow.complete)
        result = await handle.result()
        assert result == ["item-a", "item-b"]


# ---------------------------------------------------------------------------
# Test 5: ActivityEnvironment (isolated activity test)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_heartbeating_activity():
    env = ActivityEnvironment()
    heartbeats = []
    env.on_heartbeat = lambda details: heartbeats.append(details)

    result = await env.run(heartbeating_activity, 5)

    assert result == "processed 5 items"
    assert len(heartbeats) == 5
    assert heartbeats[-1] == "item 5/5"
