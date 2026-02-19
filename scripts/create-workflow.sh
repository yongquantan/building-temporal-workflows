#!/bin/bash

# Create Workflow Project Scaffold
#
# Usage:
#   bash create-workflow.sh my-workflow
#   cd my-workflow
#   python -m venv .venv && source .venv/bin/activate
#   pip install -r requirements.txt
#   temporal server start-dev  # Terminal 1
#   python worker.py           # Terminal 2
#   python starter.py          # Terminal 3

set -e

if [ $# -lt 1 ]; then
    echo "Usage: $0 <workflow-name>"
    echo ""
    echo "Example:"
    echo "  $0 my-workflow"
    echo "  cd my-workflow"
    echo "  python -m venv .venv && source .venv/bin/activate"
    echo "  pip install -r requirements.txt"
    echo "  python worker.py"
    exit 1
fi

WORKFLOW_NAME="$1"
PROJECT_DIR="$WORKFLOW_NAME"

if [ -d "$PROJECT_DIR" ]; then
    echo "Error: Directory '$PROJECT_DIR' already exists"
    exit 1
fi

echo "Creating workflow project: $WORKFLOW_NAME"
mkdir -p "$PROJECT_DIR/tests"
cd "$PROJECT_DIR"

# ============================================================================
# models.py
# ============================================================================

cat > models.py << 'EOF'
"""Data models for workflows. Use dataclasses (not Pydantic) for sandbox compatibility."""

from dataclasses import dataclass, field


@dataclass
class Task:
    task_id: str
    name: str
    dependencies: list[str] = field(default_factory=list)
EOF

echo "  models.py"

# ============================================================================
# activities.py
# ============================================================================

cat > activities.py << 'EOF'
"""Activities — perform actual work (API calls, DB, external systems)."""

import asyncio
import logging
from temporalio import activity

logger = logging.getLogger(__name__)


@activity.defn
async def execute_task(task_id: str) -> str:
    logger.info(f"Executing task: {task_id}")
    await asyncio.sleep(0.5)  # Replace with real work
    return f"Task {task_id} completed"


@activity.defn
async def check_status(task_id: str) -> str:
    logger.info(f"Checking status: {task_id}")
    return f"Task {task_id} status: ok"
EOF

echo "  activities.py"

# ============================================================================
# workflows.py
# ============================================================================

cat > workflows.py << 'EOF'
"""Workflows — orchestration logic. Must be deterministic."""

import logging
from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

# Import activities for type-safe execute_activity references
with workflow.unsafe.imports_passed_through():
    from activities import execute_task

logger = logging.getLogger(__name__)


@workflow.defn
class TaskSchedulerWorkflow:
    """Execute tasks respecting dependency order."""

    @workflow.run
    async def run(self, tasks: list[dict]) -> dict[str, str]:
        results: dict[str, str] = {}
        completed: set[str] = set()
        retry_policy = RetryPolicy(
            maximum_attempts=3,
            initial_interval=timedelta(seconds=1),
            backoff_coefficient=2.0,
        )

        while len(completed) < len(tasks):
            ready = [
                t for t in tasks
                if t["task_id"] not in completed
                and all(d in completed for d in t.get("dependencies", []))
            ]

            if not ready:
                remaining = [t["task_id"] for t in tasks if t["task_id"] not in completed]
                raise RuntimeError(f"Circular dependency detected: {remaining}")

            for task in ready:
                try:
                    result = await workflow.execute_activity(
                        execute_task,
                        args=[task["task_id"]],
                        schedule_to_close_timeout=timedelta(seconds=30),
                        retry_policy=retry_policy,
                    )
                    results[task["task_id"]] = result
                except ActivityError as e:
                    results[task["task_id"]] = f"FAILED: {e}"
                completed.add(task["task_id"])

        return results
EOF

echo "  workflows.py"

# ============================================================================
# worker.py
# ============================================================================

cat > worker.py << 'EOF'
"""Temporal worker — registers workflows and activities, polls for work."""

import asyncio
import logging
import signal
from temporalio.client import Client
from temporalio.worker import Worker

from workflows import TaskSchedulerWorkflow
from activities import execute_task, check_status

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


async def main():
    client = await Client.connect("localhost:7233")
    shutdown_event = asyncio.Event()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown_event.set)

    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task, check_status],
    ):
        logger.info("Worker running — polling my-queue. Ctrl+C to stop.")
        await shutdown_event.wait()

    logger.info("Worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
EOF

echo "  worker.py"

# ============================================================================
# starter.py
# ============================================================================

cat > starter.py << 'EOF'
"""Submit a test workflow."""

import asyncio
import uuid
from temporalio.client import Client

from workflows import TaskSchedulerWorkflow


async def main():
    client = await Client.connect("localhost:7233")

    tasks = [
        {"task_id": "task-1", "name": "First", "dependencies": []},
        {"task_id": "task-2", "name": "Second", "dependencies": ["task-1"]},
        {"task_id": "task-3", "name": "Third", "dependencies": ["task-1", "task-2"]},
    ]

    workflow_id = f"scheduler-{uuid.uuid4().hex[:8]}"
    print(f"Submitting workflow: {workflow_id}")

    result = await client.execute_workflow(
        TaskSchedulerWorkflow.run,
        tasks,
        id=workflow_id,
        task_queue="my-queue",
    )

    print("\nResults:")
    for task_id, value in result.items():
        print(f"  {task_id}: {value}")


if __name__ == "__main__":
    asyncio.run(main())
EOF

echo "  starter.py"

# ============================================================================
# requirements.txt
# ============================================================================

cat > requirements.txt << 'EOF'
temporalio>=1.23.0
pytest>=8.0
pytest-asyncio>=0.24.0
EOF

echo "  requirements.txt"

# ============================================================================
# tests/conftest.py
# ============================================================================

cat > tests/__init__.py << 'EOF'
EOF

cat > tests/conftest.py << 'EOF'
"""Shared test fixtures."""

import pytest
from temporalio.testing import WorkflowEnvironment


@pytest.fixture(scope="session")
async def env():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env


@pytest.fixture
async def client(env):
    return env.client
EOF

echo "  tests/conftest.py"

# ============================================================================
# tests/test_workflows.py
# ============================================================================

cat > tests/test_workflows.py << 'EOF'
"""Workflow tests using WorkflowEnvironment."""

import pytest
from temporalio.worker import Worker

from workflows import TaskSchedulerWorkflow
from activities import execute_task


@pytest.mark.asyncio
async def test_single_task(client):
    async with Worker(
        client, task_queue="test-q",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task],
    ):
        result = await client.execute_workflow(
            TaskSchedulerWorkflow.run,
            [{"task_id": "A", "name": "First", "dependencies": []}],
            id="test-single",
            task_queue="test-q",
        )
    assert "A" in result
    assert "completed" in result["A"].lower()


@pytest.mark.asyncio
async def test_sequential_dependencies(client):
    async with Worker(
        client, task_queue="test-q",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task],
    ):
        tasks = [
            {"task_id": "A", "name": "First", "dependencies": []},
            {"task_id": "B", "name": "Second", "dependencies": ["A"]},
            {"task_id": "C", "name": "Third", "dependencies": ["B"]},
        ]
        result = await client.execute_workflow(
            TaskSchedulerWorkflow.run, tasks,
            id="test-seq", task_queue="test-q",
        )
    assert len(result) == 3
    assert all(k in result for k in ["A", "B", "C"])


@pytest.mark.asyncio
async def test_circular_dependency(client):
    async with Worker(
        client, task_queue="test-q",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task],
    ):
        tasks = [
            {"task_id": "A", "name": "First", "dependencies": ["B"]},
            {"task_id": "B", "name": "Second", "dependencies": ["A"]},
        ]
        with pytest.raises(Exception, match="Circular"):
            await client.execute_workflow(
                TaskSchedulerWorkflow.run, tasks,
                id="test-circular", task_queue="test-q",
            )
EOF

echo "  tests/test_workflows.py"

# ============================================================================
# tests/test_activities.py
# ============================================================================

cat > tests/test_activities.py << 'EOF'
"""Activity tests using ActivityEnvironment."""

import pytest
from temporalio.testing import ActivityEnvironment

from activities import execute_task, check_status


@pytest.mark.asyncio
async def test_execute_task():
    env = ActivityEnvironment()
    result = await env.run(execute_task, "test-1")
    assert "test-1" in result
    assert "completed" in result.lower()


@pytest.mark.asyncio
async def test_check_status():
    env = ActivityEnvironment()
    result = await env.run(check_status, "test-1")
    assert "test-1" in result
    assert "ok" in result.lower()
EOF

echo "  tests/test_activities.py"

# ============================================================================
# .gitignore
# ============================================================================

cat > .gitignore << 'EOF'
__pycache__/
*.py[cod]
.venv/
venv/
.pytest_cache/
.coverage
htmlcov/
*.egg-info/
.DS_Store
.env
EOF

echo "  .gitignore"

# ============================================================================
# pyproject.toml
# ============================================================================

cat > pyproject.toml << 'EOF'
[tool.pytest.ini_options]
asyncio_mode = "auto"
markers = [
    "integration: tests requiring real Temporal server",
]
EOF

echo "  pyproject.toml"

# ============================================================================
# Summary
# ============================================================================

echo ""
echo "Project created: $WORKFLOW_NAME/"
echo ""
echo "Next steps:"
echo "  cd $WORKFLOW_NAME"
echo "  python -m venv .venv && source .venv/bin/activate"
echo "  pip install -r requirements.txt"
echo "  temporal server start-dev    # Terminal 1"
echo "  python worker.py             # Terminal 2"
echo "  python starter.py            # Terminal 3"
echo ""
echo "Run tests:"
echo "  pytest -v"
echo ""
echo "Web UI: http://localhost:8233"
