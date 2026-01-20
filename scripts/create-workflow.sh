#!/bin/bash

# Create Workflow Project Scaffold
# 
# Usage:
#   bash create-workflow.sh my-workflow
#   cd my-workflow
#   python -m venv venv
#   source venv/bin/activate
#   pip install -r requirements.txt
#   temporal server start-dev  # In one terminal
#   python worker.py            # In another
#   python starter.py           # To test

set -e

# Check arguments
if [ $# -lt 1 ]; then
    echo "Usage: $0 <workflow-name>"
    echo ""
    echo "Example:"
    echo "  $0 my-workflow"
    echo "  cd my-workflow"
    echo "  python -m venv venv"
    echo "  source venv/bin/activate"
    echo "  pip install -r requirements.txt"
    echo "  python worker.py"
    exit 1
fi

WORKFLOW_NAME="$1"
PROJECT_DIR="$WORKFLOW_NAME"

# Create project directory
if [ -d "$PROJECT_DIR" ]; then
    echo "Error: Directory '$PROJECT_DIR' already exists"
    exit 1
fi

echo "Creating workflow project: $WORKFLOW_NAME"
mkdir -p "$PROJECT_DIR"
mkdir -p "$PROJECT_DIR/tests"

cd "$PROJECT_DIR"

# ============================================================================
# Create models.py
# ============================================================================

cat > models.py << 'EOF'
"""Data models for your workflow."""

from dataclasses import dataclass
from typing import List


@dataclass
class Task:
    """Task to be executed in workflow."""
    task_id: str
    name: str
    dependencies: List[str] = None
    
    def __post_init__(self):
        if self.dependencies is None:
            self.dependencies = []
EOF

echo "✓ Created models.py"

# ============================================================================
# Create activities.py
# ============================================================================

cat > activities.py << 'EOF'
"""Activities for your workflow."""

import asyncio
import logging
from temporalio import activity

logger = logging.getLogger(__name__)


@activity.defn
async def execute_task(task_id: str) -> str:
    """
    Execute a task.
    
    Args:
        task_id: The ID of the task to execute
    
    Returns:
        Result string
    """
    logger.info(f"Executing task: {task_id}")
    
    # Simulate work
    await asyncio.sleep(0.5)
    
    return f"Task {task_id} completed"


@activity.defn
async def check_status(task_id: str) -> str:
    """Check the status of a task."""
    logger.info(f"Checking status of task: {task_id}")
    await asyncio.sleep(0.1)
    return f"Task {task_id} status: completed"
EOF

echo "✓ Created activities.py"

# ============================================================================
# Create workflows.py
# ============================================================================

cat > workflows.py << 'EOF'
"""Workflows for your application."""

import logging
from datetime import timedelta
from typing import List, Dict

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

from models import Task
from activities import execute_task, check_status

logger = logging.getLogger(__name__)


@workflow.defn
class TaskSchedulerWorkflow:
    """
    Execute tasks respecting their dependencies.
    
    Tasks are executed in dependency order:
    - Tasks with no dependencies execute first
    - Tasks only execute after their dependencies complete
    - Parallel execution when dependencies allow
    """
    
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        """
        Execute tasks in dependency order.
        
        Args:
            tasks: List of Task objects to execute
        
        Returns:
            Dictionary mapping task_id to execution result
        """
        results = {}
        completed = set()
        retry_policy = RetryPolicy(
            maximum_attempts=3,
            initial_interval=timedelta(seconds=1),
            backoff_coefficient=2.0,
            maximum_interval=timedelta(seconds=60),
        )
        
        # Continue until all tasks are done
        while len(completed) < len(tasks):
            # Find tasks ready to execute
            ready_tasks = []
            for task in tasks:
                if task.task_id not in completed:
                    # Check if dependencies are satisfied
                    deps_satisfied = all(
                        dep_id in completed
                        for dep_id in task.dependencies
                    )
                    if deps_satisfied:
                        ready_tasks.append(task)
            
            # Detect circular dependencies
            if not ready_tasks and len(completed) < len(tasks):
                remaining = [
                    t.task_id for t in tasks
                    if t.task_id not in completed
                ]
                raise RuntimeError(
                    f"Circular dependency detected. Remaining: {remaining}"
                )
            
            # Execute ready tasks
            for task in ready_tasks:
                try:
                    result = await workflow.execute_activity(
                        execute_task,
                        args=[task.task_id],
                        schedule_to_close_timeout=timedelta(seconds=30),
                        retry_policy=retry_policy,
                    )
                    results[task.task_id] = result
                    completed.add(task.task_id)
                except ActivityError as e:
                    logger.error(f"Task {task.task_id} failed: {e}")
                    results[task.task_id] = f"FAILED: {e}"
                    completed.add(task.task_id)
        
        return results
EOF

echo "✓ Created workflows.py"

# ============================================================================
# Create worker.py
# ============================================================================

cat > worker.py << 'EOF'
"""Temporal worker setup."""

import asyncio
import logging
import signal
from temporalio.client import Client
from temporalio.worker import Worker

from workflows import TaskSchedulerWorkflow
from activities import execute_task, check_status

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def main():
    """Start the Temporal worker."""
    
    # Connect to Temporal server
    logger.info("Connecting to Temporal server at localhost:7233")
    client = await Client.connect("localhost:7233")
    
    # Create worker with workflows and activities
    async with Worker(
        client,
        task_queue="my-queue",
        workflows=[TaskSchedulerWorkflow],
        activities=[execute_task, check_status],
    ) as worker:
        logger.info("Worker started and polling task queue: my-queue")
        logger.info("Press Ctrl+C to stop")
        
        # Worker runs until interrupted
        try:
            while True:
                await asyncio.sleep(1)
        except KeyboardInterrupt:
            logger.info("Worker stopping...")


if __name__ == "__main__":
    asyncio.run(main())
EOF

echo "✓ Created worker.py"

# ============================================================================
# Create starter.py
# ============================================================================

cat > starter.py << 'EOF'
"""Submit workflows for testing."""

import asyncio
import uuid
from temporalio.client import Client

from models import Task
from workflows import TaskSchedulerWorkflow


async def main():
    """Submit test workflows."""
    
    # Connect to Temporal server
    client = await Client.connect("localhost:7233")
    
    # Create test tasks with dependencies
    tasks = [
        Task("task-1", "First task", []),
        Task("task-2", "Second task", ["task-1"]),
        Task("task-3", "Third task", ["task-1", "task-2"]),
    ]
    
    # Submit workflow
    workflow_id = f"task-scheduler-{uuid.uuid4()}"
    print(f"Submitting workflow: {workflow_id}")
    
    handle = await client.start_workflow(
        TaskSchedulerWorkflow.run,
        args=[tasks],
        id=workflow_id,
        task_queue="my-queue",
    )
    
    # Wait for completion
    print("Waiting for workflow to complete...")
    result = await handle.result()
    
    print("\nWorkflow Results:")
    for task_id, result_value in result.items():
        print(f"  {task_id}: {result_value}")


if __name__ == "__main__":
    asyncio.run(main())
EOF

echo "✓ Created starter.py"

# ============================================================================
# Create requirements.txt
# ============================================================================

cat > requirements.txt << 'EOF'
# Temporal SDK
temporalio==1.18.2

# Testing
pytest==7.4.3
pytest-asyncio==0.21.1

# Utilities
python-dateutil==2.9.0
EOF

echo "✓ Created requirements.txt"

# ============================================================================
# Create tests/__init__.py
# ============================================================================

cat > tests/__init__.py << 'EOF'
"""Tests for your workflow."""
EOF

echo "✓ Created tests/__init__.py"

# ============================================================================
# Create tests/test_workflows.py
# ============================================================================

cat > tests/test_workflows.py << 'EOF'
"""Unit tests for workflows."""

import pytest
from models import Task
from workflows import TaskSchedulerWorkflow


@pytest.mark.asyncio
async def test_workflow_single_task():
    """Test workflow with single task."""
    workflow = TaskSchedulerWorkflow()
    tasks = [Task("task-1", "Test", [])]
    
    result = await workflow.run(tasks)
    
    assert "task-1" in result
    assert "completed" in result["task-1"].lower()


@pytest.mark.asyncio
async def test_workflow_sequential_tasks():
    """Test sequential execution."""
    workflow = TaskSchedulerWorkflow()
    tasks = [
        Task("A", "First", []),
        Task("B", "Second", ["A"]),
        Task("C", "Third", ["B"]),
    ]
    
    result = await workflow.run(tasks)
    
    assert len(result) == 3
    assert all(t in result for t in ["A", "B", "C"])


@pytest.mark.asyncio
async def test_workflow_circular_dependency():
    """Test circular dependency detection."""
    workflow = TaskSchedulerWorkflow()
    tasks = [
        Task("A", "First", ["B"]),
        Task("B", "Second", ["A"]),
    ]
    
    with pytest.raises(RuntimeError, match="Circular"):
        await workflow.run(tasks)
EOF

echo "✓ Created tests/test_workflows.py"

# ============================================================================
# Create tests/test_activities.py
# ============================================================================

cat > tests/test_activities.py << 'EOF'
"""Unit tests for activities."""

import pytest
from activities import execute_task, check_status


@pytest.mark.asyncio
async def test_execute_task():
    """Test task execution."""
    result = await execute_task("test-task")
    assert "test-task" in result
    assert "completed" in result.lower()


@pytest.mark.asyncio
async def test_check_status():
    """Test status checking."""
    result = await check_status("test-task")
    assert "test-task" in result
    assert "status" in result.lower()
EOF

echo "✓ Created tests/test_activities.py"

# ============================================================================
# Create .gitignore
# ============================================================================

cat > .gitignore << 'EOF'
# Python
__pycache__/
*.py[cod]
*$py.class
*.so
.Python
build/
develop-eggs/
dist/
downloads/
eggs/
.eggs/
lib/
lib64/
parts/
sdist/
var/
wheels/
*.egg-info/
.installed.cfg
*.egg

# Virtual environment
venv/
ENV/
env/

# IDE
.vscode/
.idea/
*.swp
*.swo

# Temporal
logs/
.temporal/

# Testing
.pytest_cache/
.coverage
htmlcov/

# System
.DS_Store
EOF

echo "✓ Created .gitignore"

# ============================================================================
# Create README.md
# ============================================================================

cat > README.md << 'EOF'
# Temporal Workflow Project

Generated project scaffold for Temporal workflows.

## Quick Start

### 1. Setup Virtual Environment

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Start Temporal Server

In one terminal:

```bash
temporal server start-dev
```

### 3. Start Worker

In another terminal:

```bash
source venv/bin/activate
python worker.py
```

### 4. Submit a Workflow

In a third terminal:

```bash
source venv/bin/activate
python starter.py
```

## Project Structure

- `models.py` - Data models (Task)
- `activities.py` - Work units (execute_task, check_status)
- `workflows.py` - Orchestration logic (TaskSchedulerWorkflow)
- `worker.py` - Worker setup and registration
- `starter.py` - Submit workflows for testing
- `tests/` - Unit tests

## Running Tests

```bash
# Run all tests
pytest -v

# Run specific test
pytest tests/test_workflows.py::test_workflow_single_task -v
```

## Monitoring

Open http://localhost:8233 in your browser to see the Temporal Web UI.

## Next Steps

1. Modify `activities.py` with your work
2. Update `workflows.py` with your orchestration logic
3. Add tests in `tests/`
4. Deploy worker to production

See reference docs for:
- Workflow patterns
- Activity patterns
- Error handling
- Testing strategies
EOF

echo "✓ Created README.md"

# ============================================================================
# Create conftest.py for pytest
# ============================================================================

cat > conftest.py << 'EOF'
"""Pytest configuration."""

import pytest
import asyncio


@pytest.fixture(scope="session")
def event_loop():
    """Create event loop for session."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()
EOF

echo "✓ Created conftest.py"

# ============================================================================
# Make worker.py executable
# ============================================================================

chmod +x worker.py starter.py 2>/dev/null || true

# ============================================================================
# Summary
# ============================================================================

echo ""
echo "✅ Workflow project created successfully!"
echo ""
echo "Next steps:"
echo "  1. cd $WORKFLOW_NAME"
echo "  2. python -m venv venv"
echo "  3. source venv/bin/activate"
echo "  4. pip install -r requirements.txt"
echo "  5. temporal server start-dev  (in one terminal)"
echo "  6. python worker.py            (in another)"
echo "  7. python starter.py           (to test)"
echo ""
echo "Files created:"
echo "  ✓ models.py          - Data models"
echo "  ✓ activities.py      - Work units"
echo "  ✓ workflows.py       - Orchestration logic"
echo "  ✓ worker.py          - Worker setup"
echo "  ✓ starter.py         - Submit workflows"
echo "  ✓ requirements.txt   - Dependencies"
echo "  ✓ conftest.py        - Pytest config"
echo "  ✓ tests/             - Test directory"
echo "  ✓ .gitignore         - Git ignore"
echo "  ✓ README.md          - Documentation"
