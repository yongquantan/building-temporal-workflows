"""
Minimal Temporal Workflow Example

This is the simplest working example of a Temporal workflow.
Copy this as a starting point for your own workflows.

Usage:
    1. Copy this file to your project
    2. Replace MyWorkflow, do_work, and MyRequest with your own
    3. Register in your worker.py
    4. Submit workflows using client.start_workflow()
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow, activity
from temporalio.client import Client
from temporalio.worker import Worker


# ============================================================================
# Step 1: Define your data model
# ============================================================================

@dataclass
class MyRequest:
    """The input to your workflow."""
    task_id: str
    name: str


# ============================================================================
# Step 2: Define your activity (the actual work)
# ============================================================================

@activity.defn
async def do_work(task_id: str, name: str) -> str:
    """
    This activity does the actual work.
    
    Activities:
    - Can call APIs, databases, external systems
    - Can fail and be retried automatically
    - Run on worker instances (not on server)
    - Can be long-running or quick
    
    Args:
        task_id: Unique task identifier
        name: Name of the task
    
    Returns:
        Result string
    
    Raises:
        Exception: Raised on failure (will trigger retry)
    """
    print(f"Doing work for {task_id}: {name}")
    
    # Your actual work here (API calls, database operations, etc.)
    result = f"Completed task {task_id}: {name}"
    
    return result


# ============================================================================
# Step 3: Define your workflow (the orchestration)
# ============================================================================

@workflow.defn
class MyWorkflow:
    """
    This workflow orchestrates the work.
    
    Workflows:
    - Define what should happen and in what order
    - Cannot do side effects directly (must use activities)
    - Must be deterministic (same input → same output)
    - Can pause/resume over long periods
    - Run on Temporal server (not on worker)
    """
    
    @workflow.run
    async def run(self, request: MyRequest) -> str:
        """
        The run() method is called when the workflow starts.
        
        Args:
            request: The input to your workflow
        
        Returns:
            The result of your workflow
        """
        
        # Execute an activity
        # The workflow waits for the activity to complete
        result = await workflow.execute_activity(
            do_work,
            args=[request.task_id, request.name],
            # Maximum time for activity to complete
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        
        return result


# ============================================================================
# Step 4: Register and run (for local testing)
# ============================================================================

async def main():
    """Example of running the workflow locally."""
    
    # 1. Connect to Temporal server
    print("Connecting to Temporal server at localhost:7233...")
    client = await Client.connect("localhost:7233")
    
    # 2. Start a worker with the workflow and activity
    print("Starting worker...")
    async with Worker(
        client,
        task_queue="my-queue",          # Task queue to listen on
        workflows=[MyWorkflow],          # Register workflow
        activities=[do_work],            # Register activity
    ):
        # 3. Submit a workflow to execute
        print("Submitting workflow...")
        request = MyRequest(task_id="123", name="My Task")
        
        handle = await client.start_workflow(
            MyWorkflow.run,              # The workflow to run
            args=[request],              # Arguments
            id="my-workflow-1",          # Unique workflow ID
            task_queue="my-queue",       # Must match worker's task queue
        )
        
        # 4. Wait for the workflow to complete
        print("Waiting for workflow to complete...")
        result = await handle.result()
        
        print(f"Workflow completed!")
        print(f"Result: {result}")


if __name__ == "__main__":
    # Run the example
    asyncio.run(main())


# ============================================================================
# How to use this template:
# ============================================================================
#
# 1. Copy this file to your project as a starting point
# 
# 2. Replace the components:
#    - MyRequest: Your input data model
#    - do_work: Your activity (the actual work)
#    - MyWorkflow: Your workflow (the orchestration)
# 
# 3. For production, separate into files:
#    - models.py: Data models (MyRequest)
#    - activities.py: Activities (do_work)
#    - workflows.py: Workflows (MyWorkflow)
#    - worker.py: Worker setup and registration
#    - starter.py: Submit workflows
# 
# 4. Key concepts:
#    - Activities do the work (can fail, be retried, call external systems)
#    - Workflows orchestrate (define order, handle errors, aggregate results)
#    - execute_activity() runs an activity with timeout and retry support
#    - await handle.result() waits for the workflow to complete
# 
# 5. Error handling:
#    try:
#        result = await workflow.execute_activity(my_activity, ...)
#    except Exception as e:
#        # Handle failure (log, move to dead-letter, etc.)
#        pass
# 
# 6. Dependencies:
#    You can make tasks depend on others by tracking completion:
#    ```python
#    completed = set()
#    for task in tasks:
#        if all(dep in completed for dep in task.dependencies):
#            await workflow.execute_activity(execute_task, args=[task.task_id])
#            completed.add(task.task_id)
#    ```
#
# 7. For more examples, see:
#    - reference/workflows-101.md: Workflow fundamentals
#    - reference/activities-101.md: Activity patterns
#    - reference/common-patterns.md: Real-world examples
