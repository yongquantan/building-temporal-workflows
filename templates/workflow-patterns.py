"""
Workflow Patterns: 6 Common Patterns

Copy and adapt these patterns for your workflows.
"""

import asyncio
import logging
from datetime import timedelta
from dataclasses import dataclass
from typing import List, Dict, Any

from temporalio import workflow, activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

logger = logging.getLogger(__name__)


# ============================================================================
# Dummy activities for examples
# ============================================================================

@activity.defn
async def dummy_activity(name: str) -> str:
    """Dummy activity for examples."""
    return f"Result: {name}"


# ============================================================================
# Pattern 1: Sequential Workflow (A → B → C)
# ============================================================================

@workflow.defn
class SequentialWorkflow:
    """
    Execute activities one after another in sequence.
    
    Each activity waits for the previous one to complete.
    Total time = A + B + C
    """
    
    @workflow.run
    async def run(self, names: List[str]) -> List[str]:
        """Execute activities in order."""
        results = []
        
        for name in names:
            # Wait for previous activity to complete
            result = await workflow.execute_activity(
                dummy_activity,
                args=[name],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
        
        return results


# ============================================================================
# Pattern 2: Parallel Workflow (A || B || C)
# ============================================================================

@workflow.defn
class ParallelWorkflow:
    """
    Execute activities in parallel.
    
    All activities start at the same time.
    Total time = max(A, B, C)
    """
    
    @workflow.run
    async def run(self, names: List[str]) -> List[str]:
        """Execute activities in parallel."""
        
        # Start all activities without waiting
        futures = [
            workflow.execute_activity(
                dummy_activity,
                args=[name],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            for name in names
        ]
        
        # Wait for all to complete
        results = await asyncio.gather(*futures)
        
        return results


# ============================================================================
# Pattern 3: Dependency Workflow (Complex DAG)
# ============================================================================

@dataclass
class Task:
    task_id: str
    dependencies: List[str]  # Task IDs that must complete first


@workflow.defn
class DependencyWorkflow:
    """
    Execute tasks respecting their dependencies.
    
    Example:
        Task A (no deps)
        Task B (depends on A)
        Task C (depends on A and B)
    
    Execution order: A → (B, C in parallel after A)
    """
    
    @workflow.run
    async def run(self, tasks: List[Task]) -> Dict[str, str]:
        """Execute tasks in dependency order."""
        results = {}
        completed = set()
        
        # Continue until all tasks are done
        while len(completed) < len(tasks):
            
            # Find tasks ready to execute
            ready_tasks = []
            for task in tasks:
                if task.task_id not in completed:
                    # Check if all dependencies are complete
                    deps_done = all(
                        dep_id in completed
                        for dep_id in task.dependencies
                    )
                    if deps_done:
                        ready_tasks.append(task)
            
            # Detect circular dependencies
            if not ready_tasks and len(completed) < len(tasks):
                remaining = [
                    t.task_id for t in tasks
                    if t.task_id not in completed
                ]
                raise RuntimeError(f"Circular dependency: {remaining}")
            
            # Execute ready tasks in parallel
            futures = {
                task.task_id: workflow.execute_activity(
                    dummy_activity,
                    args=[task.task_id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                )
                for task in ready_tasks
            }
            
            # Wait for all ready tasks to complete
            for task_id, future in futures.items():
                try:
                    result = await future
                    results[task_id] = result
                    completed.add(task_id)
                except Exception as e:
                    logger.error(f"Task {task_id} failed: {e}")
                    # Decide: fail workflow or skip task
                    # Here we skip and move to dead-letter
                    results[task_id] = f"FAILED: {e}"
                    completed.add(task_id)
        
        return results


# ============================================================================
# Pattern 4: Error Handling with Dead-Letter Queue
# ============================================================================

@workflow.defn
class RobustWorkflow:
    """
    Execute activities with comprehensive error handling.
    
    Uses dead-letter queue for permanently failed tasks.
    """
    
    @workflow.run
    async def run(self, names: List[str]) -> Dict[str, Any]:
        """Execute with error handling."""
        results = {
            "success": [],
            "failed": [],
            "dead_letter": [],
        }
        
        for name in names:
            try:
                result = await workflow.execute_activity(
                    dummy_activity,
                    args=[name],
                    schedule_to_close_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(
                        maximum_attempts=3,
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                    ),
                )
                results["success"].append(name)
            
            except ActivityError as e:
                # Activity failed after all retries
                logger.error(f"Activity {name} failed: {e}")
                results["dead_letter"].append({
                    "name": name,
                    "error": str(e),
                })
            
            except Exception as e:
                # Other errors
                logger.error(f"Unexpected error for {name}: {e}")
                results["failed"].append(name)
        
        return results


# ============================================================================
# Pattern 5: Fan-Out/Fan-In (Parallel Then Aggregate)
# ============================================================================

@workflow.defn
class FanOutFanInWorkflow:
    """
    Split work across parallel tasks, then aggregate results.
    
    Structure:
        Start
        ├─→ Task A ─┐
        ├─→ Task B ─┼─→ Aggregate → End
        └─→ Task C ─┘
    """
    
    @workflow.run
    async def run(self, names: List[str]) -> str:
        """Fan out, then fan in."""
        
        # Fan out: Execute all in parallel
        futures = [
            workflow.execute_activity(
                dummy_activity,
                args=[name],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            for name in names
        ]
        
        # Wait for all
        individual_results = await asyncio.gather(*futures)
        
        # Fan in: Aggregate results
        aggregated = ", ".join(individual_results)
        
        return f"Aggregated: {aggregated}"


# ============================================================================
# Pattern 6: Conditional Execution
# ============================================================================

@workflow.defn
class ConditionalWorkflow:
    """
    Execute different activities based on conditions.
    
    Note: Conditions must be deterministic!
    Non-deterministic decisions belong in activities.
    """
    
    @workflow.run
    async def run(self, name: str, execute_optional: bool = False) -> str:
        """Execute conditionally."""
        
        # Required activity (always executes)
        result = await workflow.execute_activity(
            dummy_activity,
            args=[name],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        
        # Conditional activity
        if execute_optional:
            # This is OK - execute_optional is input parameter
            optional_result = await workflow.execute_activity(
                dummy_activity,
                args=[f"{name}-optional"],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            result = f"{result} → {optional_result}"
        
        return result


# ============================================================================
# How to use these patterns:
# ============================================================================
#
# 1. Copy pattern to your workflows.py
# 2. Adapt the names and logic to your use case
# 3. Register in worker.py:
#    async with Worker(
#        client,
#        task_queue="my-queue",
#        workflows=[
#            SequentialWorkflow,
#            ParallelWorkflow,
#            DependencyWorkflow,
#            RobustWorkflow,
#            FanOutFanInWorkflow,
#            ConditionalWorkflow,
#        ],
#        activities=[dummy_activity],
#    ):
#        ...
# 4. Submit workflows:
#    handle = await client.start_workflow(
#        ParallelWorkflow.run,
#        args=[["task1", "task2", "task3"]],
#        id="parallel-workflow-1",
#        task_queue="my-queue",
#    )
#    result = await handle.result()
#
# ============================================================================
# Testing these workflows:
# ============================================================================
#
# import pytest
#
# @pytest.mark.asyncio
# async def test_sequential():
#     workflow = SequentialWorkflow()
#     result = await workflow.run(["a", "b", "c"])
#     assert len(result) == 3
#
# @pytest.mark.asyncio
# async def test_parallel():
#     workflow = ParallelWorkflow()
#     result = await workflow.run(["a", "b", "c"])
#     assert len(result) == 3
#
# @pytest.mark.asyncio
# async def test_dependencies():
#     workflow = DependencyWorkflow()
#     tasks = [
#         Task("A", []),
#         Task("B", ["A"]),
#         Task("C", ["A", "B"]),
#     ]
#     result = await workflow.run(tasks)
#     assert len(result) == 3
#
# @pytest.mark.asyncio
# async def test_robust_error_handling():
#     workflow = RobustWorkflow()
#     result = await workflow.run(["a", "b", "c"])
#     assert "success" in result
#
# See reference/testing-strategies.md for more testing patterns
