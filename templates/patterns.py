"""
Workflow & Activity Patterns — consolidated copy-paste examples.

Patterns included:
    1. Sequential Workflow (A → B → C)
    2. Parallel Workflow (A ‖ B ‖ C)
    3. Dependency DAG
    4. Fan-Out / Fan-In
    5. Conditional Execution
    6. Error Handling with Dead-Letter Queue
    7. Batch Processing Activity
    8. Status Polling Activity
"""

import asyncio
import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from temporalio import workflow, activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Shared activity for workflow examples
# ---------------------------------------------------------------------------

@activity.defn
async def do_step(name: str) -> str:
    logger.info(f"Executing step: {name}")
    return f"Result:{name}"


# ---------------------------------------------------------------------------
# Pattern 1: Sequential (A → B → C)
# ---------------------------------------------------------------------------

@workflow.defn
class SequentialWorkflow:
    @workflow.run
    async def run(self, steps: list[str]) -> list[str]:
        results = []
        for step in steps:
            result = await workflow.execute_activity(
                do_step, args=[step],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
        return results


# ---------------------------------------------------------------------------
# Pattern 2: Parallel (A ‖ B ‖ C)
# ---------------------------------------------------------------------------

@workflow.defn
class ParallelWorkflow:
    @workflow.run
    async def run(self, steps: list[str]) -> list[str]:
        futures = [
            workflow.execute_activity(
                do_step, args=[step],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            for step in steps
        ]
        return list(await asyncio.gather(*futures))


# ---------------------------------------------------------------------------
# Pattern 3: Dependency DAG
# ---------------------------------------------------------------------------

@dataclass
class Task:
    task_id: str
    dependencies: list[str]


@workflow.defn
class DAGWorkflow:
    @workflow.run
    async def run(self, tasks: list[Task]) -> dict[str, str]:
        results = {}
        completed: set[str] = set()

        while len(completed) < len(tasks):
            ready = [
                t for t in tasks
                if t.task_id not in completed
                and all(d in completed for d in t.dependencies)
            ]
            if not ready:
                remaining = [t.task_id for t in tasks if t.task_id not in completed]
                raise RuntimeError(f"Circular dependency: {remaining}")

            futures = {
                t.task_id: workflow.execute_activity(
                    do_step, args=[t.task_id],
                    schedule_to_close_timeout=timedelta(seconds=30),
                )
                for t in ready
            }
            for tid, future in futures.items():
                try:
                    results[tid] = await future
                except Exception as e:
                    results[tid] = f"FAILED: {e}"
                completed.add(tid)

        return results


# ---------------------------------------------------------------------------
# Pattern 4: Fan-Out / Fan-In
# ---------------------------------------------------------------------------

@workflow.defn
class FanOutFanInWorkflow:
    @workflow.run
    async def run(self, items: list[str]) -> str:
        futures = [
            workflow.execute_activity(
                do_step, args=[item],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            for item in items
        ]
        results = await asyncio.gather(*futures)
        return f"Aggregated {len(results)} results: {', '.join(results)}"


# ---------------------------------------------------------------------------
# Pattern 5: Conditional Execution
# ---------------------------------------------------------------------------

@workflow.defn
class ConditionalWorkflow:
    @workflow.run
    async def run(self, name: str, include_optional: bool = False) -> str:
        result = await workflow.execute_activity(
            do_step, args=[name],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        if include_optional:
            extra = await workflow.execute_activity(
                do_step, args=[f"{name}-extra"],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            result = f"{result} + {extra}"
        return result


# ---------------------------------------------------------------------------
# Pattern 6: Error Handling with Dead-Letter Queue
# ---------------------------------------------------------------------------

@workflow.defn
class RobustWorkflow:
    @workflow.run
    async def run(self, items: list[str]) -> dict[str, Any]:
        results: dict[str, Any] = {"success": [], "dead_letter": []}

        for item in items:
            try:
                result = await workflow.execute_activity(
                    do_step, args=[item],
                    schedule_to_close_timeout=timedelta(seconds=30),
                    retry_policy=RetryPolicy(
                        maximum_attempts=3,
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                    ),
                )
                results["success"].append({"item": item, "result": result})
            except ActivityError as e:
                results["dead_letter"].append({"item": item, "error": str(e)})

        return results


# ---------------------------------------------------------------------------
# Pattern 7: Batch Processing Activity
# ---------------------------------------------------------------------------

@activity.defn
async def batch_process(items: list[str]) -> dict[str, Any]:
    success, failed = [], []
    for item in items:
        try:
            success.append({"item": item, "result": f"Processed:{item}"})
        except Exception as e:
            failed.append({"item": item, "error": str(e)})
    if failed:
        logger.warning(f"{len(failed)} items failed")
    return {"success": success, "failed": failed}


# ---------------------------------------------------------------------------
# Pattern 8: Status Polling Activity
# ---------------------------------------------------------------------------

@activity.defn
async def poll_until_ready(job_id: str, max_polls: int = 10) -> str:
    for i in range(max_polls):
        status = await _check_status(job_id)
        if status == "complete":
            return f"Job {job_id} complete"
        if status == "failed":
            raise RuntimeError(f"Job {job_id} failed")
        logger.info(f"Job {job_id} still running ({i+1}/{max_polls})")
        activity.heartbeat(f"poll {i+1}")
        await asyncio.sleep(5)
    raise TimeoutError(f"Job {job_id} polling timeout")


async def _check_status(job_id: str) -> str:
    """Stub — replace with real status check."""
    return "running"
