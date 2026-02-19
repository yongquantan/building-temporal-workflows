"""
Minimal Temporal Workflow — simplest runnable example.

Usage:
    1. temporal server start-dev          # Terminal 1
    2. python minimal-workflow.py         # Terminal 2 (runs worker + submits workflow)
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow, activity
from temporalio.client import Client
from temporalio.worker import Worker


@dataclass
class MyRequest:
    task_id: str
    name: str


@activity.defn
async def do_work(task_id: str, name: str) -> str:
    """Activity: performs actual work (API calls, DB, etc.)."""
    print(f"Working on {task_id}: {name}")
    return f"Completed {task_id}: {name}"


@workflow.defn
class MyWorkflow:
    """Workflow: orchestrates activities. Must be deterministic."""

    @workflow.run
    async def run(self, request: MyRequest) -> str:
        return await workflow.execute_activity(
            do_work,
            args=[request.task_id, request.name],
            schedule_to_close_timeout=timedelta(seconds=30),
        )


async def main():
    client = await Client.connect("localhost:7233")

    async with Worker(
        client,
        task_queue="minimal-queue",
        workflows=[MyWorkflow],
        activities=[do_work],
    ):
        result = await client.execute_workflow(
            MyWorkflow.run,
            MyRequest(task_id="1", name="Hello Temporal"),
            id="minimal-workflow-1",
            task_queue="minimal-queue",
        )
        print(f"Result: {result}")


if __name__ == "__main__":
    asyncio.run(main())
