"""
Child Workflow — parent spawning multiple child workflows.

Demonstrates:
    - workflow.execute_child_workflow() for sub-orchestration
    - Parallel child execution with asyncio.gather()
    - Result aggregation from children

Usage:
    1. temporal server start-dev          # Terminal 1
    2. python child-workflow.py           # Terminal 2
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow, activity
from temporalio.client import Client
from temporalio.worker import Worker


@dataclass
class BatchItem:
    item_id: str
    data: str


@activity.defn
async def validate_item(item_id: str) -> str:
    print(f"  Validating {item_id}")
    return f"{item_id}: valid"


@activity.defn
async def process_item(item_id: str, data: str) -> str:
    print(f"  Processing {item_id}: {data}")
    return f"{item_id}: processed"


@activity.defn
async def aggregate_results(results: list[str]) -> str:
    summary = f"Aggregated {len(results)} results"
    print(f"  {summary}")
    return summary


@workflow.defn
class ItemWorkflow:
    """Child workflow: processes a single item (validate → process)."""

    @workflow.run
    async def run(self, item: BatchItem) -> str:
        await workflow.execute_activity(
            validate_item,
            args=[item.item_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        result = await workflow.execute_activity(
            process_item,
            args=[item.item_id, item.data],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return result


@workflow.defn
class BatchParentWorkflow:
    """Parent workflow: fans out to child workflows, then aggregates."""

    @workflow.run
    async def run(self, items: list[BatchItem]) -> dict:
        parent_id = workflow.info().workflow_id

        # Launch all children in parallel
        futures = {
            item.item_id: workflow.execute_child_workflow(
                ItemWorkflow.run,
                args=[item],
                id=f"{parent_id}-child-{item.item_id}",
            )
            for item in items
        }

        # Collect results
        child_results = {}
        failed = []
        for item_id, future in futures.items():
            try:
                child_results[item_id] = await future
            except Exception as e:
                failed.append(item_id)
                child_results[item_id] = f"FAILED: {e}"

        # Aggregate
        successful = [r for r in child_results.values() if not r.startswith("FAILED")]
        summary = await workflow.execute_activity(
            aggregate_results,
            args=[successful],
            schedule_to_close_timeout=timedelta(seconds=30),
        )

        return {
            "summary": summary,
            "results": child_results,
            "failed": failed,
        }


async def main():
    client = await Client.connect("localhost:7233")

    async with Worker(
        client,
        task_queue="batch-queue",
        workflows=[BatchParentWorkflow, ItemWorkflow],  # Register both!
        activities=[validate_item, process_item, aggregate_results],
    ):
        items = [
            BatchItem("item-1", "data-a"),
            BatchItem("item-2", "data-b"),
            BatchItem("item-3", "data-c"),
            BatchItem("item-4", "data-d"),
        ]

        result = await client.execute_workflow(
            BatchParentWorkflow.run,
            items,
            id="batch-parent-001",
            task_queue="batch-queue",
        )

        print(f"\nSummary: {result['summary']}")
        for item_id, res in result["results"].items():
            print(f"  {item_id}: {res}")
        if result["failed"]:
            print(f"  Failed: {result['failed']}")


if __name__ == "__main__":
    asyncio.run(main())
