"""
Signals Workflow — approval flow with signals, queries, and wait_condition.

Demonstrates:
    - @workflow.signal to receive external events
    - @workflow.query to read workflow state
    - workflow.wait_condition() to block until a signal arrives
    - Sending signals from a client

Usage:
    1. temporal server start-dev          # Terminal 1
    2. python signals-workflow.py         # Terminal 2
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow, activity
from temporalio.client import Client
from temporalio.worker import Worker


@dataclass
class ApprovalRequest:
    request_id: str
    amount: float
    requester: str


@activity.defn
async def notify_approver(request_id: str, amount: float) -> None:
    print(f"[NOTIFY] Approval needed for {request_id} (${amount:.2f})")


@activity.defn
async def execute_approved_request(request_id: str, note: str) -> str:
    print(f"[EXECUTE] Processing {request_id}: {note}")
    return f"Request {request_id} fulfilled"


@activity.defn
async def notify_rejection(request_id: str, reason: str) -> None:
    print(f"[REJECT] {request_id} rejected: {reason}")


@workflow.defn
class ApprovalWorkflow:
    def __init__(self):
        self._approved = False
        self._rejected = False
        self._decision_note = ""
        self._status = "pending"

    @workflow.signal
    async def approve(self, note: str) -> None:
        self._approved = True
        self._decision_note = note
        self._status = "approved"

    @workflow.signal
    async def reject(self, reason: str) -> None:
        self._rejected = True
        self._decision_note = reason
        self._status = "rejected"

    @workflow.query
    def status(self) -> dict:
        return {"status": self._status, "note": self._decision_note}

    @workflow.run
    async def run(self, request: ApprovalRequest) -> dict:
        # Notify approver
        await workflow.execute_activity(
            notify_approver,
            args=[request.request_id, request.amount],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        self._status = "awaiting_approval"

        # Wait for signal (24h timeout)
        decided = await workflow.wait_condition(
            lambda: self._approved or self._rejected,
            timeout=timedelta(hours=24),
        )

        if not decided:
            self._status = "expired"
            return {"status": "expired", "request_id": request.request_id}

        if self._approved:
            result = await workflow.execute_activity(
                execute_approved_request,
                args=[request.request_id, self._decision_note],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
            return {"status": "approved", "result": result}
        else:
            await workflow.execute_activity(
                notify_rejection,
                args=[request.request_id, self._decision_note],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            return {"status": "rejected", "reason": self._decision_note}


async def main():
    client = await Client.connect("localhost:7233")

    async with Worker(
        client,
        task_queue="approval-queue",
        workflows=[ApprovalWorkflow],
        activities=[notify_approver, execute_approved_request, notify_rejection],
    ):
        # Start the workflow
        handle = await client.start_workflow(
            ApprovalWorkflow.run,
            ApprovalRequest(request_id="REQ-001", amount=5000.0, requester="alice"),
            id="approval-REQ-001",
            task_queue="approval-queue",
        )
        print("Workflow started. Querying status...")

        # Query current state
        status = await handle.query(ApprovalWorkflow.status)
        print(f"Status: {status}")

        # Simulate approval after a pause
        await asyncio.sleep(1)
        print("Sending approval signal...")
        await handle.signal(ApprovalWorkflow.approve, "Looks good, approved by manager")

        # Get final result
        result = await handle.result()
        print(f"Result: {result}")


if __name__ == "__main__":
    asyncio.run(main())
