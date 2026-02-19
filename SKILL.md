---
name: building-temporal-workflows
description: Builds serverless workflows with Temporal using Python SDK. Covers workflows, activities, signals, queries, child workflows, versioning, retries, timeouts, error handling, and testing. Use when implementing durable workflows that survive infrastructure failures, orchestrating multi-step processes, or building fault-tolerant services.
---

# Building Temporal Workflows

Build production-grade distributed workflows that survive infrastructure failures, automatically retry on transient errors, and manage complex task dependencies.

## When to Use This Skill

- **Task orchestration**: Multi-step processes that must survive infrastructure failures
- **Fault tolerance**: Services requiring automatic retries with exponential backoff
- **Long-running operations**: Workflows that pause/resume over hours or days
- **Dependency management**: Tasks with complex interdependencies
- **Human-in-the-loop**: Approval flows, reviews, or manual interventions via signals
- **Durable execution**: Jobs that must complete even if workers crash

## Quick Start

1. Install: `brew install temporal` then `temporal server start-dev`
2. Define activities (actual work) and workflows (orchestration logic)
3. Start a worker that registers both
4. Submit workflows via `client.start_workflow()`

See `reference/01-core-concepts.md` for full walkthrough.

## Core Concepts

| Concept | Role | Rules |
|---------|------|-------|
| **Workflow** | Orchestration logic | Must be deterministic. No I/O. Use `@workflow.defn` |
| **Activity** | Actual work (API calls, DB) | Can fail and retry. Use `@activity.defn` |
| **Signal** | Send data to running workflow | Async, fire-and-forget. `@workflow.signal` |
| **Query** | Read workflow state | Read-only, no side effects. `@workflow.query` |
| **Update** | Bidirectional message | Validate + mutate + return. `@workflow.update` |
| **Child Workflow** | Sub-orchestration | Own history, own retry. `execute_child_workflow()` |

## Feature Index

| Feature | Reference |
|---------|-----------|
| Workflows, Activities, Determinism | `reference/01-core-concepts.md` |
| Signals, Queries, Updates | `reference/02-signals-queries-updates.md` |
| Child Workflows | `reference/03-child-workflows.md` |
| Continue-As-New | `reference/04-continue-as-new.md` |
| Retries, Timeouts, Dead-Letter | `reference/05-error-handling.md` |
| WorkflowEnvironment, Mocking, Time-Skipping | `reference/06-testing.md` |
| `workflow.patched()`, Versioning | `reference/07-versioning.md` |
| Worker, Heartbeating, Docker | `reference/08-worker-production.md` |
| Schedules, Interceptors, Data Converters | `reference/09-advanced.md` |
| Diagnostics | `reference/10-troubleshooting.md` |

## Troubleshooting Quick Reference

| Issue | Fix |
|-------|-----|
| Connection refused | `temporal server start-dev` |
| Activity timed out | Increase `schedule_to_close_timeout` |
| Workflow determinism error | Move `random`/`datetime.now()` to activities |
| `No module named 'annotated_types'` | Remove Pydantic from workflows; validate in activities |
| Task queue not polled | Ensure worker runs with matching queue name |
| Signal not received | Verify workflow is still running, not completed |
| Child workflow not found | Register child workflow class in worker |
| History too large | Use `workflow.continue_as_new()` (see `04-continue-as-new.md`) |
| Non-determinism after deploy | Use `workflow.patched()` (see `07-versioning.md`) |
| `WorkflowAlreadyStartedError` | Import from `temporalio.exceptions`, handle for idempotency |

See `reference/10-troubleshooting.md` for detailed diagnostics.

## Pydantic and Workflow Sandbox

Workflows run in a sandbox that restricts imports. Pydantic breaks the sandbox because it uses `annotated_types` and internal state mutations.

**Rule**: Keep Pydantic in activities only. Use `dataclass` or `dict` in workflows. Validate at the activity boundary:

```python
# Activity receives dict, validates with Pydantic, returns dict
@activity.defn
async def my_activity(data: dict) -> dict:
    request = MyPydanticModel.model_validate(data)
    result = await do_work(request)
    return result.model_dump()
```

## Idempotent Caching (Hash-Based Workflow IDs)

Prevent duplicate executions by deriving workflow IDs from request content:

```python
import hashlib, json
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy

def _workflow_id(request: dict) -> str:
    payload = json.dumps(request, sort_keys=True).encode("utf-8")
    return f"my-workflow:{hashlib.sha256(payload).hexdigest()}"

handle = await client.start_workflow(
    MyWorkflow.run, request, id=_workflow_id(request),
    task_queue="q",
    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
    id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
)
```

## Directory Structure

```
building-temporal-workflows/
├── SKILL.md                          # This file
├── README.md                         # Install, learning path
├── reference/                        # One file per domain
│   ├── 01-core-concepts.md
│   ├── 02-signals-queries-updates.md
│   ├── 03-child-workflows.md
│   ├── 04-continue-as-new.md
│   ├── 05-error-handling.md
│   ├── 06-testing.md
│   ├── 07-versioning.md
│   ├── 08-worker-production.md
│   ├── 09-advanced.md
│   └── 10-troubleshooting.md
├── templates/                        # Copy-paste runnable code
│   ├── minimal-workflow.py
│   ├── signals-workflow.py
│   ├── child-workflow.py
│   ├── patterns.py
│   └── testing-example.py
└── scripts/
    └── create-workflow.sh
```

## Reference Links

- [Temporal Docs](https://docs.temporal.io/)
- [Python SDK Guide](https://docs.temporal.io/develop/python)
- [Python SDK Samples](https://github.com/temporalio/samples-python)
