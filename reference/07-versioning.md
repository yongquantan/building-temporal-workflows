# Versioning: Safe Workflow Code Changes

How to change workflow code without breaking running workflows, using `workflow.patched()` and `workflow.deprecate_patch()`.

## The Problem

Temporal replays workflows from event history to rebuild state. If the workflow code produces different commands during replay than it did originally, Temporal throws a `NonDeterministicWorkflowError`.

**Example of a breaking change:**

```python
# Original code (v1) — has running workflows
@workflow.defn
class MyWorkflow:
    @workflow.run
    async def run(self, data: str) -> str:
        result = await workflow.execute_activity(
            process, args=[data],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return result

# Changed code (v2) — added a validation step
@workflow.defn
class MyWorkflow:
    @workflow.run
    async def run(self, data: str) -> str:
        # ❌ NEW STEP — breaks replay for v1 workflows
        await workflow.execute_activity(
            validate, args=[data],
            schedule_to_close_timeout=timedelta(seconds=10),
        )
        result = await workflow.execute_activity(
            process, args=[data],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return result
```

When v1 workflows replay with v2 code, they hit `validate` in the code but don't have it in their history → non-determinism error.

## The Solution: `workflow.patched()`

`workflow.patched(patch_id)` returns `True` for new executions and `False` during replay of old executions (that didn't have the patch).

```python
@workflow.defn
class MyWorkflow:
    @workflow.run
    async def run(self, data: str) -> str:
        if workflow.patched("add-validation"):
            # New executions run this
            await workflow.execute_activity(
                validate, args=[data],
                schedule_to_close_timeout=timedelta(seconds=10),
            )

        result = await workflow.execute_activity(
            process, args=[data],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return result
```

- **Old workflows replaying:** `workflow.patched("add-validation")` returns `False` → skips validation → replay matches history
- **New workflows:** `workflow.patched("add-validation")` returns `True` → runs validation → records patch marker in history

## Three-Phase Rollout

### Phase 1: Add Patch (deploy)

Guard new code with `workflow.patched()`:

```python
if workflow.patched("add-validation"):
    await workflow.execute_activity(validate, ...)
await workflow.execute_activity(process, ...)
```

Deploy. Both old and new workflows work correctly.

### Phase 2: Deprecate Patch (deploy after all old workflows complete)

Once all workflows that started before Phase 1 have completed, replace `patched()` with `deprecate_patch()`:

```python
workflow.deprecate_patch("add-validation")
await workflow.execute_activity(validate, ...)
await workflow.execute_activity(process, ...)
```

`deprecate_patch()` is a no-op at runtime but tells Temporal the patch is being phased out. This is safe because no workflows without the patch marker exist anymore.

### Phase 3: Remove Patch (deploy after all Phase-1 workflows complete)

Once all workflows that started during Phase 1 have completed, remove the patch entirely:

```python
await workflow.execute_activity(validate, ...)
await workflow.execute_activity(process, ...)
```

Clean, final code with no patch references.

## Complete Example: Adding a Step

### Before (v1)

```python
@workflow.defn
class OrderWorkflow:
    @workflow.run
    async def run(self, order_id: str) -> dict:
        items = await workflow.execute_activity(
            fetch_items, args=[order_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        total = await workflow.execute_activity(
            calculate_total, args=[items],
            schedule_to_close_timeout=timedelta(seconds=10),
        )
        confirmation = await workflow.execute_activity(
            charge_payment, args=[order_id, total],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return {"order_id": order_id, "total": total, "confirmation": confirmation}
```

### After (v2) — adding fraud check

```python
@workflow.defn
class OrderWorkflow:
    @workflow.run
    async def run(self, order_id: str) -> dict:
        items = await workflow.execute_activity(
            fetch_items, args=[order_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        total = await workflow.execute_activity(
            calculate_total, args=[items],
            schedule_to_close_timeout=timedelta(seconds=10),
        )

        # Phase 1: Guard new step with patch
        if workflow.patched("add-fraud-check"):
            fraud_result = await workflow.execute_activity(
                check_fraud, args=[order_id, total],
                schedule_to_close_timeout=timedelta(seconds=15),
            )
            if fraud_result == "blocked":
                return {"order_id": order_id, "status": "blocked"}

        confirmation = await workflow.execute_activity(
            charge_payment, args=[order_id, total],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        return {"order_id": order_id, "total": total, "confirmation": confirmation}
```

## Changing Existing Behavior

When you need to change how an existing step works (not just add a new one):

```python
@workflow.defn
class DataPipeline:
    @workflow.run
    async def run(self, source: str) -> str:
        data = await workflow.execute_activity(
            extract, args=[source],
            schedule_to_close_timeout=timedelta(minutes=5),
        )

        if workflow.patched("use-new-transform"):
            # New behavior: two-step transform
            cleaned = await workflow.execute_activity(
                clean_data, args=[data],
                schedule_to_close_timeout=timedelta(minutes=2),
            )
            transformed = await workflow.execute_activity(
                transform_v2, args=[cleaned],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
        else:
            # Old behavior: single transform
            transformed = await workflow.execute_activity(
                transform_v1, args=[data],
                schedule_to_close_timeout=timedelta(minutes=5),
            )

        await workflow.execute_activity(
            load, args=[transformed],
            schedule_to_close_timeout=timedelta(minutes=5),
        )
        return "Complete"
```

## What Changes Are Safe Without Patching?

| Change | Safe? | Notes |
|--------|-------|-------|
| Add new activity at end | ❌ | Only safe if no workflows are running |
| Add activity in middle | ❌ | Breaks replay of existing workflows |
| Change activity timeout | ✅ | Timeouts don't affect replay |
| Change retry policy | ✅ | Retry policy doesn't affect replay |
| Change activity implementation | ✅ | Activity code is not replayed |
| Rename workflow class | ❌ | Use `@workflow.defn(name="old-name")` |
| Change signal handler logic | ✅ | Signal handling is re-executed |
| Add new signal handler | ✅ | Old workflows just won't receive it |
| Add new query handler | ✅ | Queries are not part of history |

## Key Takeaways

1. **Never change the command sequence** of a workflow with running instances without `patched()`
2. **Three-phase rollout**: `patched()` → `deprecate_patch()` → remove
3. **Wait for old workflows to complete** between phases
4. **Activity internals are safe to change** — only workflow command sequence matters
5. **Timeouts and retry policies are safe to change** — they don't affect replay
6. **Use descriptive patch IDs** like `"add-fraud-check"` or `"use-new-transform"`
