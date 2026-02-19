# Signals, Queries & Updates

Interact with running workflows: send data in (signals), read state out (queries), and do both atomically (updates).

## Signals

A signal sends data to a running workflow asynchronously. The sender doesn't wait for the workflow to process it.

**Use cases:** approval/rejection events, user input, external webhook notifications, pause/resume.

### Defining a Signal Handler

```python
from temporalio import workflow

@workflow.defn
class OrderWorkflow:
    def __init__(self):
        self._approved = False
        self._approval_note = ""

    @workflow.signal
    async def approve(self, note: str) -> None:
        """Receive approval from external system."""
        self._approved = True
        self._approval_note = note

    @workflow.run
    async def run(self, order_id: str) -> dict:
        # Process order setup...
        await workflow.execute_activity(
            prepare_order, args=[order_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )

        # Wait until approved (blocks until signal received)
        await workflow.wait_condition(lambda: self._approved)

        # Continue after approval
        result = await workflow.execute_activity(
            fulfill_order, args=[order_id, self._approval_note],
            schedule_to_close_timeout=timedelta(minutes=5),
        )
        return {"status": "fulfilled", "result": result}
```

### Sending a Signal

```python
# From a client
handle = client.get_workflow_handle("order-123")
await handle.signal(OrderWorkflow.approve, "Looks good, ship it")

# When starting a workflow with a signal (signal-with-start)
await client.start_workflow(
    OrderWorkflow.run,
    args=["order-456"],
    id="order-456",
    task_queue="orders",
    start_signal="approve",
    start_signal_args=["Auto-approved"],
)
```

### `workflow.wait_condition()`

Blocks until a condition becomes true. Temporal efficiently suspends the workflow — no polling, no CPU cost.

```python
# Wait indefinitely for approval
await workflow.wait_condition(lambda: self._approved)

# Wait with timeout
approved = await workflow.wait_condition(
    lambda: self._approved,
    timeout=timedelta(hours=24),
)
if not approved:
    # Timed out — no approval received
    return {"status": "expired"}
```

### Multiple Signals

A workflow can have many signal handlers:

```python
@workflow.defn
class ApprovalWorkflow:
    def __init__(self):
        self._approved = False
        self._rejected = False
        self._reason = ""

    @workflow.signal
    async def approve(self, reason: str) -> None:
        self._approved = True
        self._reason = reason

    @workflow.signal
    async def reject(self, reason: str) -> None:
        self._rejected = True
        self._reason = reason

    @workflow.run
    async def run(self, request_id: str) -> dict:
        await workflow.execute_activity(
            notify_approver, args=[request_id],
            schedule_to_close_timeout=timedelta(seconds=30),
        )

        # Wait for either signal
        await workflow.wait_condition(
            lambda: self._approved or self._rejected,
            timeout=timedelta(hours=24),
        )

        if self._approved:
            await workflow.execute_activity(
                execute_request, args=[request_id],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
            return {"status": "approved", "reason": self._reason}
        elif self._rejected:
            return {"status": "rejected", "reason": self._reason}
        else:
            return {"status": "expired"}
```

## Queries

A query reads workflow state without modifying it. Queries return immediately and do not affect workflow history.

**Use cases:** check progress, get current status, read accumulated results.

### Defining a Query Handler

```python
@workflow.defn
class BatchWorkflow:
    def __init__(self):
        self._processed = 0
        self._total = 0
        self._errors: list[str] = []

    @workflow.query
    def progress(self) -> dict:
        """Return current progress. Must be read-only."""
        return {
            "processed": self._processed,
            "total": self._total,
            "pct": (self._processed / self._total * 100) if self._total else 0,
            "errors": self._errors,
        }

    @workflow.run
    async def run(self, items: list[str]) -> dict:
        self._total = len(items)

        for item in items:
            try:
                await workflow.execute_activity(
                    process_item, args=[item],
                    schedule_to_close_timeout=timedelta(seconds=30),
                )
            except Exception as e:
                self._errors.append(f"{item}: {e}")
            self._processed += 1

        return {"processed": self._processed, "errors": self._errors}
```

### Calling a Query

```python
handle = client.get_workflow_handle("batch-123")
progress = await handle.query(BatchWorkflow.progress)
print(f"Progress: {progress['pct']:.0f}%")
```

**Rules:**
- Query handlers must be synchronous (no `async`)
- Must not modify workflow state or call activities
- Must not have side effects

## Updates

An update combines signal + query: it sends data to the workflow, the workflow processes it, and returns a result — all atomically.

**Use cases:** modify workflow state and get confirmation, validate-then-mutate operations.

### Defining an Update Handler

```python
from temporalio import workflow

@workflow.defn
class CartWorkflow:
    def __init__(self):
        self._items: dict[str, int] = {}
        self._checked_out = False

    @workflow.update
    async def add_item(self, item_id: str, quantity: int) -> dict:
        """Add item to cart and return updated cart."""
        if self._checked_out:
            raise ValueError("Cart already checked out")
        self._items[item_id] = self._items.get(item_id, 0) + quantity
        return {"item_id": item_id, "quantity": self._items[item_id], "cart_size": len(self._items)}

    @add_item.validator
    def validate_add_item(self, item_id: str, quantity: int) -> None:
        """Validate before mutation. Reject bad input without modifying state."""
        if quantity <= 0:
            raise ValueError("Quantity must be positive")
        if not item_id:
            raise ValueError("Item ID required")

    @workflow.query
    def cart(self) -> dict:
        return dict(self._items)

    @workflow.signal
    async def checkout(self) -> None:
        self._checked_out = True

    @workflow.run
    async def run(self, cart_id: str) -> dict:
        await workflow.wait_condition(lambda: self._checked_out)
        result = await workflow.execute_activity(
            process_checkout, args=[cart_id, self._items],
            schedule_to_close_timeout=timedelta(minutes=5),
        )
        return {"order_id": result, "items": self._items}
```

### Calling an Update

```python
handle = client.get_workflow_handle("cart-123")
result = await handle.execute_update(
    CartWorkflow.add_item,
    args=["SKU-001", 2],
)
print(result)  # {"item_id": "SKU-001", "quantity": 2, "cart_size": 1}
```

### Update vs Signal

| Feature | Signal | Update |
|---------|--------|--------|
| Returns a value | No | Yes |
| Validates input | No | Yes (validator) |
| Caller waits | No (fire-and-forget) | Yes (until handler completes) |
| Appears in history | SignalExternalWorkflow | WorkflowUpdateAccepted |

**When to use what:**
- **Signal** when the sender doesn't need a response (notifications, events)
- **Update** when the sender needs confirmation or a return value (mutations with validation)
- **Query** when you just need to read state without changing it

## Best Practices

1. **Keep signal handlers simple.** Mutate state and let `@workflow.run` react via `wait_condition`.
2. **Never block in a query handler.** Queries must return immediately.
3. **Use validators on updates.** Reject bad input before mutating state.
4. **Timeout `wait_condition`** to avoid workflows that wait forever.
5. **Signal buffering:** signals received before the workflow reaches `wait_condition` are buffered and will trigger the condition when it's evaluated.
