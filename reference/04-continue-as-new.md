# Continue-As-New

Handle long-running workflows by periodically resetting event history while preserving state.

## Why Continue-As-New?

Every workflow event (activity scheduled, activity completed, timer fired, signal received) adds to the event history. Temporal has practical limits:

- **~10K events**: Replay starts getting noticeably slower
- **~50K events**: Warning threshold — workflow replay becomes expensive
- **~50MB history size**: Hard limit — workflow will fail

Workflows that run indefinitely (polling loops, subscription managers, long-running sagas) will eventually hit these limits without continue-as-new.

## How It Works

`workflow.continue_as_new()` completes the current workflow execution and immediately starts a new one with fresh history, carrying over only the state you explicitly pass.

```python
@workflow.defn
class PollingWorkflow:
    @workflow.run
    async def run(self, state: dict) -> dict:
        iteration = state.get("iteration", 0)
        results = state.get("results", [])

        for i in range(100):  # Process 100 items per execution
            result = await workflow.execute_activity(
                poll_and_process,
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
            iteration += 1

        # Check termination condition
        if iteration >= 10000:
            return {"total": iteration, "results": results[-10:]}

        # Continue with fresh history, carrying state forward
        workflow.continue_as_new(args=[{
            "iteration": iteration,
            "results": results[-10:],  # Keep only recent results
        }])
```

After `workflow.continue_as_new()`:
- Current execution completes with status `ContinuedAsNew`
- A new execution starts immediately with the same workflow ID
- Event history resets to zero
- Only the args you pass are carried over

## When to Use

| Scenario | Continue-As-New? |
|----------|-----------------|
| Polling loop (check every N minutes forever) | ✅ Yes |
| Subscription that runs for months | ✅ Yes |
| Batch processing thousands of items | ✅ Yes (per-batch) |
| ETL pipeline (extract → transform → load) | ❌ No (finite steps) |
| Approval workflow (wait for signal) | ❌ Usually no |
| One-shot workflow with <100 activities | ❌ No |

**Rule of thumb:** If your workflow loops and the number of iterations is unbounded, use continue-as-new.

## Patterns

### Periodic Polling

```python
@workflow.defn
class SubscriptionWorkflow:
    @workflow.run
    async def run(self, state: dict) -> None:
        check_count = state.get("check_count", 0)
        cancelled = state.get("cancelled", False)

        # Process batch of checks
        for _ in range(50):
            if cancelled:
                return  # Done

            status = await workflow.execute_activity(
                check_subscription_status,
                schedule_to_close_timeout=timedelta(seconds=30),
            )

            if status == "cancelled":
                await workflow.execute_activity(
                    handle_cancellation,
                    schedule_to_close_timeout=timedelta(seconds=30),
                )
                return

            check_count += 1

            # Wait before next check
            await asyncio.sleep(60)  # Temporal timer, not real sleep

        # Continue with fresh history
        workflow.continue_as_new(args=[{
            "check_count": check_count,
            "cancelled": cancelled,
        }])
```

### Batch Processing

Process a large dataset in chunks, continuing as new between chunks:

```python
@workflow.defn
class LargeBatchWorkflow:
    @workflow.run
    async def run(self, state: dict) -> dict:
        offset = state.get("offset", 0)
        total_processed = state.get("total_processed", 0)
        batch_size = state.get("batch_size", 500)
        total_items = state.get("total_items", 0)

        # Fetch this chunk
        items = await workflow.execute_activity(
            fetch_items, args=[offset, batch_size],
            schedule_to_close_timeout=timedelta(minutes=5),
        )

        if not items:
            # No more items — we're done
            return {"total_processed": total_processed}

        # Process items in this chunk
        for item in items:
            await workflow.execute_activity(
                process_item, args=[item],
                schedule_to_close_timeout=timedelta(seconds=30),
            )
            total_processed += 1

        # Continue with next chunk
        workflow.continue_as_new(args=[{
            "offset": offset + len(items),
            "total_processed": total_processed,
            "batch_size": batch_size,
            "total_items": total_items,
        }])
```

### With Signals

Signals carry across continue-as-new because the workflow ID stays the same. However, signal handler state must be passed explicitly:

```python
@workflow.defn
class LongRunningWithSignals:
    def __init__(self):
        self._paused = False
        self._stopped = False

    @workflow.signal
    async def pause(self) -> None:
        self._paused = True

    @workflow.signal
    async def resume(self) -> None:
        self._paused = False

    @workflow.signal
    async def stop(self) -> None:
        self._stopped = True

    @workflow.run
    async def run(self, state: dict) -> dict:
        self._paused = state.get("paused", False)
        iteration = state.get("iteration", 0)

        for _ in range(100):
            if self._stopped:
                return {"status": "stopped", "iteration": iteration}

            # Wait if paused
            if self._paused:
                await workflow.wait_condition(lambda: not self._paused or self._stopped)
                if self._stopped:
                    return {"status": "stopped", "iteration": iteration}

            await workflow.execute_activity(
                do_work, schedule_to_close_timeout=timedelta(seconds=30),
            )
            iteration += 1

        # Carry signal state forward
        workflow.continue_as_new(args=[{
            "iteration": iteration,
            "paused": self._paused,
        }])
```

## What Gets Preserved

| Preserved | Not Preserved |
|-----------|---------------|
| Workflow ID | Event history (reset) |
| Task queue | Local variables (unless passed) |
| Args you explicitly pass | Timer state |
| External signal routing (same ID) | Internal handler state (unless passed) |

## Event Count Heuristics

Check event count programmatically to decide when to continue-as-new:

```python
# workflow.info().get_current_history_length() is not directly available,
# so use iteration counting as a proxy:

MAX_ITERATIONS_PER_EXECUTION = 500  # ~1000 events (2 per activity: scheduled + completed)

for i in range(MAX_ITERATIONS_PER_EXECUTION):
    await workflow.execute_activity(...)
    iteration += 1

workflow.continue_as_new(args=[{"iteration": iteration}])
```

## Key Takeaways

1. **Use for unbounded workflows** — polling, subscriptions, long-running sagas
2. **Only passed args survive** — explicitly carry forward needed state
3. **Workflow ID stays the same** — signals continue to route correctly
4. **Reset signal handler state** from the passed args in your `run()` method
5. **~500 activities per execution** is a safe heuristic for when to continue
6. **Finite workflows don't need it** — only use when loop count is unbounded
