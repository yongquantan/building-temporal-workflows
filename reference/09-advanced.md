# Advanced: Schedules, Interceptors, Data Converters

Production features for cron-like scheduling, middleware chains, and encrypted payloads.

## Schedules

Schedules are Temporal's replacement for cron jobs. They start workflows on a recurring basis with built-in overlap handling.

### Creating a Schedule

```python
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleIntervalSpec,
    ScheduleSpec,
    ScheduleOverlapPolicy,
)
from datetime import timedelta

async def create_daily_schedule(client: Client):
    await client.create_schedule(
        "daily-report",
        Schedule(
            action=ScheduleActionStartWorkflow(
                "DailyReportWorkflow",
                args=["2024-01-01"],
                id="daily-report",
                task_queue="reports",
            ),
            spec=ScheduleSpec(
                intervals=[ScheduleIntervalSpec(every=timedelta(hours=24))],
            ),
            policy=ScheduleOverlapPolicy.SKIP,  # Skip if previous is still running
        ),
    )
```

### Overlap Policies

| Policy | Behavior |
|--------|----------|
| `SKIP` | Don't start new if previous is running |
| `BUFFER_ONE` | Buffer one pending, skip further |
| `BUFFER_ALL` | Buffer all pending executions |
| `CANCEL_OTHER` | Cancel running, start new |
| `TERMINATE_OTHER` | Terminate running, start new |
| `ALLOW_ALL` | Start new regardless (parallel) |

### Managing Schedules

```python
# List schedules
async for schedule in client.list_schedules():
    print(f"{schedule.id}: {schedule.info.num_actions} runs")

# Get handle
handle = client.get_schedule_handle("daily-report")

# Pause / unpause
await handle.pause("Maintenance window")
await handle.unpause()

# Trigger immediately
await handle.trigger()

# Update
desc = await handle.describe()
async def update_schedule(input):
    input.schedule.spec.intervals = [
        ScheduleIntervalSpec(every=timedelta(hours=12))
    ]
    return input
await handle.update(update_schedule)

# Delete
await handle.delete()
```

### Cron Expressions

```python
from temporalio.client import ScheduleSpec

spec = ScheduleSpec(
    cron_expressions=["0 9 * * MON-FRI"],  # Weekdays at 9 AM
)
```

## Interceptors

Interceptors are middleware that wrap workflow and activity execution. Use them for logging, tracing, auth, or metrics.

### Defining an Interceptor

```python
from temporalio.worker import (
    Interceptor,
    ExecuteWorkflowInput,
    ExecuteActivityInput,
    WorkflowInboundInterceptor,
    ActivityInboundInterceptor,
)

class LoggingInterceptor(Interceptor):
    """Log all workflow and activity executions."""

    def intercept_activity(self, next) -> ActivityInboundInterceptor:
        return LoggingActivityInterceptor(next)

    def workflow_interceptor_class(self, input) -> type[WorkflowInboundInterceptor] | None:
        return LoggingWorkflowInterceptor


class LoggingActivityInterceptor(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput):
        logger.info(f"Activity start: {input.fn.__name__}")
        try:
            result = await super().execute_activity(input)
            logger.info(f"Activity complete: {input.fn.__name__}")
            return result
        except Exception as e:
            logger.error(f"Activity failed: {input.fn.__name__}: {e}")
            raise


class LoggingWorkflowInterceptor(WorkflowInboundInterceptor):
    async def execute_workflow(self, input: ExecuteWorkflowInput):
        logger.info(f"Workflow start: {input.type}")
        try:
            result = await super().execute_workflow(input)
            logger.info(f"Workflow complete: {input.type}")
            return result
        except Exception as e:
            logger.error(f"Workflow failed: {input.type}: {e}")
            raise
```

### Registering Interceptors

```python
async with Worker(
    client,
    task_queue="my-queue",
    workflows=[MyWorkflow],
    activities=[my_activity],
    interceptors=[LoggingInterceptor()],
):
    await asyncio.Event().wait()
```

### OpenTelemetry Tracing

Temporal provides a built-in OpenTelemetry interceptor:

```python
from temporalio.contrib.opentelemetry import TracingInterceptor

interceptor = TracingInterceptor()

async with Worker(
    client,
    task_queue="my-queue",
    workflows=[MyWorkflow],
    activities=[my_activity],
    interceptors=[interceptor],
):
    ...
```

## Data Converters

Data converters control how workflow/activity arguments and results are serialized. The default uses JSON. Custom converters enable encryption, compression, or alternative serialization.

### Architecture

```
Application Data
      ↓
Payload Converter  (serialize/deserialize: Python ↔ Payload)
      ↓
Payload Codec      (transform: encrypt, compress, etc.)
      ↓
Wire / Storage
```

- **Payload Converter**: Handles serialization (JSON, Protobuf, etc.)
- **Payload Codec**: Transforms serialized payloads (encryption, compression)

### Encryption Codec

Encrypt all workflow data at rest:

```python
from temporalio.converter import PayloadCodec
from temporalio.api.common.v1 import Payload
from cryptography.fernet import Fernet

class EncryptionCodec(PayloadCodec):
    def __init__(self, key: bytes):
        self._fernet = Fernet(key)

    async def encode(self, payloads: list[Payload]) -> list[Payload]:
        return [
            Payload(
                metadata={
                    "encoding": b"binary/encrypted",
                    "encryption-key-id": b"default",
                },
                data=self._fernet.encrypt(p.SerializeToString()),
            )
            for p in payloads
        ]

    async def decode(self, payloads: list[Payload]) -> list[Payload]:
        result = []
        for p in payloads:
            if p.metadata.get("encoding") == b"binary/encrypted":
                decrypted = self._fernet.decrypt(p.data)
                decoded = Payload()
                decoded.ParseFromString(decrypted)
                result.append(decoded)
            else:
                result.append(p)
        return result
```

### Registering a Codec

```python
from temporalio.converter import DataConverter, DefaultPayloadConverter

key = Fernet.generate_key()

data_converter = DataConverter(
    payload_converter_class=DefaultPayloadConverter,
    payload_codec=EncryptionCodec(key),
)

client = await Client.connect(
    "localhost:7233",
    data_converter=data_converter,
)

# Worker must use the same converter
async with Worker(
    client,
    task_queue="my-queue",
    workflows=[MyWorkflow],
    activities=[my_activity],
):
    ...
```

### Codec Server

The Temporal Web UI can't decrypt payloads by default. A codec server provides an HTTP endpoint for on-demand decryption:

```python
from aiohttp import web
from temporalio.converter import PayloadCodec

async def decode_handler(request):
    body = await request.json()
    payloads = [Payload(**p) for p in body["payloads"]]
    decoded = await codec.decode(payloads)
    return web.json_response({
        "payloads": [{"metadata": dict(p.metadata), "data": p.data.decode()} for p in decoded]
    })

app = web.Application()
app.router.add_post("/decode", decode_handler)
# Configure Temporal Web UI to point to http://localhost:8888/decode
```

## Custom Search Attributes

Add queryable metadata to workflows for filtering in the Temporal UI and `client.list_workflows()`:

### Registering Search Attributes

```bash
# Register custom attributes (one-time setup)
temporal operator search-attribute create \
    --name CustomerId --type Keyword
temporal operator search-attribute create \
    --name OrderTotal --type Double
temporal operator search-attribute create \
    --name Priority --type Int
```

### Using Search Attributes in Workflows

```python
from temporalio.common import TypedSearchAttributes, SearchAttributeKey

# Define keys
CUSTOMER_ID = SearchAttributeKey.for_keyword("CustomerId")
ORDER_TOTAL = SearchAttributeKey.for_float("OrderTotal")

@workflow.defn
class OrderWorkflow:
    @workflow.run
    async def run(self, order: dict) -> dict:
        # Set search attributes when starting
        workflow.upsert_search_attributes([
            CUSTOMER_ID.value_set(order["customer_id"]),
            ORDER_TOTAL.value_set(order["total"]),
        ])

        # ... workflow logic ...
        return result
```

### Querying by Search Attributes

```python
# List workflows with filters
async for wf in client.list_workflows(
    'CustomerId = "cust-123" AND OrderTotal > 100.0'
):
    print(f"{wf.id}: {wf.status}")
```

## Key Takeaways

1. **Schedules** replace cron — built-in overlap handling, pause/resume, trigger-now
2. **Interceptors** are middleware — use for logging, tracing, auth, metrics
3. **Payload Codecs** encrypt data at rest — transparent to workflow/activity code
4. **Codec Server** enables Web UI to decrypt payloads on demand
5. **Search Attributes** make workflows queryable — filter by business-level metadata
