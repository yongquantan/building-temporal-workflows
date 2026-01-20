# Common Patterns: Real-World Examples

Production-ready patterns for ETL, approval workflows, data validation, and more.

## Pattern 1: ETL Pipeline

Extract, Transform, Load workflow with validation:

```python
from dataclasses import dataclass
from temporalio import workflow, activity
from datetime import timedelta
from typing import Dict, List

# Model
@dataclass
class ETLConfig:
    source_path: str
    destination_path: str
    schema_version: str

# Activities
@activity.defn
async def extract_data(source: str) -> Dict:
    """Extract data from source."""
    logger.info(f"Extracting from {source}")
    # Call S3, API, etc.
    return {"rows": 1000, "columns": 5}

@activity.defn
async def validate_schema(data: Dict, schema: str) -> bool:
    """Validate data against schema."""
    logger.info(f"Validating {len(data)} rows")
    if len(data) == 0:
        raise ValueError("No data to validate")
    return True

@activity.defn
async def transform_data(data: Dict) -> Dict:
    """Transform data."""
    logger.info("Transforming data")
    # Apply transformations
    return {"cleaned_rows": data.get("rows", 0)}

@activity.defn
async def load_data(data: Dict, destination: str) -> str:
    """Load data to destination."""
    logger.info(f"Loading to {destination}")
    return f"Loaded {data.get('cleaned_rows', 0)} rows"

# Workflow
@workflow.defn
class ETLWorkflow:
    @workflow.run
    async def run(self, config: ETLConfig) -> Dict[str, str]:
        """Execute ETL pipeline."""
        results = {}
        
        try:
            # Extract
            data = await workflow.execute_activity(
                extract_data,
                args=[config.source_path],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
            results["extract"] = str(data)
            
            # Validate
            valid = await workflow.execute_activity(
                validate_schema,
                args=[data, config.schema_version],
                schedule_to_close_timeout=timedelta(minutes=2),
            )
            results["validate"] = "passed" if valid else "failed"
            
            # Transform
            transformed = await workflow.execute_activity(
                transform_data,
                args=[data],
                schedule_to_close_timeout=timedelta(minutes=10),
            )
            results["transform"] = str(transformed)
            
            # Load
            loaded = await workflow.execute_activity(
                load_data,
                args=[transformed, config.destination_path],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
            results["load"] = loaded
            
        except Exception as e:
            logger.error(f"ETL pipeline failed: {e}")
            results["error"] = str(e)
        
        return results
```

## Pattern 2: Approval Workflow

Multi-level approval with human intervention:

```python
from dataclasses import dataclass
from temporalio import workflow, activity
from datetime import timedelta

@dataclass
class ApprovalRequest:
    request_id: str
    amount: float
    description: str
    requester: str

# Activities
@activity.defn
async def notify_manager(request: ApprovalRequest) -> None:
    """Send approval request to manager."""
    logger.info(f"Notifying manager for request {request.request_id}")
    # Send email, Slack, etc.

@activity.defn
async def wait_for_approval(request_id: str, timeout_minutes: int = 24*60) -> bool:
    """Wait for approval (would be triggered by webhook/signal)."""
    logger.info(f"Waiting for approval on {request_id}")
    # In real system, this would use workflow signals/queries
    await asyncio.sleep(1)  # Simplified
    return True  # Assume approved

@activity.defn
async def execute_request(request: ApprovalRequest) -> str:
    """Execute the approved request."""
    logger.info(f"Executing request {request.request_id}")
    # Process the request
    return f"Request {request.request_id} executed"

@activity.defn
async def notify_rejection(request: ApprovalRequest) -> None:
    """Notify requester of rejection."""
    logger.info(f"Notifying rejection for {request.request_id}")
    # Send email, etc.

# Workflow
@workflow.defn
class ApprovalWorkflow:
    @workflow.run
    async def run(self, request: ApprovalRequest) -> Dict[str, str]:
        """Execute approval workflow."""
        
        # Notify manager
        await workflow.execute_activity(
            notify_manager,
            args=[request],
            schedule_to_close_timeout=timedelta(minutes=5),
        )
        
        # Wait for approval
        approved = await workflow.execute_activity(
            wait_for_approval,
            args=[request.request_id],
            schedule_to_close_timeout=timedelta(hours=24),
        )
        
        if approved:
            # Execute request
            result = await workflow.execute_activity(
                execute_request,
                args=[request],
                schedule_to_close_timeout=timedelta(hours=1),
            )
            return {"status": "approved", "result": result}
        else:
            # Notify rejection
            await workflow.execute_activity(
                notify_rejection,
                args=[request],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
            return {"status": "rejected"}
```

## Pattern 3: Data Validation

Complex validation with multiple checks:

```python
from dataclasses import dataclass
from typing import Dict, List

@dataclass
class ValidationResult:
    valid: bool
    errors: List[str]

# Activities for different validations
@activity.defn
async def check_schema(data: Dict) -> ValidationResult:
    """Validate schema."""
    errors = []
    required_fields = ["name", "email", "age"]
    
    for field in required_fields:
        if field not in data:
            errors.append(f"Missing field: {field}")
    
    return ValidationResult(valid=len(errors) == 0, errors=errors)

@activity.defn
async def check_types(data: Dict) -> ValidationResult:
    """Validate types."""
    errors = []
    
    if not isinstance(data.get("email"), str):
        errors.append("Email must be string")
    if not isinstance(data.get("age"), int):
        errors.append("Age must be integer")
    
    return ValidationResult(valid=len(errors) == 0, errors=errors)

@activity.defn
async def check_ranges(data: Dict) -> ValidationResult:
    """Validate value ranges."""
    errors = []
    
    age = data.get("age")
    if age and not (0 <= age <= 150):
        errors.append("Age out of range")
    
    return ValidationResult(valid=len(errors) == 0, errors=errors)

@activity.defn
async def store_valid_data(data: Dict) -> str:
    """Store validated data."""
    logger.info(f"Storing data for {data.get('name')}")
    return f"Stored: {data['name']}"

# Workflow: Execute validation checks in parallel, then process if valid
@workflow.defn
class ValidationWorkflow:
    @workflow.run
    async def run(self, data: Dict) -> Dict:
        """Execute validation workflow."""
        
        # Run all validations in parallel
        schema_check = workflow.execute_activity(
            check_schema,
            args=[data],
            schedule_to_close_timeout=timedelta(seconds=10),
        )
        type_check = workflow.execute_activity(
            check_types,
            args=[data],
            schedule_to_close_timeout=timedelta(seconds=10),
        )
        range_check = workflow.execute_activity(
            check_ranges,
            args=[data],
            schedule_to_close_timeout=timedelta(seconds=10),
        )
        
        # Wait for all checks
        results = await asyncio.gather(schema_check, type_check, range_check)
        
        # Collect errors
        all_errors = []
        for result in results:
            all_errors.extend(result.errors)
        
        if all_errors:
            return {
                "valid": False,
                "errors": all_errors,
            }
        
        # All valid, store data
        stored = await workflow.execute_activity(
            store_valid_data,
            args=[data],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        
        return {
            "valid": True,
            "result": stored,
        }
```

## Pattern 4: Batch Processing with Checkpointing

Process items with failure recovery:

```python
from dataclasses import dataclass, field
from typing import List

@dataclass
class BatchJob:
    job_id: str
    items: List[str]
    checkpoint: Dict[str, str] = field(default_factory=dict)

@activity.defn
async def process_item(item: str) -> str:
    """Process single item."""
    logger.info(f"Processing {item}")
    await asyncio.sleep(1)  # Simulate work
    return f"Processed: {item}"

@activity.defn
async def save_checkpoint(job_id: str, checkpoint: Dict) -> None:
    """Save progress to database."""
    logger.info(f"Saving checkpoint for {job_id}")
    # Save to database for recovery

# Workflow: Process batch with checkpointing
@workflow.defn
class BatchProcessingWorkflow:
    @workflow.run
    async def run(self, job: BatchJob) -> Dict:
        """Process batch with checkpointing."""
        results = {}
        checkpoint = job.checkpoint or {}
        
        for item in job.items:
            # Skip already processed items
            if item in checkpoint:
                logger.info(f"Skipping {item} (already processed)")
                results[item] = checkpoint[item]
                continue
            
            try:
                # Process item
                result = await workflow.execute_activity(
                    process_item,
                    args=[item],
                    schedule_to_close_timeout=timedelta(minutes=5),
                )
                results[item] = result
                
                # Update checkpoint
                checkpoint[item] = result
                
                # Save progress
                await workflow.execute_activity(
                    save_checkpoint,
                    args=[job.job_id, checkpoint],
                    schedule_to_close_timeout=timedelta(seconds=10),
                )
            
            except Exception as e:
                logger.error(f"Failed to process {item}: {e}")
                results[item] = f"Failed: {e}"
        
        return {
            "job_id": job.job_id,
            "results": results,
            "checkpoint": checkpoint,
        }
```

## Pattern 5: Fan-Out/Fan-In (Parallel Then Join)

Split work across parallel tasks, then join results:

```python
from typing import List
import asyncio

@activity.defn
async def parallel_work(task_id: str) -> str:
    """Do work for a single task."""
    logger.info(f"Working on {task_id}")
    await asyncio.sleep(1)
    return f"Result: {task_id}"

@activity.defn
async def aggregate_results(results: List[str]) -> str:
    """Aggregate parallel results."""
    logger.info(f"Aggregating {len(results)} results")
    return f"Aggregated: {', '.join(results)}"

@workflow.defn
class FanOutFanInWorkflow:
    @workflow.run
    async def run(self, task_ids: List[str]) -> str:
        """Fan out, then fan in."""
        
        # Fan out: Execute all tasks in parallel
        futures = [
            workflow.execute_activity(
                parallel_work,
                args=[task_id],
                schedule_to_close_timeout=timedelta(minutes=5),
            )
            for task_id in task_ids
        ]
        
        # Fan in: Wait for all results
        results = await asyncio.gather(*futures)
        
        # Aggregate
        final = await workflow.execute_activity(
            aggregate_results,
            args=[results],
            schedule_to_close_timeout=timedelta(seconds=30),
        )
        
        return final
```

## Pattern 6: Periodic Retry with Backoff

Implement custom retry logic within a workflow:

```python
from datetime import timedelta

@activity.defn
async def flaky_activity(name: str) -> str:
    """Activity that sometimes fails."""
    if random.random() < 0.7:  # 70% failure
        raise RuntimeError(f"Failed: {name}")
    return f"Success: {name}"

@workflow.defn
class CustomRetryWorkflow:
    @workflow.run
    async def run(self, name: str) -> str:
        """Execute with custom retry logic."""
        
        max_retries = 5
        delay = timedelta(seconds=1)
        
        for attempt in range(max_retries):
            try:
                result = await workflow.execute_activity(
                    flaky_activity,
                    args=[name],
                    schedule_to_close_timeout=timedelta(seconds=10),
                )
                return result
            
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.info(f"Attempt {attempt + 1} failed, retrying in {delay}")
                    # Wait before retry
                    await asyncio.sleep(delay.total_seconds())
                    # Exponential backoff
                    delay = timedelta(seconds=delay.total_seconds() * 2)
                else:
                    logger.error(f"All {max_retries} attempts failed")
                    raise
```

## Key Patterns Summary

| Pattern | Use Case | Complexity |
|---------|----------|-----------|
| ETL | Data pipelines | Medium |
| Approval | Human workflows | Medium |
| Validation | Multi-check workflows | Medium |
| Batch + Checkpoint | Large data processing | High |
| Fan-Out/Fan-In | Parallel then join | Medium |
| Custom Retry | Special retry logic | Low |

See `SKILL.md` for quick reference or `error-handling.md` for advanced error patterns.
