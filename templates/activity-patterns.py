"""
Activity Patterns: 6 Common Patterns

Copy and adapt these patterns for your activities.
"""

import asyncio
import logging
from datetime import timedelta
from typing import Dict, List, Any

from temporalio import activity

logger = logging.getLogger(__name__)


# ============================================================================
# Pattern 1: Simple Activity (Minimal)
# ============================================================================

@activity.defn
async def simple_activity(name: str) -> str:
    """
    Simplest activity: do work and return result.
    
    Args:
        name: Input parameter
    
    Returns:
        Result string
    """
    logger.info(f"Simple activity processing: {name}")
    
    # Do your work here
    result = f"Processed: {name}"
    
    return result


# ============================================================================
# Pattern 2: Activity with Error Handling
# ============================================================================

@activity.defn
async def activity_with_errors(data: str) -> str:
    """
    Activity that validates input and handles different error types.
    
    - Transient errors (network) → will be retried
    - Permanent errors (validation) → won't be retried
    """
    logger.info(f"Processing: {data}")
    
    try:
        # Validate input
        if not data:
            raise ValueError("Data cannot be empty")  # Won't retry
        
        # Do work that might have transient errors
        result = await call_external_service(data)
        
        return result
    
    except ValueError as e:
        # Permanent error - don't retry
        logger.error(f"Validation error: {e}")
        raise
    
    except ConnectionError as e:
        # Transient error - will retry
        logger.warning(f"Connection error: {e}")
        raise


async def call_external_service(data: str) -> str:
    """Simulated external service call."""
    await asyncio.sleep(0.1)
    return f"Service returned: {data}"


# ============================================================================
# Pattern 3: Long-Running Activity with Timeout Awareness
# ============================================================================

@activity.defn
async def long_running_activity(duration_seconds: int) -> str:
    """
    Activity that runs for a long time and respects cancellation.
    
    Important: Handle asyncio.CancelledError for graceful timeout handling.
    """
    info = activity.info()
    attempt = info.attempt
    
    logger.info(f"Starting long task (duration: {duration_seconds}s, attempt {attempt})")
    
    try:
        # Simulate long-running work
        # Use small sleep intervals to allow cancellation
        for i in range(duration_seconds):
            await asyncio.sleep(1)
            logger.debug(f"Progress: {i+1}/{duration_seconds}s")
        
        return f"Completed after {duration_seconds}s"
    
    except asyncio.CancelledError:
        # Activity was cancelled (timeout occurred)
        logger.warning(f"Task cancelled during execution (attempt {attempt})")
        
        # Cleanup if needed
        # - Save progress to database
        # - Release resources
        # - Close connections
        
        # Re-raise to signal timeout to workflow
        raise


# ============================================================================
# Pattern 4: Activity Aware of Retry Attempts
# ============================================================================

@activity.defn
async def retry_aware_activity(api_endpoint: str) -> str:
    """
    Activity that adjusts behavior based on retry attempt.
    
    Example: Use exponential backoff in activity for additional resilience.
    """
    info = activity.info()
    attempt = info.attempt
    activity_id = info.activity_id
    
    logger.info(f"Activity {activity_id}, attempt {attempt}")
    
    try:
        response = await call_api(api_endpoint)
        return response
    
    except Exception as e:
        if attempt >= 3:
            # Last attempt, give up
            logger.error(f"Failed after {attempt} attempts: {e}")
            raise
        
        # Intermediate attempt, log and let workflow retry
        logger.warning(f"Attempt {attempt} failed: {e}")
        raise


async def call_api(endpoint: str) -> str:
    """Simulated API call that might fail."""
    await asyncio.sleep(0.1)
    return f"API response from {endpoint}"


# ============================================================================
# Pattern 5: Batch Processing with Partial Failures
# ============================================================================

@activity.defn
async def batch_process(items: List[str]) -> Dict[str, Any]:
    """
    Process multiple items, tracking successes and failures separately.
    
    Returns both successful and failed results.
    """
    results = {
        "success": [],
        "failed": [],
    }
    
    for item in items:
        try:
            result = await process_item(item)
            results["success"].append({
                "item": item,
                "result": result,
            })
        except Exception as e:
            results["failed"].append({
                "item": item,
                "error": str(e),
            })
    
    if results["failed"]:
        logger.warning(f"Failed to process {len(results['failed'])} items")
    
    return results


async def process_item(item: str) -> str:
    """Process a single item."""
    await asyncio.sleep(0.1)
    return f"Processed: {item}"


# ============================================================================
# Pattern 6: Status Polling (Wait Until Ready)
# ============================================================================

@activity.defn
async def poll_until_ready(job_id: str, maximum_attempts: int = 10) -> str:
    """
    Poll external system until job completes.
    
    Useful for: waiting for async jobs, checking deployment status, etc.
    """
    info = activity.info()
    attempt = info.attempt
    
    logger.info(f"Polling job {job_id} (attempt {attempt})")
    
    for poll_attempt in range(maximum_attempts):
        try:
            status = await check_job_status(job_id)
            
            if status == "complete":
                logger.info(f"Job {job_id} completed")
                return f"Job result for {job_id}"
            
            elif status == "failed":
                logger.error(f"Job {job_id} failed")
                raise RuntimeError(f"Job {job_id} failed")
            
            else:
                # Still running
                logger.debug(f"Job still running (poll {poll_attempt + 1}/{maximum_attempts})")
                
                if poll_attempt < maximum_attempts - 1:
                    # Wait before next poll
                    await asyncio.sleep(5)
        
        except Exception as e:
            if poll_attempt < maximum_attempts - 1:
                logger.warning(f"Poll failed: {e}, retrying...")
                await asyncio.sleep(5)
            else:
                logger.error(f"Polling timeout for job {job_id}")
                raise TimeoutError(f"Job polling timeout: {job_id}")


async def check_job_status(job_id: str) -> str:
    """Check status of external job."""
    # Simulated check
    await asyncio.sleep(0.1)
    return "running"  # or "complete" or "failed"


# ============================================================================
# How to use these patterns:
# ============================================================================
#
# 1. Copy pattern to your activities.py
# 2. Adapt the names and logic to your use case
# 3. Register in worker.py:
#    async with Worker(
#        client,
#        task_queue="my-queue",
#        activities=[
#            simple_activity,
#            activity_with_errors,
#            long_running_activity,
#            retry_aware_activity,
#            batch_process,
#            poll_until_ready,
#        ],
#    ):
#        ...
# 4. Call from workflows:
#    result = await workflow.execute_activity(
#        simple_activity,
#        args=["test"],
#        schedule_to_close_timeout=timedelta(seconds=30),
#    )
#
# ============================================================================
# Testing these activities:
# ============================================================================
#
# import pytest
#
# @pytest.mark.asyncio
# async def test_simple_activity():
#     result = await simple_activity("test")
#     assert result == "Processed: test"
#
# @pytest.mark.asyncio
# async def test_error_handling():
#     with pytest.raises(ValueError):
#         await activity_with_errors("")  # Empty string raises ValueError
#
# @pytest.mark.asyncio
# async def test_batch_process():
#     result = await batch_process(["a", "b", "c"])
#     assert len(result["success"]) > 0
#
# See reference/activities-101.md for more testing patterns
