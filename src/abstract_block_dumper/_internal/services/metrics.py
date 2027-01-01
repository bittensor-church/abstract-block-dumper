"""
Optional Prometheus metrics for block dumper.

Metrics are only available if prometheus_client is installed.
Install with: pip install abstract-block-dumper[prometheus]
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Self

import structlog

if TYPE_CHECKING:
    from types import TracebackType

logger = structlog.get_logger(__name__)

# Conditional import - metrics only work if prometheus_client is installed
try:
    from prometheus_client import Counter, Gauge, Histogram

    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False


# Define no-op placeholders when prometheus is not available
BLOCKS_PROCESSED = None
TASKS_SUBMITTED = None
CURRENT_BLOCK = None
BACKFILL_PROGRESS = None
BACKFILL_FROM_BLOCK = None
BACKFILL_TO_BLOCK = None
BLOCK_PROCESSING_TIME = None
# Task-level metrics
TASK_EXECUTIONS = None
TASK_EXECUTION_TIME = None
TASK_RETRIES = None
# Business/observability metrics
BLOCK_LAG = None  # How far behind the chain head
PENDING_TASKS = None  # Current pending tasks count
REGISTERED_TASKS = None  # Number of registered task types
ARCHIVE_NETWORK_USAGE = None  # Counter for archive network fallback
TASKS_RECOVERED = None  # Counter for stuck attempts re-dispatched by the reconciliation sweep
TASK_LEASES_EXPIRED = None  # Counter for claimed attempts whose worker died or timed out
MESSAGES_EXPIRED = None  # Counter for block task messages a worker discarded past their TTL
INFLIGHT_TASKS = None  # Attempts of a throttled queue sent and not finished
QUEUE_MESSAGES = None  # Messages waiting in a BlockDumper queue on the broker
QUEUE_CONSUMERS = None  # Consumers of a BlockDumper queue, where the broker reports them
TASKS_GIVEN_UP = None  # Attempts that will not be retried again
THROTTLED = None  # Backfill or lookback submissions held back by a queue's throttle
ENDPOINT_READS = None  # Chain reads an endpoint of an endpoint pool finished
ENDPOINT_FAILURES = None  # Chain reads an endpoint of an endpoint pool failed

if PROMETHEUS_AVAILABLE:
    BLOCKS_PROCESSED = Counter(  # type: ignore
        "block_dumper_blocks_processed_total",
        "Total blocks processed",
        # mode: 'realtime' or 'backfill'. source: the chain head the blocks were read
        # from ('latest' or 'finalized'), which advance independently of each other.
        ["mode", "source"],
    )
    TASKS_SUBMITTED = Counter(  # type: ignore
        "block_dumper_tasks_submitted_total",
        "Total tasks submitted to Celery",
        ["task_name"],
    )
    CURRENT_BLOCK = Gauge(  # type: ignore
        "block_dumper_current_block",
        "Current block being processed",
        ["mode", "source"],
    )
    BACKFILL_PROGRESS = Gauge(  # type: ignore
        "block_dumper_backfill_progress_percent",
        "Backfill progress percentage",
    )
    BACKFILL_FROM_BLOCK = Gauge(  # type: ignore
        "block_dumper_backfill_from_block",
        "Backfill starting block number",
    )
    BACKFILL_TO_BLOCK = Gauge(  # type: ignore
        "block_dumper_backfill_to_block",
        "Backfill target block number",
    )
    BLOCK_PROCESSING_TIME = Histogram(  # type: ignore
        "block_dumper_block_processing_seconds",
        "Time spent processing each block",
        ["mode", "source"],
    )
    # Task-level metrics
    TASK_EXECUTIONS = Counter(  # type: ignore
        "block_dumper_task_executions_total",
        "Total task executions by status",
        ["task_name", "status"],  # status: 'success', 'failed'
    )
    TASK_EXECUTION_TIME = Histogram(  # type: ignore
        "block_dumper_task_execution_seconds",
        "Time spent executing each task",
        ["task_name"],
        buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0),
    )
    TASK_RETRIES = Counter(  # type: ignore
        "block_dumper_task_retries_total",
        "Total task retry attempts",
        ["task_name"],
    )
    # Business/observability metrics
    BLOCK_LAG = Gauge(  # type: ignore
        "block_dumper_block_lag",
        "Number of blocks behind the chain head",
        ["mode", "source"],
    )
    PENDING_TASKS = Gauge(  # type: ignore
        "block_dumper_pending_tasks",
        "Current number of pending tasks in queue",
    )
    REGISTERED_TASKS = Gauge(  # type: ignore
        "block_dumper_registered_tasks",
        "Number of registered task types",
    )
    ARCHIVE_NETWORK_USAGE = Counter(  # type: ignore
        "block_dumper_archive_network_requests_total",
        "Total requests using archive network",
    )
    TASKS_RECOVERED = Counter(  # type: ignore
        "block_dumper_tasks_recovered_total",
        "Stuck task attempts re-dispatched by the reconciliation sweep",
        ["task_name", "previous_status"],
    )
    TASK_LEASES_EXPIRED = Counter(  # type: ignore
        "block_dumper_task_lease_expired_total",
        "Claimed task attempts whose lease passed before the worker recorded a result",
        ["task_name"],
    )
    TASKS_GIVEN_UP = Counter(  # type: ignore
        "block_dumper_tasks_given_up_total",
        "Task attempts given up for good: no attempts left, block too old, or by hand",
        ["task_name", "reason"],
    )
    QUEUE_MESSAGES = Gauge(  # type: ignore
        "block_dumper_queue_messages",
        "Messages waiting in a BlockDumper queue on the broker",
        ["queue"],
    )
    QUEUE_CONSUMERS = Gauge(  # type: ignore
        "block_dumper_queue_consumers",
        "Consumers of a BlockDumper queue",
        ["queue"],
    )
    INFLIGHT_TASKS = Gauge(  # type: ignore
        "block_dumper_inflight_tasks",
        "Attempts of a throttled queue that were sent and have not finished",
        ["queue"],
    )
    THROTTLED = Counter(  # type: ignore
        "block_dumper_throttled_total",
        "Backfill (waits) and lookback (skipped blocks) submissions held back by a queue throttle",
        ["queue", "mode"],
    )
    MESSAGES_EXPIRED = Counter(  # type: ignore
        "block_dumper_messages_expired_total",
        "Block task messages a worker discarded unexecuted because their message TTL passed",
        ["queue"],
    )
    ENDPOINT_READS = Counter(  # type: ignore
        "block_dumper_chain_endpoint_reads_total",
        "Chain reads an endpoint of an endpoint pool finished",
        # endpoint: the endpoint's role in the pool ('main', 'backup-1', ...), never its URL.
        ["pool", "endpoint"],
    )
    ENDPOINT_FAILURES = Counter(  # type: ignore
        "block_dumper_chain_endpoint_failures_total",
        "Chain reads an endpoint of an endpoint pool failed, each starting a cooldown of the endpoint",
        # failure: 'timeout', 'refused', 'connection', 'error_answer' or 'behind'.
        ["pool", "endpoint", "failure"],
    )


def increment_blocks_processed(mode: str, *, source: str) -> None:
    """Increment the blocks processed counter for one chain head."""
    if PROMETHEUS_AVAILABLE and BLOCKS_PROCESSED is not None:
        BLOCKS_PROCESSED.labels(mode=mode, source=source).inc()


def increment_endpoint_reads(pool: str, endpoint: str) -> None:
    """Count a chain read an endpoint of `pool` finished."""
    if PROMETHEUS_AVAILABLE and ENDPOINT_READS is not None:
        ENDPOINT_READS.labels(pool=pool, endpoint=endpoint).inc()


def increment_endpoint_failures(pool: str, endpoint: str, failure: str) -> None:
    """Count a chain read an endpoint of `pool` failed."""
    if PROMETHEUS_AVAILABLE and ENDPOINT_FAILURES is not None:
        ENDPOINT_FAILURES.labels(pool=pool, endpoint=endpoint, failure=failure).inc()


def increment_tasks_submitted(task_name: str) -> None:
    """Increment the tasks submitted counter."""
    if PROMETHEUS_AVAILABLE and TASKS_SUBMITTED is not None:
        TASKS_SUBMITTED.labels(task_name=task_name).inc()


def set_current_block(mode: str, block_number: int, *, source: str) -> None:
    """Set the current block being processed for one chain head."""
    if PROMETHEUS_AVAILABLE and CURRENT_BLOCK is not None:
        CURRENT_BLOCK.labels(mode=mode, source=source).set(block_number)


def set_backfill_progress(from_block: int, to_block: int, current_block: int) -> None:
    """Set backfill progress metrics."""
    if not PROMETHEUS_AVAILABLE:
        return

    if BACKFILL_FROM_BLOCK is not None:
        BACKFILL_FROM_BLOCK.set(from_block)
    if BACKFILL_TO_BLOCK is not None:
        BACKFILL_TO_BLOCK.set(to_block)

    if BACKFILL_PROGRESS is not None:
        total_blocks = to_block - from_block
        if total_blocks > 0:
            processed = current_block - from_block
            progress = (processed / total_blocks) * 100
            BACKFILL_PROGRESS.set(progress)


def set_block_lag(mode: str, lag: int, *, source: str) -> None:
    """Set the current block lag (distance from chain head) for one chain head."""
    if PROMETHEUS_AVAILABLE and BLOCK_LAG is not None:
        BLOCK_LAG.labels(mode=mode, source=source).set(lag)


def set_pending_tasks(count: int) -> None:
    """Set the current number of pending tasks."""
    if PROMETHEUS_AVAILABLE and PENDING_TASKS is not None:
        PENDING_TASKS.set(count)


def set_registered_tasks(count: int) -> None:
    """Set the number of registered task types."""
    if PROMETHEUS_AVAILABLE and REGISTERED_TASKS is not None:
        REGISTERED_TASKS.set(count)


def increment_archive_network_usage() -> None:
    """Increment the archive network usage counter."""
    if PROMETHEUS_AVAILABLE and ARCHIVE_NETWORK_USAGE is not None:
        ARCHIVE_NETWORK_USAGE.inc()


def record_task_execution(task_name: str, status: str) -> None:
    """Record a task execution with status (success/failed)."""
    if PROMETHEUS_AVAILABLE and TASK_EXECUTIONS is not None:
        TASK_EXECUTIONS.labels(task_name=task_name, status=status).inc()


def record_task_retry(task_name: str) -> None:
    """Record a task retry attempt."""
    if PROMETHEUS_AVAILABLE and TASK_RETRIES is not None:
        TASK_RETRIES.labels(task_name=task_name).inc()


def record_task_recovered(task_name: str, previous_status: str) -> None:
    """Record a stuck task attempt re-dispatched by the reconciliation sweep."""
    if PROMETHEUS_AVAILABLE and TASKS_RECOVERED is not None:
        TASKS_RECOVERED.labels(task_name=task_name, previous_status=previous_status).inc()


def record_task_lease_expired(task_name: str) -> None:
    """Record a claimed attempt found RUNNING after its lease passed."""
    if PROMETHEUS_AVAILABLE and TASK_LEASES_EXPIRED is not None:
        TASK_LEASES_EXPIRED.labels(task_name=task_name).inc()


def record_task_given_up(task_name: str, reason: str) -> None:
    """Record an attempt that will not be retried again."""
    if PROMETHEUS_AVAILABLE and TASKS_GIVEN_UP is not None:
        TASKS_GIVEN_UP.labels(task_name=task_name, reason=reason).inc()


def set_queue_messages(queue: str, count: int) -> None:
    """Set how many messages wait in a BlockDumper queue."""
    if PROMETHEUS_AVAILABLE and QUEUE_MESSAGES is not None:
        QUEUE_MESSAGES.labels(queue=queue).set(count)


def set_queue_consumers(queue: str, count: int) -> None:
    """Set how many consumers read a BlockDumper queue."""
    if PROMETHEUS_AVAILABLE and QUEUE_CONSUMERS is not None:
        QUEUE_CONSUMERS.labels(queue=queue).set(count)


def set_inflight_tasks(queue: str, count: int) -> None:
    """Set how many attempts of a throttled queue are in flight."""
    if PROMETHEUS_AVAILABLE and INFLIGHT_TASKS is not None:
        INFLIGHT_TASKS.labels(queue=queue).set(count)


def record_throttled(queue: str, mode: str) -> None:
    """Record a submission held back by a queue throttle; mode is 'backfill' or 'lookback'."""
    if PROMETHEUS_AVAILABLE and THROTTLED is not None:
        THROTTLED.labels(queue=queue, mode=mode).inc()


def record_message_expired(queue: str) -> None:
    """Record a block task message discarded by a worker after its message TTL."""
    if PROMETHEUS_AVAILABLE and MESSAGES_EXPIRED is not None:
        MESSAGES_EXPIRED.labels(queue=queue).inc()


def observe_task_execution_time(task_name: str, duration: float) -> None:
    """Record task execution duration in seconds."""
    if PROMETHEUS_AVAILABLE and TASK_EXECUTION_TIME is not None:
        TASK_EXECUTION_TIME.labels(task_name=task_name).observe(duration)


class TaskExecutionTimer:
    """Context manager for timing task execution."""

    def __init__(self, task_name: str) -> None:
        self.task_name = task_name
        self._timer: Any = None

    def __enter__(self) -> Self:
        if PROMETHEUS_AVAILABLE and TASK_EXECUTION_TIME is not None:
            self._timer = TASK_EXECUTION_TIME.labels(task_name=self.task_name).time()
            self._timer.__enter__()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._timer is not None:
            self._timer.__exit__(exc_type, exc_val, exc_tb)


class BlockProcessingTimer:
    """Context manager for timing block processing."""

    def __init__(self, mode: str, *, source: str) -> None:
        self.mode = mode
        self.source = source
        self._timer: Any = None

    def __enter__(self) -> Self:
        if PROMETHEUS_AVAILABLE and BLOCK_PROCESSING_TIME is not None:
            self._timer = BLOCK_PROCESSING_TIME.labels(mode=self.mode, source=self.source).time()
            self._timer.__enter__()  # Start the timer
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._timer is not None:
            self._timer.__exit__(exc_type, exc_val, exc_tb)
