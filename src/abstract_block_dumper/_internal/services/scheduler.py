import math
import time
from typing import Protocol, cast

import structlog
from django.conf import settings

import abstract_block_dumper._internal.dal.django_dal as abd_dal
from abstract_block_dumper._internal.dal.db_connections import close_stale_connections
from abstract_block_dumper._internal.dal.dumper_registry import dumper_registry
from abstract_block_dumper._internal.dal.memory_registry import RegistryItem
from abstract_block_dumper._internal.numeric import is_non_negative_integer, is_positive_number
from abstract_block_dumper._internal.providers.bittensor_client import (
    DEFAULT_READ_TIMEOUT_SECONDS,
    BittensorConnectionClient,
    bittensor_connection_client_factory,
)
from abstract_block_dumper._internal.providers.head_watch import HEAD_STALL_SECONDS, MAX_HEAD_LAG_BLOCKS
from abstract_block_dumper._internal.services.block_processor import BaseBlockProcessor, block_processor_factory
from abstract_block_dumper._internal.services.block_source import BlockSource
from abstract_block_dumper._internal.services.metrics import (
    BlockProcessingTimer,
    increment_blocks_processed,
    set_block_lag,
    set_current_block,
    set_registered_tasks,
)
from abstract_block_dumper._internal.services.queue_monitor import QueueMonitor
from abstract_block_dumper._internal.services.reconciler import QueueReconciler, queue_reconciler_factory
from abstract_block_dumper._internal.services.recovery_settings import (
    DEFAULT_STALE_TASK_SWEEP_BATCH_SIZE,
    DEFAULT_STALE_TASK_SWEEP_INTERVAL_SECONDS,
    DEFAULT_STALE_TASK_TIMEOUT_SECONDS,
    stale_task_settings,
)
from abstract_block_dumper._internal.services.window_backfiller import WindowBackfiller

logger = structlog.get_logger(__name__)
_UNSET = object()


class BlockStateResolver(Protocol):
    """Protocol defining the interface for block state resolvers."""

    def get_starting_block(self, block_source: BlockSource, registry_items: list[RegistryItem]) -> int:
        """Determine which block to start processing from for one chain head."""
        ...


class DefaultBlockStateResolver:
    """Default implementation that reads from settings and database."""

    def __init__(self, bittensor_client: BittensorConnectionClient) -> None:
        self.bittensor_client = bittensor_client

    def get_starting_block(self, block_source: BlockSource, registry_items: list[RegistryItem]) -> int:
        start_setting = getattr(settings, "BLOCK_DUMPER_START_FROM_BLOCK", None)
        if start_setting == "current":
            return block_source.get_block(self.bittensor_client)
        if isinstance(start_setting, int):
            return start_setting

        # Default: resume from this head's own attempts, or from this head's current block.
        # Both reads stay inside one chain head: the latest head runs ahead of the finalized
        # one, so a shared starting point would put finalized tasks past blocks that are
        # already produced but not yet finalized, and they would never be processed.
        executable_paths = [registry_item.executable_path for registry_item in registry_items]
        latest_executed = abd_dal.get_the_latest_executed_block_number(executable_paths=executable_paths)
        return latest_executed or block_source.get_block(self.bittensor_client)


class TaskScheduler:
    def __init__(
        self,
        block_processor: BaseBlockProcessor,
        bittensor_client: BittensorConnectionClient,
        state_resolver: BlockStateResolver,
        poll_interval: int,
        window_backfiller: WindowBackfiller,
        lookback_enabled: bool = True,
        stale_task_timeout: float | None = DEFAULT_STALE_TASK_TIMEOUT_SECONDS,
        stale_task_sweep_interval: float = DEFAULT_STALE_TASK_SWEEP_INTERVAL_SECONDS,
        stale_task_batch_size: int = DEFAULT_STALE_TASK_SWEEP_BATCH_SIZE,
        queue_monitor: QueueMonitor | None = None,
        queue_reconciler: QueueReconciler | None = None,
    ) -> None:
        self.block_processor = block_processor
        self.poll_interval = poll_interval
        self.bittensor_client = bittensor_client
        self.state_resolver = state_resolver
        self.last_processed_blocks: dict[BlockSource, int] = {}
        self.observed_blocks: dict[BlockSource, int] = {}
        self.is_running = False
        self.window_backfiller = window_backfiller
        self.lookback_enabled = lookback_enabled
        self.stale_task_timeout = stale_task_timeout
        self.stale_task_sweep_interval = stale_task_sweep_interval
        self.stale_task_batch_size = stale_task_batch_size
        self.queue_monitor = queue_monitor
        self.queue_reconciler = queue_reconciler
        self._last_reconcile_at: float | None = None

    def start(self) -> None:
        self.is_running = True

        registry_functions = self.block_processor.registry.get_functions()
        registered_tasks_count = len(registry_functions)
        task_groups = self._group_by_block_source(registry_functions)
        self.last_processed_blocks = {}
        for block_source, registry_items in task_groups.items():
            self._ensure_starting_block(block_source, registry_items)
        set_registered_tasks(registered_tasks_count)

        logger.info(
            "TaskScheduler started",
            last_processed_blocks={
                block_source.name: block_number for block_source, block_number in self.last_processed_blocks.items()
            },
            registry_functions=registered_tasks_count,
        )

        while self.is_running:
            try:
                close_stale_connections()
                for block_source, registry_items in task_groups.items():
                    self._poll_block_source(block_source, registry_items)

                self._report_block_lag()
                self._maybe_reconcile_stuck_tasks()
                time.sleep(self.poll_interval)

            except KeyboardInterrupt:
                logger.info("TaskScheduler stopping due to KeyboardInterrupt.")
                self.stop()
                break
            except Exception:
                logger.exception("Error in TaskScheduler loop")
                time.sleep(self.poll_interval)

    def _ensure_starting_block(self, block_source: BlockSource, registry_items: list[RegistryItem]) -> bool:
        """
        Resolve this head's starting block once, and report whether it is known.

        Resolving can read the chain - `BLOCK_DUMPER_START_FROM_BLOCK='current'`, or a head
        with no stored attempts - so it fails the same way a poll does. A head that cannot be
        resolved stays pending and is retried on the next poll instead of aborting startup for
        the heads that are healthy.
        """
        if block_source in self.last_processed_blocks:
            return True

        try:
            starting_block = self.state_resolver.get_starting_block(block_source, registry_items)
        except Exception:
            logger.exception("Error resolving starting block", block_source=block_source.name)
            return False
        self.last_processed_blocks[block_source] = starting_block
        self.bittensor_client.seed_head(starting_block, finalized=block_source.finalized)
        return True

    def _poll_block_source(self, block_source: BlockSource, registry_items: list[RegistryItem]) -> None:
        """
        Advance one chain head by a single poll.

        Failures stay inside the head that caused them: a head whose read or processing
        raises loses only its own turn, so an unhealthy one (eg. one whose blocks fail to
        process) cannot starve the heads that are still healthy. A read that stalls or compares
        across endpoints blocks this thread, and every head with it, for at most
        `3 * BLOCK_DUMPER_RPC_TIMEOUT` (plus refusal waits on the primary read).
        """
        if not self._ensure_starting_block(block_source, registry_items):
            return

        try:
            current_block = block_source.get_block(self.bittensor_client)
            self.observed_blocks[block_source] = current_block

            if current_block <= self.last_processed_blocks[block_source]:
                return

            with BlockProcessingTimer(mode="realtime", source=block_source.name):
                self.block_processor.process_block(current_block, registry_items=registry_items)

            self._fill_lookback(current_block, registry_items=registry_items)

            set_current_block("realtime", current_block, source=block_source.name)
            increment_blocks_processed("realtime", source=block_source.name)
            self.last_processed_blocks[block_source] = current_block
        except Exception:
            logger.exception("Error polling block source", block_source=block_source.name)

    def _report_block_lag(self) -> None:
        """
        Publish how far behind the chain each head has fallen.

        Every head reads the same chain, so the highest block seen this iteration is the
        best available estimate of the tip. A head that stops advancing - because
        finality lags, its reads keep failing, or its blocks fail to process - keeps its
        last processed block and shows up as growing lag.
        """
        if not self.observed_blocks:
            return

        chain_head = max(self.observed_blocks.values())
        for block_source, last_processed_block in self.last_processed_blocks.items():
            set_block_lag("realtime", max(0, chain_head - last_processed_block), source=block_source.name)

    def _maybe_reconcile_stuck_tasks(self) -> None:
        """
        Run the reconciliation sweep, at most once per sweep interval.

        The sweep is what brings back a task whose Celery message was lost after its row
        was committed (database or broker outage, dead worker). It runs in this loop because
        the scheduler is the one process that always exists and already owns the registry
        and the executor. Each sweep checks the `BlockDumper` queues, recovers `@block_task`
        attempts, then recovers `BlockDumper` attempts. Without a stuck-task timeout the
        `@block_task` part is skipped and `BlockDumper` recovery skips attempts that only
        their age shows to be lost. A failing part is logged and costs only itself, never a
        poll, and the timestamp is taken first so a persistent failure is retried once per
        interval rather than on every tick.
        """
        now = time.monotonic()
        if self._last_reconcile_at is not None and now - self._last_reconcile_at < self.stale_task_sweep_interval:
            return
        self._last_reconcile_at = now

        head_block = max(self.observed_blocks.values()) if self.observed_blocks else None
        if self.queue_monitor is not None:
            try:
                self.queue_monitor.check()
            except Exception:
                logger.exception("Block task queue check failed")
        if self.stale_task_timeout is not None:
            self._recover_block_task_attempts(self.stale_task_timeout, head_block)
        self._recover_block_dumper_attempts(head_block)

    def _recover_block_task_attempts(self, stale_after_seconds: float, head_block: int | None) -> None:
        try:
            recovered = self.block_processor.reconcile_stuck_tasks(
                stale_after_seconds=stale_after_seconds,
                limit=self.stale_task_batch_size,
                head_block=head_block,
            )
        except Exception:
            logger.exception("Stuck task reconciliation failed")
            return
        if recovered:
            logger.info("Stuck task reconciliation completed", recovered=recovered, head_block=head_block)

    def _recover_block_dumper_attempts(self, head_block: int | None) -> None:
        if self.queue_reconciler is None:
            return
        try:
            recovered = self.queue_reconciler.reconcile(
                stale_after_seconds=self.stale_task_timeout,
                limit=self.stale_task_batch_size,
                head_block=head_block,
            )
        except Exception:
            logger.exception("BlockDumper task recovery failed")
            return
        if recovered:
            logger.info("BlockDumper task recovery completed", recovered=recovered, head_block=head_block)

    @staticmethod
    def _group_by_block_source(registry_items: list[RegistryItem]) -> dict[BlockSource, list[RegistryItem]]:
        task_groups: dict[BlockSource, list[RegistryItem]] = {}
        for registry_item in registry_items:
            task_groups.setdefault(registry_item.block_source, []).append(registry_item)
        return task_groups

    def _fill_lookback(
        self,
        head: int,
        *,
        registry_items: list[RegistryItem] | None = None,
    ) -> None:
        """
        Backfill the trailing lookback window for tasks that declare one.

        For each registry item with backfilling_lookback=N, submit un-executed,
        condition-matching blocks in [head-N, head-1]. Bounded by N per item.
        """
        if not self.lookback_enabled:
            return

        items = registry_items if registry_items is not None else self.block_processor.registry.get_functions()
        for registry_item in items:
            if not registry_item.requires_backfilling():
                continue

            # requires_backfilling() guarantees backfilling_lookback is not None.
            lookback = cast(int, registry_item.backfilling_lookback)
            from_block = max(0, head - lookback)
            to_block = head - 1
            if to_block < from_block:
                continue

            try:
                submitted = self.window_backfiller.process_item_range(
                    registry_item, from_block, to_block, head_block=head
                )
                if submitted:
                    logger.info(
                        "Lookback fill submitted tasks",
                        function_name=registry_item.function.__name__,
                        from_block=from_block,
                        to_block=to_block,
                        submitted=submitted,
                    )
            except Exception:
                logger.exception(
                    "Lookback fill failed",
                    function_name=registry_item.function.__name__,
                    head=head,
                )

    def stop(self) -> None:
        self.is_running = False
        self.bittensor_client.close()
        logger.info("TaskScheduler stopped.")


def task_scheduler_factory(network: str | None = None) -> TaskScheduler:
    """
    Factory for TaskScheduler.

    Args:
        network (str | None): Bittensor network name or endpoint. If None, it is read from the
            ``BITTENSOR_NETWORK`` Django setting, falling back to "finney", together with the
            ``BITTENSOR_FALLBACK_ENDPOINTS`` setting that lists that network's backups.

    """
    fallback_endpoints: list[str] = []
    if network is None:
        network = getattr(settings, "BITTENSOR_NETWORK", "finney")
        fallback_endpoints = _fallback_endpoints_setting()
    read_timeout = getattr(settings, "BLOCK_DUMPER_RPC_TIMEOUT", DEFAULT_READ_TIMEOUT_SECONDS)
    if not is_positive_number(read_timeout):
        msg = "BLOCK_DUMPER_RPC_TIMEOUT must be a positive number of seconds"
        raise ValueError(msg)
    max_lag_blocks = getattr(settings, "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS", MAX_HEAD_LAG_BLOCKS)
    if max_lag_blocks is not None and not is_non_negative_integer(max_lag_blocks):
        msg = "BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS must be a non-negative integer or None"
        raise ValueError(msg)
    stall_setting = getattr(settings, "BLOCK_DUMPER_HEAD_STALL_SECONDS", _UNSET)
    if stall_setting is not _UNSET:
        if not is_positive_number(stall_setting) or not math.isfinite(cast(float, stall_setting)):
            msg = "BLOCK_DUMPER_HEAD_STALL_SECONDS must be a finite positive number of seconds"
            raise ValueError(msg)
        stall_seconds = cast(float, stall_setting)
    else:
        dumpers = dumper_registry.dumpers()
        stall_seconds = 3.0 * max(d.block_time_seconds for d in dumpers) if dumpers else HEAD_STALL_SECONDS
    bittensor_client = bittensor_connection_client_factory(
        network,
        fallback_endpoints,
        read_timeout,
        max_lag_blocks=max_lag_blocks,
        stall_seconds=stall_seconds,
    )
    state_resolver = DefaultBlockStateResolver(bittensor_client=bittensor_client)
    block_processor = block_processor_factory()
    stale_task_timeout, stale_task_sweep_interval, stale_task_batch_size = stale_task_settings()
    return TaskScheduler(
        block_processor=block_processor,
        poll_interval=getattr(settings, "BLOCK_DUMPER_POLL_INTERVAL", 5),
        bittensor_client=bittensor_client,
        state_resolver=state_resolver,
        window_backfiller=WindowBackfiller(block_processor.executor),
        lookback_enabled=getattr(settings, "BLOCK_DUMPER_LOOKBACK_ENABLED", True),
        stale_task_timeout=stale_task_timeout,
        stale_task_sweep_interval=stale_task_sweep_interval,
        stale_task_batch_size=stale_task_batch_size,
        queue_monitor=QueueMonitor(),
        queue_reconciler=queue_reconciler_factory(block_processor.registry),
    )


def _fallback_endpoints_setting() -> list[str]:
    """`BITTENSOR_FALLBACK_ENDPOINTS`, empty when it is unset or None."""
    fallback_endpoints = getattr(settings, "BITTENSOR_FALLBACK_ENDPOINTS", None) or []
    if isinstance(fallback_endpoints, str) or not all(isinstance(url, str) for url in fallback_endpoints):
        msg = "BITTENSOR_FALLBACK_ENDPOINTS must be a list of endpoint URLs"
        raise ValueError(msg)
    for url in fallback_endpoints:
        # A network name could be another chain's, such as `test` behind `finney`.
        if not url.startswith(("ws://", "wss://")):
            msg = f"BITTENSOR_FALLBACK_ENDPOINTS must hold ws:// or wss:// URLs, got {url!r}"
            raise ValueError(msg)
    return list(fallback_endpoints)
