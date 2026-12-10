"""
Backfill scheduler for historical block processing.

This module provides a dedicated scheduler for backfilling historical blocks
with rate limiting and automatic archive network switching.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

import structlog

import abstract_block_dumper._internal.dal.django_dal as abd_dal
import abstract_block_dumper._internal.services.utils as abd_utils
from abstract_block_dumper._internal.dal.db_connections import close_stale_connections
from abstract_block_dumper._internal.services.archive_network import head_after
from abstract_block_dumper._internal.services.block_processor import BaseBlockProcessor, block_processor_factory
from abstract_block_dumper._internal.services.block_source import LATEST_BLOCK_SOURCE
from abstract_block_dumper._internal.services.metrics import (
    BlockProcessingTimer,
    increment_blocks_processed,
    set_backfill_progress,
    set_block_lag,
    set_current_block,
)
from abstract_block_dumper._internal.services.queue_backfiller import QueueBackfiller
from abstract_block_dumper._internal.services.queue_executor import QueueExecutor
from abstract_block_dumper._internal.services.throttle import ThrottleGate
from abstract_block_dumper._internal.services.utils import serialize_args
from abstract_block_dumper._internal.services.window_backfiller import (
    ARCHIVE_BLOCK_THRESHOLD,
    WindowBackfiller,
)

if TYPE_CHECKING:
    import bittensor as bt

    from abstract_block_dumper._internal.dal.memory_registry import RegistryItem

logger = structlog.get_logger(__name__)

ARCHIVE_NETWORK = "archive"

# Memory cleanup interval (every N blocks)
MEMORY_CLEANUP_INTERVAL = 1000

# How old the chain head a running backfill measures BlockDumper blocks against may get.
HEAD_REFRESH_SECONDS = 60


@dataclass
class DryRunStats:
    """Statistics for dry-run mode."""

    total_blocks: int = 0
    already_processed: int = 0
    blocks_needing_tasks: int = 0
    estimated_tasks: int = 0


class BackfillScheduler:
    """Scheduler for backfilling historical blocks with rate limiting."""

    def __init__(
        self,
        block_processor: BaseBlockProcessor,
        network: str,
        from_block: int,
        to_block: int,
        rate_limit: float = 1.0,
        dry_run: bool = False,
    ) -> None:
        """
        Initialize the backfill scheduler.

        Args:
            block_processor: The block processor to use for task execution.
            network: The bittensor network name (e.g., 'finney').
            from_block: Starting block number (inclusive).
            to_block: Ending block number (inclusive).
            rate_limit: Seconds to sleep between processing each block.
            dry_run: If True, preview what would be processed without executing.

        """
        self.block_processor = block_processor
        self.window_backfiller = WindowBackfiller(block_processor.executor)
        self.queue_backfiller = QueueBackfiller(QueueExecutor())
        self.throttle_gate = ThrottleGate(wait=True, should_continue=lambda: self.is_running)
        self.network = network
        self.from_block = from_block
        self.to_block = to_block
        self.rate_limit = rate_limit
        self.dry_run = dry_run
        self.is_running = False
        self._subtensor: bt.Subtensor | None = None
        self._current_head_cache: int | None = None
        # Blocks are measured against a head refreshed while the backfill runs.
        self._dumper_head_cache: int | None = None
        self._dumper_head_read_at: float | None = None
        self._dumper_head_refresh_tried_at: float | None = None

    @property
    def subtensor(self) -> bt.Subtensor:
        """Get the regular subtensor connection, creating it if needed."""
        if self._subtensor is None:
            self._subtensor = abd_utils.get_bittensor_client(self.network)
        return self._subtensor

    def _get_network_type_for_block(self, block_number: int) -> str:
        """Get the network type string for a block (for display purposes)."""
        if self._current_head_cache is None:
            self._current_head_cache = self.subtensor.block

        blocks_behind = self._current_head_cache - block_number
        return ARCHIVE_NETWORK if blocks_behind > ARCHIVE_BLOCK_THRESHOLD else self.network

    def _latest_dumper_head(self, block_number: int, block_time_seconds: float) -> int:
        """
        The chain head to measure a block against, read at most every `HEAD_REFRESH_SECONDS`.

        A rate limit or waiting for room in a throttled queue can stretch a backfill over
        hours, far enough for the head to move a block past the archive threshold. A failed
        read is not repeated until the next refresh. The last head read is moved on by the
        blocks the chain has produced since, so it stays right however long the reads keep
        failing. With no head known at all, the block itself stands in, which makes its
        distance 0: never archive.
        """
        tried_at = self._dumper_head_refresh_tried_at
        if tried_at is None or time.monotonic() - tried_at >= HEAD_REFRESH_SECONDS:
            self._dumper_head_refresh_tried_at = time.monotonic()
            try:
                self._dumper_head_cache = self.subtensor.block
                self._dumper_head_read_at = time.monotonic()
            except Exception:
                logger.warning(
                    "Failed to read the chain head; estimating it from the last known head",
                    last_known_head=self._dumper_head_cache,
                    exc_info=True,
                )
        if self._dumper_head_cache is None or self._dumper_head_read_at is None:
            return block_number
        return head_after(self._dumper_head_cache, time.monotonic() - self._dumper_head_read_at, block_time_seconds)

    def start(self) -> DryRunStats | None:
        """
        Start processing blocks from from_block to to_block.

        Returns:
            DryRunStats if dry_run is True, None otherwise.

        """
        self.is_running = True

        # Refresh current head for accurate archive network decisions
        self._current_head_cache = self.subtensor.block
        self._dumper_head_cache = self._current_head_cache
        self._dumper_head_read_at = self._dumper_head_refresh_tried_at = time.monotonic()

        total_blocks = self.to_block - self.from_block + 1
        network_type = self._get_network_type_for_block(self.from_block)

        logger.info(
            "BackfillScheduler starting",
            from_block=self.from_block,
            to_block=self.to_block,
            total_blocks=total_blocks,
            rate_limit=self.rate_limit,
            dry_run=self.dry_run,
            network_type=network_type,
            current_head=self._current_head_cache,
        )

        if self.dry_run:
            return self._run_dry_run()

        self._run_backfill()
        return None

    def _run_dry_run(self) -> DryRunStats:
        """
        Run in dry-run mode to preview what would be processed.

        Optimized to fetch all executed blocks in one query per registry item,
        instead of querying for each block individually.
        """
        stats = DryRunStats(total_blocks=self.to_block - self.from_block + 1)

        registry_items = self.block_processor.registry.get_functions()

        # Pre-fetch all executed blocks for each registry item + args combination
        # This reduces N queries (one per block) to M queries (one per registry item + args)
        executed_blocks_cache: dict[tuple[str, str], set[int]] = {}

        logger.info(
            "Dry run: pre-fetching executed blocks",
            from_block=self.from_block,
            to_block=self.to_block,
            registry_items_count=len(registry_items),
        )

        for registry_item in registry_items:
            for args in registry_item.get_execution_args():
                args_json = serialize_args(args)
                cache_key = (registry_item.executable_path, args_json)

                # Fetch all executed blocks in the range with a single query
                executed_blocks_cache[cache_key] = abd_dal.executed_block_numbers(
                    registry_item.executable_path,
                    args_json,
                    self.from_block,
                    self.to_block + 1,
                )

        logger.info(
            "Dry run: analyzing blocks",
            cache_entries=len(executed_blocks_cache),
        )

        # Track which blocks have at least one task
        blocks_with_tasks: set[int] = set()

        for registry_item in registry_items:
            for args in registry_item.get_execution_args():
                args_json = serialize_args(args)
                cache_key = (registry_item.executable_path, args_json)
                executed_blocks = executed_blocks_cache[cache_key]

                for block_number in range(self.from_block, self.to_block + 1):
                    if not self.is_running:
                        break

                    if block_number in executed_blocks:
                        continue

                    # Check if condition matches
                    try:
                        if registry_item.match_condition(block_number, **args):
                            stats.estimated_tasks += 1
                            blocks_with_tasks.add(block_number)
                    except Exception as exc:
                        logger.debug(
                            "Error evaluating match condition during dry run",
                            function_name=registry_item.function.__name__,
                            block_number=block_number,
                            args=args,
                            error=str(exc),
                        )

        stats.blocks_needing_tasks = len(blocks_with_tasks)
        stats.already_processed = stats.total_blocks - stats.blocks_needing_tasks

        return stats

    def _run_backfill(self) -> None:
        """Run the actual backfill process."""
        processed_count = 0
        total_blocks = self.to_block - self.from_block + 1

        # Set initial metrics
        set_backfill_progress(self.from_block, self.to_block, self.from_block)

        # Pre-fetch all executed blocks to avoid per-block DB queries
        logger.info(
            "Pre-fetching executed blocks",
            from_block=self.from_block,
            to_block=self.to_block,
        )
        executed_blocks_cache = self._prefetch_executed_blocks()
        logger.info(
            "Pre-fetch complete",
            cache_entries=len(executed_blocks_cache),
        )

        try:
            for block_number in range(self.from_block, self.to_block + 1):
                if not self.is_running:
                    logger.info("BackfillScheduler stopping early", processed_count=processed_count)
                    break

                try:
                    close_stale_connections()
                    # Backfill measures itself against the latest head: `_current_head_cache`
                    # is read from `subtensor.block`.
                    source = LATEST_BLOCK_SOURCE.name

                    with BlockProcessingTimer(mode="backfill", source=source):
                        self._process_block(block_number, executed_blocks_cache)

                    processed_count += 1

                    # Update metrics
                    set_current_block("backfill", block_number, source=source)
                    set_backfill_progress(self.from_block, self.to_block, block_number)
                    increment_blocks_processed("backfill", source=source)

                    # Track block lag (distance from chain head)
                    if self._current_head_cache:
                        set_block_lag("backfill", self._current_head_cache - block_number, source=source)

                    # Log each block being processed
                    progress_pct = (processed_count / total_blocks) * 100
                    logger.info(
                        "Backfilling block",
                        block=block_number,
                        progress=f"{processed_count}/{total_blocks} ({progress_pct:.1f}%)",
                    )

                    # Rate limiting between block submissions
                    if block_number < self.to_block and self.rate_limit > 0:
                        time.sleep(self.rate_limit)

                except KeyboardInterrupt:
                    raise
                except Exception:
                    logger.exception(
                        "Error processing block during backfill",
                        block_number=block_number,
                    )
                    # Continue with next block
                    time.sleep(self.rate_limit)

        except KeyboardInterrupt:
            logger.info(
                "BackfillScheduler interrupted",
                processed_count=processed_count,
                last_block=self.from_block + processed_count - 1 if processed_count > 0 else self.from_block,
            )
            self.stop()

        logger.info(
            "BackfillScheduler completed",
            processed_count=processed_count,
            total_blocks=total_blocks,
        )

    def _prefetch_executed_blocks(self) -> dict[tuple[str, str], set[int]]:
        """Pre-fetch all executed blocks for all registry items in the range."""
        cache: dict[tuple[str, str], set[int]] = {}

        for registry_item in self.block_processor.registry.get_functions():
            for args in registry_item.get_execution_args():
                args_json = serialize_args(args)
                cache_key = (registry_item.executable_path, args_json)

                cache[cache_key] = abd_dal.executed_block_numbers(
                    registry_item.executable_path,
                    args_json,
                    self.from_block,
                    self.to_block + 1,
                )

        return cache

    def _process_block(
        self,
        block_number: int,
        executed_blocks_cache: dict[tuple[str, str], set[int]],
    ) -> None:
        """Process a single block during backfill."""
        for registry_item in self.block_processor.registry.get_functions():
            try:
                self._process_registry_item_for_backfill(
                    registry_item,
                    block_number,
                    executed_blocks_cache,
                )
            except Exception:
                logger.exception(
                    "Error processing registry item during backfill",
                    function_name=registry_item.function.__name__,
                    block_number=block_number,
                )

    def _process_registry_item_for_backfill(
        self,
        registry_item: RegistryItem,
        block_number: int,
        executed_blocks_cache: dict[tuple[str, str], set[int]],
    ) -> None:
        """Process a registry item for backfill - only submits if not already executed."""
        for args in registry_item.get_execution_args():
            args_json = serialize_args(args)
            cache_key = (registry_item.executable_path, args_json)
            executed_blocks = executed_blocks_cache.get(cache_key, set())

            try:
                if registry_item.live_queue is not None:
                    self.queue_backfiller.submit_block(
                        registry_item,
                        block_number,
                        args,
                        executed_blocks,
                        head_block=lambda: self._latest_dumper_head(block_number, registry_item.block_time_seconds),
                        gate=self.throttle_gate,
                    )
                else:
                    self.window_backfiller.submit_block(
                        registry_item,
                        block_number,
                        args,
                        executed_blocks,
                        head_block=self._latest_dumper_head(block_number, registry_item.block_time_seconds),
                    )
            except Exception:
                logger.exception(
                    "Error during backfill task execution",
                    function_name=registry_item.function.__name__,
                    block_number=block_number,
                    args=args,
                )

    def stop(self) -> None:
        """Stop the backfill scheduler."""
        self.is_running = False
        logger.info("BackfillScheduler stopped")


def backfill_scheduler_factory(
    from_block: int,
    to_block: int,
    network: str = "finney",
    rate_limit: float = 1.0,
    dry_run: bool = False,
) -> BackfillScheduler:
    """
    Factory for BackfillScheduler.

    Args:
        from_block: Starting block number (inclusive).
        to_block: Ending block number (inclusive).
        network: Bittensor network name. Defaults to "finney".
        rate_limit: Seconds to sleep between blocks. Defaults to 1.0.
        dry_run: If True, preview without executing. Defaults to False.

    Returns:
        Configured BackfillScheduler instance.

    """
    return BackfillScheduler(
        block_processor=block_processor_factory(),
        network=network,
        from_block=from_block,
        to_block=to_block,
        rate_limit=rate_limit,
        dry_run=dry_run,
    )
