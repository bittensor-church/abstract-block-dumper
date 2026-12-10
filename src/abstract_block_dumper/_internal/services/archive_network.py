"""
Which blocks a regular node may no longer hold, so that tasks read them from the archive network.

Whoever sends a task knows the chain head at that moment and records on the attempt when
the block will be too old for a regular node. A worker compares that time with the clock
before every run, so a block that got too old while its task waited in a queue or for a
retry is read from the archive network, without the worker asking the chain. When nothing
says how old a block is, the archive network is the safe choice: it holds every block but
the newest few.
"""

from dataclasses import dataclass

import abstract_block_dumper._internal.dal.attempt_transitions as transitions
from abstract_block_dumper._internal.dal.memory_registry import RegistryItem
from abstract_block_dumper._internal.services.metrics import increment_archive_network_usage

# Blocks older than this threshold from the current head require the archive network.
ARCHIVE_BLOCK_THRESHOLD = 300

# A run switches to the archive network this many blocks before its block reaches the
# threshold. The switch time is worked out from the head known when the task is sent and
# from the nominal block time, and neither is exact: the head was read a moment before
# the send, and one stalled chain read holds the scheduler up for about five minutes, 25
# blocks. Switching early only costs an archive read of a block that a regular node still
# holds; switching late loses the block.
ARCHIVE_SWITCH_MARGIN_BLOCKS = 50

# The archive network's head trails the chain head: by 0 to 2 blocks when measured on
# finney. A block this recent may not be there yet, so it is not read from there on a guess.
ARCHIVE_HEAD_LAG_BLOCKS = 10


@dataclass(frozen=True)
class ChainHead:
    """Only the observed height can establish a block-age give-up deadline."""

    observed: int | None
    estimated: int


def head_after(head_block: int, seconds: float, block_time_seconds: float) -> int:
    """
    The chain head `seconds` after `head_block` was read, at one block per `block_time_seconds`.

    A sender that cannot read the chain keeps its last known head. Measured against that,
    an old block would look more recent with every minute the reads keep failing.
    """
    return head_block + int(max(seconds, 0) / block_time_seconds)


def seconds_until_archive(block_number: int, head_block: int, block_time_seconds: float) -> float:
    """Seconds until a run for `block_number` switches to the archive network; 0 when it already does."""
    blocks_left = block_number + ARCHIVE_BLOCK_THRESHOLD + 1 - ARCHIVE_SWITCH_MARGIN_BLOCKS - head_block
    return max(blocks_left, 0) * block_time_seconds


def record_archive_switch(
    task_attempt_id: int,
    block_number: int,
    block_time_seconds: float,
    *,
    use_archive: bool,
    head_block: int | None,
) -> None:
    """
    Record on a task attempt being sent when its block needs the archive network.

    `head_block` is the chain head the send is measured against; without one, nothing is
    recorded unless `use_archive` already says the block needs the archive network.
    """
    if use_archive:
        transitions.set_archive_after(task_attempt_id, 0)
    elif head_block is not None:
        transitions.set_archive_after(
            task_attempt_id, seconds_until_archive(block_number, head_block, block_time_seconds)
        )


def use_archive_network(task_attempt_id: int, *, hint: bool, registry_item: RegistryItem | None) -> bool:
    """
    Whether a run of the attempt starting now reads the archive network.

    `hint` is the flag the message carries; a true hint stands, because a block only gets
    older. Otherwise the time recorded on the attempt decides. An attempt without one, sent
    before the time was recorded or while no head was known, says nothing about the age of
    its block. It reads the archive network, which holds every block but the newest few,
    unless it was created so recently that its block may be one of those. A run switched
    here counts as archive usage; one sent with the hint was counted then.
    """
    if hint:
        return True
    block_time_seconds = (registry_item or RegistryItem).block_time_seconds
    if not transitions.archive_due(
        task_attempt_id, unrecorded_after_seconds=ARCHIVE_HEAD_LAG_BLOCKS * block_time_seconds
    ):
        return False
    increment_archive_network_usage()
    return True
