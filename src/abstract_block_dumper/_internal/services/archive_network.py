"""
Which blocks tasks read from the archive network.

A regular node may no longer hold a block that is more than 300 behind the chain head.
Whoever first sends a task knows the head and sets the flag from it. A task sent a second
time, as a retry or by the stuck-task sweep, reads the archive network, which holds every
block but the newest few; nobody needs to know the head for that.
"""

from datetime import datetime

from abstract_block_dumper.models import TaskAttempt

# Blocks older than this threshold from the current head require the archive network.
ARCHIVE_BLOCK_THRESHOLD = 300

# The archive network's head trails the chain head: by 0 to 2 blocks when measured on
# finney. A block at least this old is taken to be there.
ARCHIVE_HEAD_LAG_BLOCKS = 10


def on_archive_network(task_attempt: TaskAttempt, at: datetime, block_time_seconds: float) -> bool:
    """
    Whether the archive network is sure to hold the attempt's block at `at`.

    A block is at least as old as its attempt, so the attempt's age decides.
    """
    return (at - task_attempt.created_at).total_seconds() >= ARCHIVE_HEAD_LAG_BLOCKS * block_time_seconds
