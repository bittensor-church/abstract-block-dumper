"""Archive network selection for block tasks."""

from datetime import datetime

from django.utils import timezone

from abstract_block_dumper.models import TaskAttempt

# Regular nodes may prune blocks more than 300 behind the head.
ARCHIVE_BLOCK_THRESHOLD = 300
# Allow for the archive node to trail the chain head.
ARCHIVE_HEAD_LAG_BLOCKS = 10


def needs_archive_on_resend(
    attempt: TaskAttempt, block_time_seconds: float, *, head_block: int | None = None, at: datetime | None = None
) -> bool:
    """Use archive for a pruned block or an attempt old enough to outlast archive lag."""
    if head_block is not None and head_block - attempt.block_number > ARCHIVE_BLOCK_THRESHOLD:
        return True
    age = (at or timezone.now()) - attempt.created_at
    return age.total_seconds() >= ARCHIVE_HEAD_LAG_BLOCKS * block_time_seconds
