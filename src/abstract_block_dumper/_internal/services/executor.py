from datetime import datetime
from typing import Any

import structlog

import abstract_block_dumper._internal.dal.django_dal as abd_dal
from abstract_block_dumper._internal.dal.memory_registry import RegistryItem
from abstract_block_dumper._internal.services.archive_network import needs_archive_on_resend
from abstract_block_dumper._internal.services.metrics import (
    increment_archive_network_usage,
    increment_tasks_submitted,
    record_task_retry,
)
from abstract_block_dumper.models import TaskAttempt

logger = structlog.get_logger(__name__)


def send_retry(item: RegistryItem, attempt: TaskAttempt, *, eta: datetime, use_archive: bool, **options: Any) -> None:
    """Publish the retry with its archive hint and record the successful send."""
    use_archive = use_archive or needs_archive_on_resend(attempt, item.block_time_seconds, at=eta)
    kwargs = {"block_number": attempt.block_number, **attempt.args_dict}
    if use_archive:
        kwargs["_use_archive_network"] = True

    item.function.apply_async(kwargs=kwargs, eta=eta, **options)
    record_task_retry(attempt.executable_path.split(".")[-1])
    if use_archive:
        increment_archive_network_usage()


class CeleryExecutor:
    def execute(
        self,
        registry_item: RegistryItem,
        block_number: int,
        args: dict[str, Any],
        *,
        use_archive: bool = False,
        queue: str | None = None,
    ) -> None:
        task_attempt, created = abd_dal.task_create_or_get_pending(
            block_number=block_number,
            executable_path=registry_item.executable_path,
            args=args,
        )
        if not created and task_attempt.status != TaskAttempt.Status.PENDING:
            logger.debug(
                "Task already exists",
                task_id=task_attempt.id,
                status=task_attempt.status,
            )
            return

        # Persist the routing so retries — including ones recovered from the database
        # by a different process — can be re-dispatched to the same queue, and stamp
        # the row as dispatched now.
        abd_dal.task_record_dispatch(task_attempt, queue)

        task_kwargs = {
            "block_number": block_number,
            "_use_archive_network": use_archive,  # Runtime hint, not stored in DB
            **args,
        }

        apply_async_kwargs: dict[str, Any] = {"kwargs": task_kwargs}

        if task_attempt.next_retry_at:
            apply_async_kwargs["eta"] = task_attempt.next_retry_at

        celery_options = {
            k: v for k, v in (registry_item.celery_kwargs or {}).items() if k not in ("kwargs", "eta", "args")
        }
        if queue is not None:
            celery_options["queue"] = queue

        apply_async_kwargs.update(celery_options)

        logger.info(
            "Scheduling Celery task",
            task_id=task_attempt.id,
            block_number=task_attempt.block_number,
            executable_path=task_attempt.executable_path,
            args=args,
            celery_kwargs=apply_async_kwargs,
        )

        # Don't store AsyncResult to avoid memory accumulation during long runs
        # The task ID can be retrieved from the task_attempt if needed
        registry_item.function.apply_async(**apply_async_kwargs)

        # Track task submission metric
        task_name = registry_item.executable_path.split(".")[-1]
        increment_tasks_submitted(task_name)

        logger.debug("Celery task scheduled", task_id=task_attempt.id)
