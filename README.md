# Abstract Block Dumper
&nbsp;[![Continuous Integration](https://github.com/bactensor/abstract-block-dumper/workflows/Continuous%20Integration/badge.svg)](https://github.com/bactensor/abstract-block-dumper/actions?query=workflow%3A%22Continuous+Integration%22)&nbsp;[![License](https://img.shields.io/pypi/l/abstract_block_dumper.svg?label=License)](https://pypi.python.org/pypi/abstract_block_dumper)&nbsp;[![python versions](https://img.shields.io/pypi/pyversions/abstract_block_dumper.svg?label=python%20versions)](https://pypi.python.org/pypi/abstract_block_dumper)&nbsp;[![PyPI version](https://img.shields.io/pypi/v/abstract_block_dumper.svg?label=PyPI%20version)](https://pypi.python.org/pypi/abstract_block_dumper)

This package provides a simplified framework for creating block processing tasks in Django applications.
Define tasks with lambda conditions using the @block_task decorator and run them asynchronously with Celery.

## Usage

> [!IMPORTANT]
> This package uses [ApiVer](#versioning), make sure to import `abstract_block_dumper.v1`.


## Versioning

This package uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
TL;DR you are safe to use [compatible release version specifier](https://packaging.python.org/en/latest/specifications/version-specifiers/#compatible-release) `~=MAJOR.MINOR` in your `pyproject.toml` or `requirements.txt`.

Additionally, this package uses [ApiVer](https://www.youtube.com/watch?v=FgcoAKchPjk) to further reduce the risk of breaking changes.
This means, the public API of this package is explicitly versioned, e.g. `abstract_block_dumper.v1`, and will not change in a backwards-incompatible way even when `abstract_block_dumper.v2` is released.

Internal packages, i.e. prefixed by `abstract_block_dumper._` do not share these guarantees and may change in a backwards-incompatible way at any time even in patch releases.

Celery task names are derived from the decorated function's module and name, so renaming or
moving a task function is a breaking change for your own deployment: queued messages and
existing `TaskAttempt` rows no longer match it.

## Implementation Details

### General Workflow:
Register functions -> detect new blocks -> evaluate conditions -> send to Celery -> execute -> track results -> handle retries.


### WorkflowSteps
1. Register
- Functions are automatically discovered when the scheduler starts
- Functions must be located in installed apps in tasks.py or block_tasks.py
- Functions marked with @block_task decorators are stored in memory registry

2. Detect Blocks
- Scheduler is running by management command `block_tasks_v1`
- Scheduler polls the latest chain head and, when requested by a task, the finalized head

3. Plan Tasks
- For each block, lambda conditions are evaluated against registered functions
- Tasks are created for matching conditions (with optional multiple argument sets)

4. Queue
Tasks are sent to Celery with queue and timeout settings from `celery_kwargs`. Backfill
submissions can be routed per task with the `backfill_queue` decorator argument.

5. Execute
Celery runs the function with block info, capturing results and errors

6. Track
Task attempts are stored in TaskAttempt model with retry logic and state tracking


## Prerequisites
- Django 5.2, 6.0 or 6.1
- Celery
- Redis (for Celery broker and result backend)
- PostgreSQL (recommended for production)
- RabbitMQ as the broker, instead of Redis, to use [`BlockDumper`](#queue-policies-with-blockdumper)

## Installation

1. Install the package:
```bash
pip install abstract_block_dumper
```

2. Add to your Django `INSTALLED_APPS`:
```python
INSTALLED_APPS = [
    # ... other apps
    "abstract_block_dumper",
]
```

3. Run migrations:
```bash
python manage.py migrate
```

4. **Configure Celery to discover block tasks:**

In your project's `celery.py` file, add the following to ensure Celery workers can discover your `@block_task` decorated functions:

```python
from celery import Celery
from celery.signals import celeryd_init
from django.conf import settings

app = Celery("your_project")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()


@celeryd_init.connect
def on_worker_init(**kwargs) -> None:
    """Load block tasks when worker initializes."""
    from abstract_block_dumper.v1.celery import setup_celery_tasks

    setup_celery_tasks()
```

> **Important:** Without this step, Celery workers will not recognize your `@block_task` decorated functions, and you'll see "Received unregistered task" errors.

## Usage

### 1. Define Block Processing Tasks
Create block processing tasks in `tasks.py` or `block_tasks.py` file inside any of your installed Django apps.

### 2. Use Decorators to Register Tasks
- Use `@block_task` with lambda conditions to create custom block processing tasks

### 3. Start the Block Scheduler
Run the scheduler to start processing blocks:
```bash
$ python manage.py block_tasks_v1
```

This command will:
- Automatically discover and register all decorated functions
- Start polling the blockchain for new blocks
- Schedule tasks based on your lambda conditions

Before every poll the scheduler closes the database connections that broke or outlived
`CONN_MAX_AGE`, as Django does around every request and Celery around every task, so it carries
on after a database restart instead of failing every query until it is restarted. With the
default `CONN_MAX_AGE = 0` that is a new connection on every poll. With persistent connections,
set `CONN_HEALTH_CHECKS = True` as well: without it the first poll after a restart still fails
on the dropped connection and only the next one reconnects.

### Chain endpoints and fallbacks

The scheduler reads the chain heads from `BITTENSOR_NETWORK`, the main endpoint, and from
`BITTENSOR_FALLBACK_ENDPOINTS`, its backups, in that order. Without fallback endpoints it reads
the main endpoint alone; the SDK's own public endpoints are never added.

- **Switching.** An endpoint fails a read when it cannot be connected to or reconnected to, refuses
  this source (HTTP 429 or 403, or a policy error), drops the connection, answers a head read with
  an error, or does not finish the read within `BLOCK_DUMPER_RPC_TIMEOUT`, connecting included: a
  head read takes no parameters, so any error answer to it, such as a JSON-RPC `Internal error`
  from an overloaded node or a proxy, shows the endpoint cannot serve reads. A failure skips the
  endpoint for a cooldown, and the read goes on to the next endpoint while time is left, each
  endpoint at most once. A read that runs out of time raises `ChainReadTimeoutError`, a
  `bittensor.RpcConnectionError`; it fails the endpoint only if that endpoint had at least half of
  the time. An endpoint without the block a read asks for passes the read on without failing. Any
  other error the endpoint answered with fails no endpoint.
- **An endpoint that is behind.** A node that has stopped taking in blocks, or is catching up
  with the chain, still answers a head read, with an old head. So when the head an endpoint
  answers has not risen for `BLOCK_DUMPER_HEAD_STALL_SECONDS` (default 36 seconds, or
  `3 * the longest block_time_seconds` when `BlockDumper` instances are registered), or is more
  than `BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS` (default 10) blocks below a head the scheduler already
  read or started from, the same read asks the other eligible endpoints out of cooldown
  concurrently, at most every 30 seconds and within `BLOCK_DUMPER_RPC_TIMEOUT` of its own. If
  time moved during the comparison and the first endpoint now trails the highest answer by more
  than that margin, it is re-read once before being blamed, so a head read can block for up to
  `3 * BLOCK_DUMPER_RPC_TIMEOUT` (plus up to 20 seconds of refusal wait on the primary read). An
  endpoint still more than the allowed lag behind the highest answer is counted as `behind`, gets
  a lag cooldown for that head only, and the read returns the head of the first endpoint that is
  left. An endpoint whose head keeps rising is never compared, so no backup can take reads from it
  by answering a higher head. On a chain that has stopped, every endpoint answers the same head
  and none is skipped. The latest and the finalized head keep separate lag state and are compared
  on their own. Each connection also verifies its chain genesis hash on first use (provisionally
  from the first backup if `main` is down at startup, then superseded when `main` connects;
  passing `chain_identity=None` skips verification), so a backup serving another chain fails as
  `error_answer`. An endpoint that answers the check with an error fails as `error_answer` too.
- **Cooldown.** 1 minute after the first failure, doubled with each further failure in a row
  up to 10 minutes, and at least the `Retry-After` of a refusal. A read the endpoint finishes
  ends its cooldown. Lag cooldowns use the same backoff on the head's `HeadWatch`, starting
  after any consecutive transport failures on that endpoint and clearing when it answers a
  comparison or non-suspect read without lagging.
- **Returning.** Each read goes to the first endpoint out of cooldown, so reads return to the
  main endpoint once its cooldown is over. A backup's connection stays open for 5 minutes after
  its last read, ready if the return fails.
- **Every endpoint failing.** The next read starts with the endpoint whose cooldown ends first.
  A new connection to an endpoint that refused this source waits for its `Retry-After`, up to
  20 seconds. The scheduler logs the failed poll and polls again after `BLOCK_DUMPER_POLL_INTERVAL`.
- **Scheduler and worker topology.** If workers read only `BITTENSOR_NETWORK` while the
  scheduler follows a backup endpoint that is ahead, workers can miss blocks the primary does
  not have yet. In that setup, either set `BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS = None` or have
  workers read through `abstract_block_dumper.v1.endpoints.SubstrateReader.read` with the same
  endpoint list.

Each switch to another endpoint is logged once per stream, as `Chain reads moved to another endpoint`,
and each endpoint found behind as `Chain endpoint is behind another endpoint of its pool`, with
both heads, `failures_in_a_row` and `cooldown_seconds`. Logs and metrics name an endpoint by its
role, `main` or `backup-N`, and log its URL without credentials, path or query.

The same pool is public in `abstract_block_dumper.v1.endpoints`, for a project that wants it
for its own chain reads: `EndpointPool` chooses the endpoint and tracks transport cooldowns,
and `SubstrateReader` runs reads against the async `bittensor.Client` with a deadline. Its
`read_head` skips an endpoint that is behind, with a `HeadWatch` the project keeps for each
head it reads; default thresholds are exported as `MAX_HEAD_LAG_BLOCKS`, `HEAD_STALL_SECONDS`
and `HEAD_COMPARE_INTERVAL_SECONDS`. A project can also drive `EndpointPool` from a transport
of its own, such as an EVM JSON-RPC provider, reporting each outcome with `succeeded` or
`failed` and passing `HeadWatch.cooldowns()` as `extra_cooldowns`.

### 4. Start Celery Workers
In separate terminals, start Celery workers to execute tasks:
```bash
$ celery -A your_project worker --loglevel=info
```

When tasks declare `backfill_queue="block-backfill"`, use dedicated worker pools so live
work always retains execution capacity:

```bash
# Default/live queue only
$ celery -A your_project worker --loglevel=info --queues=celery --hostname=live@%h

# Backfill queue only
$ celery -A your_project worker --loglevel=info --queues=block-backfill --hostname=backfill@%h
```

Celery's default queue is named `celery` unless your application changes
`CELERY_TASK_DEFAULT_QUEUE`. Include every live queue named by a task's `celery_kwargs`
in the live worker's `--queues` list and every task-specific `backfill_queue` in the
corresponding backfill workers' lists.

See examples below:

Use the `@block_task` decorator with lambda conditions to create block processing tasks:

```python
from abstract_block_dumper.v1.decorators import block_task


# Process every block
@block_task
def process_every_block(block_number: int):
    print(f"Processing every block: {block_number}")


# Process every 10 blocks
@block_task(condition=lambda bn: bn % 10 == 0)
def process_every_10_blocks(block_number: int):
    print(f"Processing every 10 blocks: {block_number}")


# Process blocks only after finalization
@block_task(finalized=True)
def process_finalized_block(block_number: int):
    print(f"Processing finalized block: {block_number}")


# Process with multiple netuids
@block_task(
    condition=lambda bn, netuid: bn % 100 == 0,
    args=[{"netuid": 1}, {"netuid": 3}, {"netuid": 22}],
    backfilling_lookback=300,
    backfill_queue="high-priority-backfill",
    celery_kwargs={"queue": "high-priority"},
)
def process_multi_netuid_task(block_number: int, netuid: int):
    print(f"Processing block {block_number} for netuid: {netuid}")
```


### Task function contract

- `@block_task` and `@block_task()` are equivalent. The decorator returns the Celery task, so
  `.delay()` / `.apply_async()` work for manual runs.
- The function is called as `func(block_number=..., **args)`; the library passes the block
  number, not block data, and the task reads what it needs from the chain.
- `condition` receives the same keyword arguments. A non-callable `condition` raises
  `TypeError` at import time; a condition that raises is logged and skips only that task and
  args set for that block.
- Each dict in `args` is a separate unit of work with its own `TaskAttempt`, status and retry
  counter. Argument dicts must be JSON-serializable.
- `celery_kwargs` apply both to the task declaration and to every submission; `args`,
  `kwargs` and `eta` in it are ignored at submission because the library sets them.
- A function that declares `**kwargs` receives `_use_archive_network`. Backfills set it for blocks more than 300 behind the chain head. Retries keep an existing archive hint and also set it when the attempt will be at least 10 block intervals old at its retry time. This allows for archive nodes to lag behind the head. Ten intervals are two minutes at the default of 12 seconds per block. `BlockDumper` uses its configured `block_time_seconds`.
- The return value is stored in `TaskAttempt.execution_result`, so it must be
  JSON-serializable.

## Queue policies with `BlockDumper`

`BlockDumper` binds block tasks to queues that carry a policy: time limits, message TTL,
throttling and retries are set once on the queue instead of in `celery_kwargs`, Django
settings and on the broker. Tasks declared with `@block_task` are not affected.

### Requirements

- RabbitMQ as the broker; `memory://` is accepted in tests.
- Celery's prefork pool (the default): recovery relies on it killing a task at its hard time
  limit.
- Workers started without `--time-limit` and `--soft-time-limit`; set the limits on the queues.
- The dumper created next to the Celery app, usually in `your_project/celery.py`, so that
  `manage.py check` sees it.

### Declaring tasks

```python
# your_project/celery.py
from celery import Celery
from celery.signals import celeryd_init

from abstract_block_dumper.v1.dumper import BlockDumper, Queue, RetryPolicy

app = Celery("your_project")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()

dumper = BlockDumper(celery_app=app, block_time_seconds=12)

EVENTS_LIVE = Queue(
    "events-live",
    soft_time_limit=100,
    time_limit=120,
    message_ttl=60,
    retry=RetryPolicy(max_attempts=None, give_up_after_blocks=300),
)
EVENTS_BACKFILL = Queue(
    "events-backfill",
    soft_time_limit=100,
    time_limit=120,
    message_ttl=300,
    throttle=600,
    retry=RetryPolicy(max_attempts=None, give_up_after_blocks=7200),
)
# A rarely used task can keep live and backfill work on one queue.
MAINTENANCE = Queue("maintenance", soft_time_limit=540, time_limit=600, message_ttl=900, throttle=20)


@celeryd_init.connect
def on_worker_init(**kwargs) -> None:
    from abstract_block_dumper.v1.celery import setup_celery_tasks

    setup_celery_tasks()
```

```python
# your_app/block_tasks.py
from your_project.celery import EVENTS_BACKFILL, EVENTS_LIVE, MAINTENANCE, dumper


@dumper.block_task(live_queue=EVENTS_LIVE, backfill_queue=EVENTS_BACKFILL, backfilling_lookback=300)
def index_events(block_number: int): ...


@dumper.block_task(live_queue=MAINTENANCE, backfill_queue=MAINTENANCE, condition=lambda bn: bn % 100 == 0)
def record_chain_stats(block_number: int): ...
```

`dumper.block_task` takes the same arguments as `@block_task`, plus:

- `live_queue` (required): the queue for new head blocks.
- `backfill_queue`: the queue for lookback and `backfill_blocks_v1`; defaults to `live_queue`.

`Queue` takes a name and the optional settings below; the docstrings of `Queue` and
`RetryPolicy` describe them in full.

| Option | Meaning |
| --- | --- |
| `soft_time_limit`, `time_limit` | Celery time limits of every message sent to the queue, in seconds |
| `message_ttl` | Seconds a message may wait in the queue; an expired message is sent again later |
| `throttle` | Maximum number of attempts in flight on the queue; once reached, backfills pause until there is room |
| `retry` | `RetryPolicy`: `max_attempts` (default `3`), `give_up_after_blocks` and retry delays |

> [!IMPORTANT]
> Give every queue a `time_limit`, with a `soft_time_limit` a few seconds below it. A task
> without a hard time limit gets a default one based on
> `BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS`, and a task that needs longer is killed on every
> attempt.

Start live and backfill workers with explicit `-Q` lists, so backfills cannot take the
capacity of live work:

```bash
$ celery -A your_project worker -Q events-live,maintenance --hostname=live@%h
$ celery -A your_project worker -Q events-backfill --hostname=backfill@%h
```

- To run the tasks of one block by hand, use
  `python manage.py backfill_blocks_v1 --from-block N --to-block N --no-gap-detection`; a
  `.delay()` of a `BlockDumper` task runs nothing for a block without a recorded attempt.
- RabbitMQ cannot change the arguments of an existing queue, so a new `message_ttl` needs a
  new queue name, or the old queue drained and deleted first.

### Database writes of a task

The function runs in one transaction with the record of its outcome, so its database writes
commit together with `SUCCESS`, or with `FAILED` when it raises.

### Checking the setup

`manage.py check` warns about likely mistakes in the queue setup (ids
`abstract_block_dumper.W000` to `W006`). `block_dumper_queues_v1` lists every queue with its
policy, the attempts in flight, the messages waiting on the broker and its consumers:

```bash
$ python manage.py block_dumper_queues_v1
QUEUE            ROLE           MESSAGE_TTL  SOFT/HARD  THROTTLE  IN_FLIGHT  WAITING  CONSUMERS
events-live      live           60 s         100/120 s  -         4          4        2
events-backfill  backfill       300 s        100/120 s  600       600        540      0  no consumers
```

The live scheduler also logs a WARNING when a queue has attempts in flight but no consumers.

### Recovering attempts of `BlockDumper` tasks

The live scheduler's reconciliation sweep recovers:

- attempts whose worker died mid-task: once the hard time limit plus
  `BLOCK_DUMPER_RECOVERY_MARGIN_SECONDS` has passed, the attempt is retried by the queue's
  `RetryPolicy`;
- attempts whose message expired on a queue with a `message_ttl`: they are sent again;
- attempts whose message was lost: they are sent again once they count as stuck (see
  [Recovering stuck task attempts](#3-recovering-stuck-task-attempts)).

With `BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS = None` lost messages are not recovered, and a
dead worker's attempt is recovered only when its task has a hard time limit.

### Giving up attempts

`block_dumper_give_up_v1` stops the retries of a `BlockDumper` task, for example one that
fails on every block because of a bug:

```bash
$ python manage.py block_dumper_give_up_v1 --task index_events --from-block 100 --to-block 200 --dry-run
$ python manage.py block_dumper_give_up_v1 --task index_events --from-block 100 --to-block 200
```

Without `--from-block` and `--to-block` every block of the task is covered. A given-up
attempt is `FAILED` with `TaskAttempt.give_up_reason` set to `attempts`, `block_age` or
`manual`, and is never run again.

### Testing a project that uses `BlockDumper`

`MockBrokerContact` from `abstract_block_dumper.v1.testing` stands in for RabbitMQ: it records
every call and can simulate queue mismatches, queue stats and an unreachable broker.
`use_broker_contact` makes the library use it for a Celery app:

```python
import pytest

from abstract_block_dumper.v1.testing import MockBrokerContact, use_broker_contact
from your_project.celery import app


@pytest.fixture
def broker():
    with use_broker_contact(MockBrokerContact(app)) as contact:
        yield contact
```

Without `use_broker_contact`, an app on `memory://` gets a fresh `MockBrokerContact` on every
call.

## Backfilling Missed Blocks

Two mechanisms process blocks the live scheduler did not handle in real time, and a third
re-dispatches task attempts that were recorded but never ran.

### 1. Per-task lookback (`backfilling_lookback`)

Pass `backfilling_lookback=N` to `@block_task` to have the **live** scheduler keep the
trailing `N`-block window filled for that task. On every new head block `H`, in addition
to processing `H`, the scheduler (re)submits any block in `[H-N, H-1]` that this task has
**not** already completed and that is **not** currently in flight, still respecting the
task's `condition`. This self-heals gaps caused by scheduler downtime or skipped polls,
bounded to at most `N` blocks of catch-up per head.

```python
# On each new head, also (re)fill the previous 300 blocks for this task
@block_task(backfilling_lookback=300, backfill_queue="index-backfill")
def index_recent_blocks(block_number: int): ...
```

Only tasks that declare `backfilling_lookback` are backfilled this way. Already-succeeded
and in-flight (`PENDING`/`RUNNING`) blocks are skipped; failed blocks are retried subject
to the normal retry backoff. The whole mechanism can be disabled globally with
`BLOCK_DUMPER_LOOKBACK_ENABLED = False` (see [Configuration Options Reference](#configuration-options-reference)).
For tasks declared with `finalized=True`, the lookback window is anchored to the finalized
head instead of the latest chain head.

Set `backfill_queue` on a task to route its lookback submissions away from its normal
queue. The same queue is also used by the historical backfill command. Live submissions at
either head continue to use the queue from the task's `celery_kwargs`, or Celery's
default queue when none is declared. If `backfill_queue` is omitted, backfill and live
submissions use the same routing. Leading and trailing whitespace is stripped from a
configured `backfill_queue`; values that are empty after stripping, or are not strings,
raise `ValueError` when the task is decorated. Automatic retries preserve the queue used
for the original submission — it is recorded on the `TaskAttempt` row, so retries
re-dispatched by a worker and attempts re-dispatched by the reconciliation sweep (see
[Recovering stuck task attempts](#3-recovering-stuck-task-attempts)) both stay on it.

### 2. Historical backfill command (`backfill_blocks_v1`)

For large, one-off historical ranges, use the management command. By default it discovers
**gaps** (blocks missing from the database) in the range and backfills only those; pass
`--no-gap-detection` to process every block in the range.

```bash
# Backfill only the missing blocks (gaps) in a range
python manage.py backfill_blocks_v1 --from-block 1000000 --to-block 1100000

# Process the entire range, not just gaps
python manage.py backfill_blocks_v1 --from-block 1000000 --to-block 1100000 --no-gap-detection

# Preview what would be processed without executing anything
python manage.py backfill_blocks_v1 --from-block 1000000 --to-block 1100000 --dry-run

# Throttle submissions (seconds between blocks) and choose the network
python manage.py backfill_blocks_v1 --from-block 1000000 --to-block 1100000 --rate-limit 0.5 --network finney
```

If `--from-block` / `--to-block` are omitted, they default to the min / max block already
present in the database. Blocks older than ~300 from the current head are automatically
fetched via the archive network.

The historical command honors each task's `backfill_queue` annotation.

Like the live scheduler, it closes broken and expired database connections before every block,
so a database restart costs it no more than the block it was processing.

### 3. Recovering stuck task attempts

Every submission is recorded as a `TaskAttempt` row **before** the Celery message is sent,
and the worker only marks the row `SUCCESS` or `FAILED` once it has run. If the database or
the broker is unreachable in between, or a worker dies mid-task, the message is gone but the
row stays `PENDING` — and nothing in the normal flow would ever pick it up again. The same
applies to a `FAILED` row whose retry the worker could not enqueue.

The live scheduler therefore runs a periodic **reconciliation sweep**. An attempt counts as
stuck when its last expected activity is older than
`BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS`:

- `PENDING` / `RUNNING`: last dispatched (`updated_at`) before the cutoff, and any retry ETA
  (`next_retry_at`) also before it;
- `FAILED`: a retry was scheduled (`next_retry_at`) and its time passed the cutoff;
- in both cases, `attempt_count` is still below `BLOCK_DUMPER_MAX_ATTEMPTS`.

Each stuck attempt is reset to `PENDING` and re-dispatched on its recorded queue. The sweep sets the archive hint when the block is more than 300 behind the known head or the attempt is at least 10 block intervals old. A re-dispatch does not consume an attempt. The sweep skips rows locked by workers. If a slow message and its replacement both arrive, the worker's row lock and `PENDING` check prevent duplicate execution.

Each recovery is logged at WARNING and counted in the
`block_dumper_tasks_recovered_total{task_name,previous_status}` Prometheus counter. Tune the
timeout to exceed the longest time a message can legitimately wait in a queue plus execute —
deep backfills on a small worker pool may need a larger value — or set it to `None` to
stop this recovery of `@block_task` attempts. See `BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS` and
`BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE` in the
[Configuration Options Reference](#configuration-options-reference).

For protection at the Celery level as well — for example to keep a message on the broker
while a worker's database connection is down — pass the usual Celery options through
`celery_kwargs`, e.g. `celery_kwargs={"acks_late": True}`.

Attempts of `BlockDumper` tasks follow their own rules: see
[Recovering attempts of `BlockDumper` tasks](#recovering-attempts-of-blockdumper-tasks).


## Maintenance Tasks

### Cleanup Old Task Attempts

The framework provides a maintenance task to clean up old task records and maintain database performance:

```python
from abstract_block_dumper.v1.tasks import cleanup_old_tasks

# Delete tasks older than 7 days (default)
cleanup_old_tasks.delay()

# Delete tasks older than 30 days
cleanup_old_tasks.delay(days=30)
```

This task deletes all succeeded or unrecoverable failed tasks older than the specified number of days. It never deletes tasks with PENDING or RUNNING status to ensure ongoing work is preserved.

#### Running the Cleanup Task

**Option 1: Manual Execution**
```bash
# Using Django shell
python manage.py shell -c "from abstract_block_dumper.v1.tasks import cleanup_old_tasks; cleanup_old_tasks.delay()"
```

**Option 2: Cron Job (Recommended - once per day)**
```bash
# Add to crontab (daily at 2 AM)
0 2 * * * cd /path/to/your/project && python manage.py shell -c "from abstract_block_dumper.v1.tasks import cleanup_old_tasks; cleanup_old_tasks.delay()"
```

**Option 3: Celery Beat (Automated Scheduling)**

Add this to your Django `settings.py`:

```python
from celery.schedules import crontab

CELERY_BEAT_SCHEDULE = {
    "cleanup-old-tasks": {
        "task": "abstract_block_dumper.cleanup_old_tasks",
        "schedule": crontab(hour=2, minute=0),  # Daily at 2 AM
        "kwargs": {"days": 7},  # Customize retention period
    },
}
```

Then start the Celery beat scheduler:
```bash
celery -A your_project beat --loglevel=info
```

## Execution guarantees

- A database constraint keeps one `TaskAttempt` per block, task and args set. Submissions for
  units already `SUCCESS` or `RUNNING` are dropped, and a worker runs only attempts that are
  still `PENDING`, so duplicate broker deliveries are harmless.
- Workers lock the attempt row while running it; a second worker finding it locked does not
  run the function.
- Failed attempts are retried with the backoff described under
  [Staged retry settings](#staged-retry-settings) until `BLOCK_DUMPER_MAX_ATTEMPTS`, which
  includes the first run. Retries wait with a Celery `eta` and stay on the queue of their
  original submission.
- Cleaning up `SUCCESS` rows makes those blocks look missing to `backfill_blocks_v1` and to
  lookback fills, so choose the cleanup age with backfilling in mind.
- `BlockDumper` tasks claim attempts with a lease and retry by their queue's `RetryPolicy`
  instead; see [Queue policies with `BlockDumper`](#queue-policies-with-blockdumper).

## Observability

- **Metrics.** Install `abstract-block-dumper[prometheus]` to record Prometheus metrics;
  without `prometheus_client` every metric call is a no-op. Series are prefixed
  `block_dumper_`: `blocks_processed_total`, `tasks_submitted_total`, `current_block`,
  `block_lag`, `block_processing_seconds`, `task_executions_total`,
  `task_execution_seconds`, `task_retries_total`, `tasks_recovered_total`,
  `registered_tasks`, `pending_tasks`, `archive_network_requests_total`,
  `backfill_progress_percent`, `backfill_from_block` and `backfill_to_block`. Block metrics
  carry `mode` (`realtime`/`backfill`) and `source` (`latest`/`finalized`) labels.
  `BlockDumper` tasks add `task_lease_expired_total`, `messages_expired_total`,
  `tasks_given_up_total`, `inflight_tasks`, `queue_messages`, `queue_consumers` and
  `throttled_total`. Endpoint pools add `chain_endpoint_reads_total` and
  `chain_endpoint_failures_total`, labelled with `pool`, `endpoint` (`main`, `backup-1`, ...)
  and, for failures, `failure` (`timeout`, `refused`, `connection`, `error_answer`, `behind`).
  The package does not expose an HTTP endpoint; the scheduler and the backfill command are
  separate processes and need their own scrape targets.
- **Logs.** All logging goes through `structlog` with keyword context such as `block_number`,
  `executable_path`, `celery_task_id`, `queue` and `duration`; log configuration belongs to
  the host project.
- **Admin.** `TaskAttempt` is browsable read-only in Django admin, filterable by status and
  task and searchable by Celery task ID and block number. When a `BlockDumper` exists, it
  also shows the queue, lease and give-up fields, and filters by `give_up_reason` and
  `dispatch_queue`.

## Known limitations

- The live scheduler processes only the head block on each poll. Blocks produced between
  polls are covered only by `backfilling_lookback` or `backfill_blocks_v1`, and an old
  integer `BLOCK_DUMPER_START_FROM_BLOCK` does not replay history.
- Lookback windows are scanned inside the poll loop, so a large `backfilling_lookback` across
  many tasks delays the next poll; queue isolation protects worker capacity, not scheduler
  latency.
- `backfill_blocks_v1 --network` defaults to `finney` and ignores `BITTENSOR_NETWORK`; pass
  it explicitly on other networks.
- Gap detection in `backfill_blocks_v1` is per block: a block where any task succeeded is not
  reported as a gap. Per-task skipping still prevents duplicate work, but the gap summary
  can understate what is missing.
- The library's exceptions live in `abstract_block_dumper._internal` and have no stable
  import path.

## Configuration

### Required Django Settings

Add these settings to your Django `settings.py`:

```python
# Celery Configuration
CELERY_BROKER_URL = "redis://localhost:6379/0"
CELERY_RESULT_BACKEND = "redis://localhost:6379/0"

# Abstract Block Dumper specific settings
BITTENSOR_NETWORK = "finney"  # Options: 'finney', 'local', 'test', 'devnet', 'archive', or a ws(s):// URL
BITTENSOR_FALLBACK_ENDPOINTS = []  # ws(s):// endpoints of the same chain, read when the main one fails
BLOCK_DUMPER_START_FROM_BLOCK = "current"  # Options: None, 'current', or int
BLOCK_DUMPER_POLL_INTERVAL = 1  # seconds between polling for new blocks
BLOCK_DUMPER_LOOKBACK_ENABLED = True  # honor per-task backfilling_lookback (default True)
BLOCK_TASK_FAST_RETRY_ATTEMPTS = 2
BLOCK_TASK_FAST_RETRY_DELAY_SECONDS = 5
BLOCK_TASK_RETRY_BACKOFF_START_SECONDS = 60
BLOCK_TASK_RETRY_BACKOFF_MULTIPLIER = 2
BLOCK_DUMPER_MAX_ATTEMPTS = 6  # includes the initial execution
BLOCK_TASK_MAX_RETRY_DELAY_MINUTES = 1440  # maximum retry delay (24 hours)
```

## Configuration Options Reference

### `BITTENSOR_NETWORK`
- **Type:** `str`
- **Default:** `'finney'`
- **Description:** Which [Bittensor network](https://docs.learnbittensor.org/concepts/bittensor-networks) the live scheduler (`block_tasks_v1`) connects to, by name or as a `ws://` / `wss://` endpoint: the main endpoint of [its pool](#chain-endpoints-and-fallbacks). The historical `backfill_blocks_v1` command overrides this per run via its `--network` flag.

```python
BITTENSOR_NETWORK = "finney"
```

---

### `BITTENSOR_FALLBACK_ENDPOINTS`
- **Type:** `list[str]` or `None`
- **Default:** `None`, no fallback endpoints
- **Description:** `ws://` or `wss://` endpoints of the `BITTENSOR_NETWORK` chain the live scheduler reads when the main endpoint fails, in order; see [Chain endpoints and fallbacks](#chain-endpoints-and-fallbacks). Unset, `None` or empty, the scheduler reads the main endpoint alone. The scheduler refuses to start when an entry is not such a URL, or when `BITTENSOR_NETWORK` is neither a known network name nor one.

```python
BITTENSOR_FALLBACK_ENDPOINTS = ["wss://backup-1.example:443", "wss://backup-2.example:443"]
```

---

### `BLOCK_DUMPER_RPC_TIMEOUT`
- **Type:** `float`
- **Default:** `10.0`
- **Description:** Seconds one chain head read of the live scheduler may take, connecting included. A read that runs out of time fails its endpoint, which then sits out a cooldown. A head read that compares across endpoints gets a second window of the same length for the concurrent comparison and an optional third window for the warm primary re-read, so it can block for up to `3 * BLOCK_DUMPER_RPC_TIMEOUT` (plus refusal waits on the primary read).

```python
BLOCK_DUMPER_RPC_TIMEOUT = 10.0
```

---

### `BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS`
- **Type:** `int | None`
- **Default:** `10`
- **Valid Range:** Any non-negative integer, or `None`
- **Description:** How many blocks an endpoint's head may trail a previously seen head or another endpoint's head in a comparison before it is skipped as `behind` for that head. Set to `None` to disable lag checks and use `SubstrateReader.read` directly (for example when workers read only `BITTENSOR_NETWORK` and must not trail a backup chosen by the scheduler).

```python
BLOCK_DUMPER_MAX_ENDPOINT_LAG_BLOCKS = 10
```

---

### `BLOCK_DUMPER_HEAD_STALL_SECONDS`
- **Type:** `int | float`
- **Default:** `36.0` (or `3 * max(dumper.block_time_seconds)` when a `BlockDumper` is registered)
- **Valid Range:** Any finite positive number of seconds
- **Description:** How long an endpoint's head may stay at the same block before the live scheduler compares it against the other eligible endpoints out of cooldown.

```python
BLOCK_DUMPER_HEAD_STALL_SECONDS = 36.0
```

---

### `BLOCK_DUMPER_START_FROM_BLOCK`
- **Type:** `str | int | None`
- **Default:** `None`
- **Valid Range:** `None`, `'current'`, or any positive integer
- **Description:** Determines the starting block for processing when the scheduler first runs
  - `None` → Resume from the last block stored in the database for the tasks reading the same chain head, or that head's current block if there is none
  - `'current'` → Start from the current block of the chain head each task reads (the finalized head for `finalized=True` tasks); skips historical blocks
  - Integer → Start from a specific block number (e.g., `1000000`), for every task

  Each chain head resolves its own starting point, so a `finalized=True` task never inherits the latest head's position — which would make it skip the blocks that were already produced but not yet finalized at start-up.

```python
BLOCK_DUMPER_START_FROM_BLOCK = "current"
```

> **Performance Impact:** Starting from historical blocks may require significant processing time

---

### `BLOCK_DUMPER_POLL_INTERVAL`
- **Type:** `int`
- **Default:** `5`
- **Valid Range:** `1` to `3600` (seconds)
- **Description:** Seconds to wait between checking for new blocks

```python
BLOCK_DUMPER_POLL_INTERVAL = 5
```

> **Performance Impact:**
> - Lower values (1-2s): Near real-time processing, higher CPU/network usage
> - Higher values (10-60s): Reduced load but delayed processing
> - Very low values (<1s): May cause rate limiting

---

### `BLOCK_DUMPER_LOOKBACK_ENABLED`
- **Type:** `bool`
- **Default:** `True`
- **Description:** Global kill-switch for per-task lookback backfilling in the live scheduler. When `True`, tasks that declare `backfilling_lookback=N` have their trailing `N`-block window backfilled on every head advance (see [Backfilling Missed Blocks](#backfilling-missed-blocks)). Set to `False` to disable this behavior for all tasks without changing task code.

```python
BLOCK_DUMPER_LOOKBACK_ENABLED = True
```

---

### `BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS`
- **Type:** `int | float | None`
- **Default:** `1800` (30 minutes)
- **Description:** How long a task attempt may sit without progress before the live scheduler's reconciliation sweep treats it as stuck and re-dispatches it (see [Recovering stuck task attempts](#3-recovering-stuck-task-attempts)). Must exceed the longest time a message can legitimately wait in a queue plus execute. `BlockDumper` tasks without a hard time limit get one of at least this value. `None` disables the sweep of `@block_task` attempts and, for `BlockDumper` tasks, the default hard limit and recovery by age (see [Recovering attempts of `BlockDumper` tasks](#recovering-attempts-of-blockdumper-tasks)).

```python
BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS = 3600  # one hour
```

> **Performance Impact:** Too low a value re-dispatches slow-but-healthy messages; duplicates are harmless for correctness but waste worker slots. It also kills `BlockDumper` tasks that run on the default hard limit and need longer.

---

### `BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS`
- **Type:** `int | float`
- **Default:** `60`
- **Description:** Minimum seconds between two reconciliation sweeps in the live scheduler. It also paces the queue checks and the recovery of `BlockDumper` tasks.

```python
BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS = 120
```

---

### `BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE`
- **Type:** `int`
- **Default:** `200`
- **Description:** Maximum number of stuck attempts re-dispatched per sweep. After a long outage the backlog drains over several sweeps instead of flooding the broker at once. Attempts of `@block_task` and of `BlockDumper` tasks each get a batch of this size.

```python
BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE = 500
```

---

### `BLOCK_DUMPER_RECOVERY_MARGIN_SECONDS`
- **Type:** `int | float`
- **Default:** `10`
- **Description:** `BlockDumper` tasks only. Seconds added to a task's hard time limit before the sweep treats a running attempt as lost (see [Recovering attempts of `BlockDumper` tasks](#recovering-attempts-of-blockdumper-tasks)). Must be non-negative.

```python
BLOCK_DUMPER_RECOVERY_MARGIN_SECONDS = 30
```

---

### `BLOCK_DUMPER_THROTTLE_POLL_SECONDS`
- **Type:** `int | float`
- **Default:** `1`
- **Description:** `BlockDumper` tasks only. How often `backfill_blocks_v1` checks for room while a queue's `throttle` is full. Must be positive.

```python
BLOCK_DUMPER_THROTTLE_POLL_SECONDS = 5
```

---

### `BLOCK_DUMPER_MAX_ATTEMPTS`
- **Type:** `int`
- **Default:** `3`
- **Valid Range:** `1` to `10`
- **Description:** Maximum total executions, including the initial execution, before giving up

```python
BLOCK_DUMPER_MAX_ATTEMPTS = 5
```

> **Performance Impact:** Higher values increase resilience but may delay failure detection

---

### Staged retry settings

Defining any one of the following settings enables staged retry behavior. Unset staged
settings use the defaults shown below.

```python
BLOCK_TASK_FAST_RETRY_ATTEMPTS = 2
BLOCK_TASK_FAST_RETRY_DELAY_SECONDS = 5
BLOCK_TASK_RETRY_BACKOFF_START_SECONDS = 60
BLOCK_TASK_RETRY_BACKOFF_MULTIPLIER = 2
```

This configuration produces delays of 5 seconds, 5 seconds, 1 minute, 2 minutes, 4
minutes, and so on. `BLOCK_DUMPER_MAX_ATTEMPTS` includes the initial execution, so it must
be at least `FAST_RETRY_ATTEMPTS + 2` for the first exponential retry to run.

For retry number `n`, fast-retry count `F`, fast delay `I`, backoff starting delay `B`,
multiplier `R`, and maximum delay `C`, the delay is:

- `min(C, I)` when `n <= F`
- `min(C, max(I, B * R ** (n - F - 1)))` when `n > F`

#### `BLOCK_TASK_FAST_RETRY_ATTEMPTS`

- **Type:** `int`
- **Default:** `2` in staged mode
- **Valid Range:** Any non-negative integer
- **Description:** Number of retries that use the constant fast-retry delay

#### `BLOCK_TASK_FAST_RETRY_DELAY_SECONDS`

- **Type:** `int | float`
- **Default:** `5` in staged mode
- **Valid Range:** Any non-negative number of seconds
- **Description:** Delay used for every fast retry

#### `BLOCK_TASK_RETRY_BACKOFF_START_SECONDS`

- **Type:** `int | float`
- **Default:** `60` in staged mode
- **Valid Range:** Any non-negative number of seconds
- **Description:** Exponential delay used for the first retry after the fast-retry phase

#### `BLOCK_TASK_RETRY_BACKOFF_MULTIPLIER`

- **Type:** `int | float`
- **Default:** `2` in staged mode
- **Valid Range:** `1` or greater
- **Description:** Dimensionless multiplier applied to each successive exponential retry

The transition uses at least the fast-retry delay, and the multiplier cannot be less than
1, guaranteeing that retry delays never decrease.

> **Performance Impact:** More fast retries recover quickly from brief connectivity issues,
> but may add load while a dependency is unavailable.

---

### `BLOCK_TASK_RETRY_BACKOFF` (legacy)

- **Type:** `int`
- **Default:** `1`
- **Valid Range:** `1` to `60` (minutes)
- **Description:** Backward-compatible exponential base used only when none of the staged
  retry settings above is defined
- **Calculation:** Delay = `BLOCK_TASK_RETRY_BACKOFF ** attempt_count` minutes

An existing project with only this setting keeps exactly the previous behavior:

```python
BLOCK_TASK_RETRY_BACKOFF = 2  # delays remain 2, 4, 8, ... minutes
```

**Performance Impact:** Lower values retry faster but may overwhelm failing services

Internally, a legacy value `B` is equivalent to zero fast retries, a backoff starting delay
of `B` minutes, and a multiplier of `B`. If any staged setting is defined, staged mode takes
precedence and this legacy setting is ignored.
---

### `BLOCK_TASK_MAX_RETRY_DELAY_MINUTES`
- **Type:** `int`
- **Default:** `1440` (24 hours)
- **Valid Range:** `1` to `10080` (1 minute to 1 week)
- **Description:** Maximum delay (in minutes) between retry attempts, caps exponential backoff

```python
BLOCK_TASK_MAX_RETRY_DELAY_MINUTES = 720  # 12 hours max
```

> **Performance Impact:** Prevents extremely long delays while maintaining backoff benefits


## Example Project

The repository includes a complete working example in the `example_project/` directory that demonstrates:

- Django application setup with abstract-block-dumper
- Multiple task types defined with `@block_task` (every-block, conditional, multi-netuid,
  `backfilling_lookback`, and task-specific `backfill_queue` routing)
- Error handling with a randomly failing task
- Docker Compose setup with all required services
- Monitoring with Flower (Celery monitoring tool)

### Running the Example

```bash
cd example_project
docker-compose up --build
```

This starts:
- **Django application** (http://localhost:8000) - Admin interface (user: `admin`, password: `admin`)
- **Celery workers** - Execute block processing tasks
- **Block scheduler** - Monitors blockchain and schedules tasks
- **Flower monitoring** (http://localhost:5555) - Monitor Celery tasks
- **Redis & PostgreSQL** - Required services


## Development


Pre-requisites:
- [uv](https://docs.astral.sh/uv/)
- [nox](https://nox.thea.codes/en/stable/)
- [docker](https://www.docker.com/) and [docker compose plugin](https://docs.docker.com/compose/)


Ideally, you should run `nox -t format lint` before every commit to ensure that the code is properly formatted and linted.
Before submitting a PR, make sure that tests pass as well, you can do so using:
```
nox -t check # equivalent to `nox -t format lint test`
```

The RabbitMQ contact tests (`tests/contacts`) are skipped unless `BLOCK_DUMPER_TEST_RABBITMQ_URL`
points at a running broker. Start the one from `docker-compose.yml` and run the tests against it:
```
docker compose up -d --wait
BLOCK_DUMPER_TEST_RABBITMQ_URL=amqp://guest:guest@localhost:5672// nox -t check
```

The database restart tests (`tests/postgres`) are skipped unless `BLOCK_DUMPER_TEST_POSTGRES_URL`
points at a PostgreSQL server. The variable makes that server the test database of the whole run,
so run the directory on its own, against the server from `docker-compose.yml`:
```
docker compose up -d --wait
BLOCK_DUMPER_TEST_POSTGRES_URL=postgres://block_dumper:block_dumper123@localhost:5434/block_dumper nox -s test -- tests/postgres
```

If you wish to install dependencies into `.venv` so your IDE can pick them up, you can do so using:
```
uv sync --all-extras --dev
```

### Release process

Run `nox -s make_release -- X.Y.Z` where `X.Y.Z` is the version you're releasing and follow the printed instructions.
