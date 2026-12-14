# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This project uses [*towncrier*](https://towncrier.readthedocs.io/) and the changes for the
upcoming release can be found in [changelog.d](changelog.d).

<!-- towncrier release notes start -->

## [0.3.0](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.3.0) - 2026-12-14

### Removed

- Dropped support for Django older than 5.2. Django 3.2 and 4.2 are past their upstream end of life, and keeping them meant staying on APIs the 6.x series has removed.

### Changed

- Raised the bittensor SDK minimum to 11.3.0. The scheduler now reads the finalized head through the SDK's `finalized_block`, on the same connection it uses for the latest head.
- `BLOCK_DUMPER_RPC_TIMEOUT` now bounds every chain head read of the live scheduler, connecting included, and defaults to 10 seconds. A silent endpoint used to hold the scheduler for about five minutes of SDK retries. Without `BITTENSOR_FALLBACK_ENDPOINTS`, the live scheduler no longer falls back to the SDK's public endpoints of `finney` (`wss://lite.chain.opentensor.ai:443`, `wss://lite.sub.latent.to:443`); list them in the setting to keep them. The scheduler now refuses to start when a fallback endpoint is not a `ws://` or `wss://` URL, or when `BITTENSOR_NETWORK` is neither a known network name nor such a URL.

### Fixed

- Retries preserve the archive hint and switch to the archive network once the attempt reaches 10 block intervals at its retry time. Stuck-task recovery also uses attempt age when the chain head is unknown. Long `@block_task` backfills now refresh the head every minute, as `BlockDumper` backfills already did.

### Added

- Added `BITTENSOR_FALLBACK_ENDPOINTS`, endpoints of the `BITTENSOR_NETWORK` chain the live scheduler reads when the main endpoint fails. A failed endpoint sits out a cooldown of 1 minute, doubled with each further failure in a row up to 10 minutes, and reads return to the main endpoint once its cooldown is over. Unset, the scheduler reads the main endpoint alone, without the SDK's public endpoints. The pool is public in `abstract_block_dumper.v1.endpoints` (`EndpointPool`, `SubstrateReader`, `ChainReadTimeoutError` for a read past its deadline, `BlockNotOnEndpointError` for a read function to pass a block its endpoint lacks to the next one, and `EndpointFaultError` for a read function to fail an endpoint that answered with an error a working endpoint never gives), with the metrics `block_dumper_chain_endpoint_reads_total` and `block_dumper_chain_endpoint_failures_total`.
- Added support for Django 6.0 and 6.1. Both are tested against Python 3.12 - 3.14; Django 6.0 dropped Python 3.11, so that combination is not part of the matrix.


## [0.2.1](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.2.1) - 2026-12-07

### Fixed

- `block_tasks_v1` and `backfill_blocks_v1` now reconnect after the database drops their connection, e.g. on a PostgreSQL restart; previously every later query failed with `the connection is closed` until the process was restarted by hand, and `backfill_blocks_v1` skipped every remaining block. Before every poll (and every backfilled block) they close the connections that broke or outlived `CONN_MAX_AGE`, so with the default `CONN_MAX_AGE = 0` the scheduler opens a new connection on every poll.


## [0.2.0](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.2.0) - 2026-11-06

### Added

- Added `BlockDumper` (`abstract_block_dumper.v1.dumper`) for block tasks bound to queues with time limits, message TTL, throttling and a retry policy; its tasks are retried when their worker dies mid-execution. Added the `block_dumper_queues_v1` and `block_dumper_give_up_v1` commands, `manage.py check` warnings, queue metrics, and `MockBrokerContact` with `use_broker_contact` (`abstract_block_dumper.v1.testing`) for tests. Requires RabbitMQ and Celery's prefork pool. Migrations 0003-0006 alter `TaskAttempt`; on PostgreSQL their index builds block writes to that table while they run.


## [0.1.12](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.12) - 2026-10-16

### Fixed

- A database connectivity error while a worker claims a task attempt is now logged as an error and propagated, instead of being reported at INFO as lock contention by another worker.
- Task attempts left `PENDING`/`RUNNING` after a database, broker or worker failure, and `FAILED` attempts whose retry was never enqueued, are now re-dispatched automatically by the live scheduler (`block_tasks_v1`); previously they were skipped forever and could only be revived by running `backfill_blocks_v1` by hand. Configure with `BLOCK_DUMPER_STALE_TASK_TIMEOUT_SECONDS`, `BLOCK_DUMPER_STALE_TASK_SWEEP_INTERVAL_SECONDS` and `BLOCK_DUMPER_STALE_TASK_SWEEP_BATCH_SIZE`.


## [0.1.11](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.11) - 2026-08-18

- Added optional fast retries for failed tasks
- Added explicit support for Python 3.14 and Django 5.2 and upgraded several libraries


## [0.1.10](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.10) - 2026-08-14

- Added optional custom backfill queue to separate live from backfill tasks.
- Added flag to have tasks process the latest finalized block as opposed to the latest head.


## [0.1.9](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.9) - 2026-08-05

### Changed

- Upgraded bittensor SDK requirement to >=11.0.1 and migrated from the removed `Subtensor.get_current_block()` method to the `Subtensor.block` property.


## [0.1.8](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.8) - 2026-07-01

### Fixed

- The `BITTENSOR_NETWORK` Django setting is now honored by the live block scheduler (`block_tasks_v1`); previously the scheduler always connected to `finney` regardless of the setting.


## [0.1.7](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.7) - 2026-07-01

### Added

- The live block scheduler now honors each task's `backfilling_lookback`, backfilling the trailing block window on every new head via the shared `WindowBackfiller` (skipping already-executed and in-flight blocks). Gated by the new `BLOCK_DUMPER_LOOKBACK_ENABLED` setting (default on).


## [0.1.6](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.6) - 2026-02-04

No significant changes.


## [0.1.5](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.5) - 2026-02-04

No significant changes.


## [0.1.3](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.3) - 2026-02-04

No significant changes.


## [0.1.2](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.2) - 2026-01-12

No significant changes.


## [0.1.1](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.1) - 2025-12-18

No significant changes.


## [0.1.0](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.1.0) - 2025-12-10

No significant changes.


## [0.0.9](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.9) - 2025-12-04

No significant changes.


## [0.0.8](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.8) - 2025-12-04

No significant changes.


## [0.0.7](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.7) - 2025-12-01

No significant changes.


## [0.0.6](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.6) - 2025-11-26

No significant changes.


## [0.0.4](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.4) - 2025-11-17

No significant changes.


## [0.0.5](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.5) - 2025-11-17

No significant changes.


## [0.0.2](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.2) - 2025-10-24

No significant changes.


## [0.0.1](https://github.com/bactensor/abstract-block-dumper/releases/tag/v0.0.1) - 2025-10-21

No significant changes.
