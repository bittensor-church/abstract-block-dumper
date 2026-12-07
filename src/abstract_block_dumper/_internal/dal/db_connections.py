"""
Database connection upkeep for the long-running loops.

Django checks its connections only around a request and Celery only around a task; a process
that loops on its own, like the scheduler or a backfill, gets neither. A connection the database
dropped under it - a PostgreSQL restart, a terminated backend - then stays in place, and every
later query fails with `the connection is closed` until the process is restarted.
"""

from django.db import connections


def close_stale_connections() -> None:
    """
    Close every connection that broke or outlived `CONN_MAX_AGE`, so the next query opens a new one.

    What Django does before and after every request and Celery around every task. A connection
    inside a transaction is left alone: closing it would end that transaction, and the loops never
    hold one between steps, so only a caller's own enclosing transaction is ever spared.
    """
    for connection in connections.all():
        if not connection.in_atomic_block:
            connection.close_if_unusable_or_obsolete()
