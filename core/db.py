"""One way to open the investigation DB.

SQLite allows a single writer at a time. Without a busy timeout a second writer fails at
once with "database is locked" (2026-12-02: a reset racing a retried collection lost the
stored transactions). Every connection waits up to BUSY_TIMEOUT seconds for the lock;
the init pass puts the file in WAL mode so readers never block the writer."""
import sqlite3

BUSY_TIMEOUT = 30


def connect(database, **kwargs):
    # INFO: sqlite3.connect is looked up at call time so tests can still force timeout=0
    kwargs.setdefault("timeout", BUSY_TIMEOUT)
    return sqlite3.connect(database, **kwargs)


def enable_wal(connection):
    """Persistent: stored in the file, so it holds for every later connection. SQLite can
    refuse WAL (e.g. an in-memory db, or some network filesystems) and silently keep
    another mode, so the caller gets the mode actually applied back to decide what to do."""
    mode, = connection.execute("PRAGMA journal_mode=WAL").fetchone()
    return mode.lower()
