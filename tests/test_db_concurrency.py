"""DB concurrency (2026-12-02 incident): a reset while a collection retried left the DB
locked for minutes and lost the stored transactions. Connections wait for the lock,
the DB runs in WAL mode, collections never write indexes on start, and a reset never
deletes the DB under a running stream."""
import fcntl
import multiprocessing
import sqlite3
import threading
import time
from contextlib import closing

import pytest
from fastapi.testclient import TestClient

import app as app_module
from core import db as core_db, eth, misc

FRONT_ORIGIN = "http://127.0.0.1:4200"
CONFIG = {"ethscan": "XXX", "bscscan": "XXX", "level": "INFO"}


def init(path):
    list(misc.event_stream_checking({**CONFIG, "dbname": str(path), "action": "init"}))


def test_connect_waits_for_a_lock_instead_of_failing(db):
    holder = sqlite3.connect(db, check_same_thread=False)
    holder.execute("BEGIN EXCLUSIVE")
    threading.Timer(0.5, holder.rollback).start()

    start = time.time()
    with closing(core_db.connect(str(db))) as connection:
        connection.execute("INSERT INTO t_test VALUES (1)")
        connection.commit()

    assert time.time() - start >= 0.4
    holder.close()


def test_connect_uses_a_30_second_busy_timeout(db):
    with closing(core_db.connect(str(db))) as connection:
        assert connection.execute("PRAGMA busy_timeout").fetchone() == (30000,)


def test_connect_keeps_the_uri_mode(db):
    with closing(core_db.connect(f"file:{db}?mode=ro", uri=True)) as connection:
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            connection.execute("INSERT INTO t_test VALUES (1)")


def test_init_puts_a_new_db_in_wal_mode(tmp_path):
    path = tmp_path / "new.db"
    init(path)

    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_enable_wal_returns_the_resulting_mode(db):
    with closing(sqlite3.connect(db)) as connection:
        assert core_db.enable_wal(connection) == "wal"


def test_enable_wal_returns_the_mode_sqlite_actually_applies():
    # INFO: SQLite refuses WAL for an in-memory db and silently keeps 'memory'
    with closing(sqlite3.connect(":memory:")) as connection:
        assert core_db.enable_wal(connection) == "memory"


def test_init_warns_in_the_stream_when_wal_is_unavailable(monkeypatch, tmp_path):
    monkeypatch.setattr(core_db, "enable_wal", lambda connection: "memory")
    path = tmp_path / "new.db"

    events = list(misc.event_stream_checking({**CONFIG, "dbname": str(path), "action": "init"}))

    assert any("WAL mode unavailable (journal_mode=memory)" in event for event in events)
    assert all('"error": true' not in event for event in events)


def test_init_puts_an_existing_db_in_wal_mode_and_keeps_its_data(db):
    with closing(sqlite3.connect(db)) as connection:
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("INSERT INTO t_test VALUES (7)")
        connection.commit()

    init(db)

    with closing(sqlite3.connect(db)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert connection.execute("SELECT id FROM t_test").fetchall() == [(7,)]


def test_init_creates_the_message_indexes_on_an_existing_db(db):
    with closing(sqlite3.connect(db)) as connection:
        connection.execute("DROP INDEX idx_transactions_from_lower")
        connection.execute("DROP INDEX idx_transactions_to_lower")
        connection.commit()

    init(db)

    with closing(sqlite3.connect(db)) as connection:
        names = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {"idx_transactions_from_lower", "idx_transactions_to_lower"} <= names


def test_collection_start_does_not_write_indexes(db, monkeypatch):
    calls = []
    monkeypatch.setattr(misc, "ensure_message_indexes", lambda connection: calls.append(connection))
    params = {"config": {**CONFIG, "dbname": str(db)}, "address": "0xa", "network": "eth"}
    monkeypatch.setattr(eth, "get_trx_from_addresses_opt", lambda *a, **k: iter(()), raising=False)
    stream = eth.event_stream_ether(params)
    for _ in range(6):  # INFO: past the connection setup, before any explorer call
        next(stream, None)
    stream.close()

    assert calls == []


@pytest.fixture
def client(db):
    app_module.app.state.config = {**CONFIG, "dbname": str(db)}
    with TestClient(app_module.app) as test_client:
        yield test_client


def test_reset_is_refused_while_a_stream_runs_and_keeps_the_db(client, db):
    with app_module.active_stream():
        response = client.post("/reset_db", headers={"Origin": FRONT_ORIGIN})

    assert response.status_code == 409
    assert response.json() == {"msg": "An investigation is loading, wait for it to finish before resetting",
                               "deleted": False, "error": True}
    assert db.exists()


def test_reset_works_again_once_the_stream_ends(client, db):
    with app_module.active_stream():
        pass

    response = client.post("/reset_db", headers={"Origin": FRONT_ORIGIN})

    assert response.status_code == 200
    assert response.json()["deleted"] is True
    assert not db.exists()


def test_streams_count_as_active_until_they_end(client):
    seen = []

    def generator():
        seen.append(app_module.streams_running())
        yield "data:{}\n\n"

    client.app.add_api_route("/_test_stream", lambda: app_module.event_stream(generator()))
    client.get("/_test_stream")

    assert seen == [1]
    assert app_module.streams_running() == 0


def test_reset_deletes_the_wal_files_too(db):
    init(db)
    with closing(sqlite3.connect(db)) as connection:
        connection.execute("INSERT INTO t_test VALUES (1)")
        connection.commit()
        wal, shm = db.with_name(db.name + "-wal"), db.with_name(db.name + "-shm")
        assert wal.exists()

    result = misc.reset_db(str(db))

    assert result == {"msg": "Database deleted", "deleted": True, "error": False}
    assert not db.exists() and not wal.exists() and not shm.exists()


def _hold_shared_lock(lock_path, ready, release):
    import os
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
    fcntl.flock(fd, fcntl.LOCK_SH)
    ready.set()
    release.wait()
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)


def test_reset_is_refused_while_another_process_holds_the_stream_lock(client, db):
    ready = multiprocessing.Event()
    release = multiprocessing.Event()
    lock_path = app_module.stream_lock_path(str(db))
    proc = multiprocessing.Process(target=_hold_shared_lock, args=(lock_path, ready, release))
    proc.start()
    try:
        assert ready.wait(5)

        response = client.post("/reset_db", headers={"Origin": FRONT_ORIGIN})

        assert response.status_code == 409
        assert response.json() == {"msg": "An investigation is loading, wait for it to finish before resetting",
                                   "deleted": False, "error": True}
        assert db.exists()
    finally:
        release.set()
        proc.join(5)

    response = client.post("/reset_db", headers={"Origin": FRONT_ORIGIN})

    assert response.status_code == 200
    assert response.json()["deleted"] is True
    assert not db.exists()


def test_a_stream_that_crashes_ends_with_an_error_event_instead_of_dropping_the_connection():
    def generator():
        yield "data:{}\n\n"
        raise sqlite3.OperationalError("database is locked")

    events = list(app_module.tracked(generator()))

    assert events[-1] == 'data:{"msg": "Error: database is locked", "end": true, "error": true, "content": {}}\n\n'


def test_a_client_disconnect_releases_the_stream_without_waiting_for_the_generator():
    # INFO: Starlette abandons the worker thread on disconnect; the generator never resumes,
    #       so the count must follow the response, not the generator (verify, 2026-12-02)
    import anyio

    def generator():
        # INFO: a step already inside next() runs to its end (threads cannot be interrupted);
        #       the remaining steps never run, and the count drops without them
        for _ in range(6):
            yield "data:{}\n\n"
            time.sleep(0.3)

    async def receive():
        await anyio.sleep(0.1)
        return {"type": "http.disconnect"}

    async def send(message):
        pass

    async def run():
        scope = {"type": "http", "asgi": {"spec_version": "2.0"}, "method": "GET", "headers": []}
        start = time.time()
        await app_module.event_stream(generator())(scope, receive, send)
        return time.time() - start, app_module.streams_running()

    elapsed, running = anyio.run(run)

    assert elapsed < 1
    assert running == 0


def test_the_stream_error_event_masks_api_keys():
    def generator():
        raise ValueError("GET https://api.etherscan.io/v2/api?module=account&apikey=SECRET123 failed")
        yield

    events = list(app_module.tracked(generator()))

    assert "SECRET123" not in events[-1]
    assert "apikey=***" in events[-1]
