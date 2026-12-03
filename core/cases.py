"""R1 minimal: investigation cases, a manual seed for later functionality (R4, R6, R8, R10).

A case is just a name with a description/source, a set of addresses (closed roles) and a set
of transactions, all entered by the analyst -- nothing is downloaded or verified here. Tables
are created idempotently in the investigation DB on the first write; a read against a DB that
never had a case written to it sees no tables and answers empty/404, never creating them.
"""
import logging
import re
import sqlite3
from contextlib import closing

from core import decisions
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

ROLES = ("victim", "attacker", "intermediary", "mixer", "refund", "contract", "other")
NETWORKS = ("eth", "bsc")

ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
HASH_RE = re.compile(r"^0x[0-9a-fA-F]{64}$")


def create_tables(connection):
    """Idempotent, fixed DDL literals only (no caller value ever reaches this SQL text)."""
    connection.execute(
        "CREATE TABLE IF NOT EXISTS t_cases (name text NOT NULL, description text, "
        "created_at integer NOT NULL, source text, UNIQUE(name))")
    connection.execute(
        "CREATE TABLE IF NOT EXISTS t_case_addresses (case_name text NOT NULL, address text NOT NULL, "
        "role text NOT NULL, label text, blockChain text NOT NULL, "
        "FOREIGN KEY(case_name) REFERENCES t_cases(name))")
    connection.execute(
        "CREATE TABLE IF NOT EXISTS t_case_transactions (case_name text NOT NULL, hash text NOT NULL, "
        "event text, blockChain text NOT NULL, FOREIGN KEY(case_name) REFERENCES t_cases(name))")


class CaseValidationError(Exception):
    """A 400: the message already names the offending field/value, ready for the client."""


class CaseAlreadyExists(Exception):
    """A 409: a case with that name is already stored."""


def _require_str(value, field):
    if not isinstance(value, str) or not value.strip():
        raise CaseValidationError(f"{field} is required")
    return value.strip()


def _validate_network(network, where):
    network = network or "eth"
    if network not in NETWORKS:
        raise CaseValidationError(f"Invalid network at {where}: use eth or bsc")
    return network


def validate_case(body):
    """Validate the whole body and return a normalized dict ready to store, or raise
    CaseValidationError naming the first offending field. Nothing is written here."""
    if not isinstance(body, dict):
        raise CaseValidationError("Invalid case body")

    name = _require_str(body.get("name"), "Case name")
    description = _optional_text(body.get("description"), "description")
    source = _optional_text(body.get("source"), "source")

    addresses = body.get("addresses") or []
    if not isinstance(addresses, list):
        raise CaseValidationError("Invalid case body")
    seen = set()
    normalized_addresses = []
    for index, entry in enumerate(addresses):
        where = f"addresses[{index}]"
        if not isinstance(entry, dict):
            raise CaseValidationError("Invalid case body")
        address = entry.get("address")
        if not isinstance(address, str) or not ADDRESS_RE.match(address or ""):
            raise CaseValidationError(
                f"Invalid address at {where}: expected 0x followed by 40 hex characters")
        address = address.lower()
        role = entry.get("role")
        if not isinstance(role, str) or role not in ROLES:
            raise CaseValidationError(
                f"Invalid role at {where}: use one of {', '.join(ROLES)}")
        if address in seen:
            raise CaseValidationError(f"Duplicated address at {where}")
        seen.add(address)
        network = _validate_network(entry.get("network"), where)
        normalized_addresses.append({
            "address": address, "role": role, "label": _optional_text(entry.get("label"), "label", where),
            "network": network,
        })

    transactions = body.get("transactions") or []
    if not isinstance(transactions, list):
        raise CaseValidationError("Invalid case body")
    normalized_transactions = []
    for index, entry in enumerate(transactions):
        where = f"transactions[{index}]"
        if not isinstance(entry, dict):
            raise CaseValidationError("Invalid case body")
        tx_hash = entry.get("hash")
        if not isinstance(tx_hash, str) or not HASH_RE.match(tx_hash or ""):
            raise CaseValidationError(
                f"Invalid hash at {where}: expected 0x followed by 64 hex characters")
        network = _validate_network(entry.get("network"), where)
        normalized_transactions.append({
            "hash": tx_hash.lower(), "event": _optional_text(entry.get("event"), "event", where),
            "network": network,
        })

    return {
        "name": name, "description": description, "source": source,
        "addresses": normalized_addresses, "transactions": normalized_transactions,
    }


def _name_exists(connection, name):
    return connection.execute("SELECT 1 FROM t_cases WHERE name = ?", (name,)).fetchone() is not None


def _optional_text(value, field, where=None):
    """Optional free-text fields must be text (or absent); anything else is a client error (400)."""
    if value is None or isinstance(value, str):
        return value
    location = f" at {where}" if where else ""
    raise CaseValidationError(f"Invalid {field}{location}: expected text")


def store_case(dbname, case):
    """Create the tables idempotently and insert the validated case in one transaction.
    Raises CaseAlreadyExists (409) without writing anything else, or DatabaseUnreadable
    if the DB cannot be opened for writing."""
    try:
        connection = db_connect(f"file:{dbname}?mode=rwc", uri=True)
    except sqlite3.Error as error:
        logger.error("Cases: investigation database unreadable: %s", error)
        raise decisions.DatabaseUnreadable(str(error)) from None
    with closing(connection):
        try:
            create_tables(connection)
            if _name_exists(connection, case["name"]):
                raise CaseAlreadyExists(case["name"])
            connection.execute(
                "INSERT INTO t_cases (name, description, created_at, source) "
                "VALUES (?, ?, strftime('%s','now'), ?)",
                (case["name"], case["description"], case["source"]))
            connection.executemany(
                "INSERT INTO t_case_addresses (case_name, address, role, label, blockChain) "
                "VALUES (?, ?, ?, ?, ?)",
                [(case["name"], a["address"], a["role"], a["label"], a["network"])
                 for a in case["addresses"]])
            connection.executemany(
                "INSERT INTO t_case_transactions (case_name, hash, event, blockChain) "
                "VALUES (?, ?, ?, ?)",
                [(case["name"], t["hash"], t["event"], t["network"])
                 for t in case["transactions"]])
            connection.commit()
        except sqlite3.IntegrityError:
            # INFO: UNIQUE(name) is the real guard: a concurrent request may insert between check and insert
            connection.rollback()
            raise CaseAlreadyExists(case["name"]) from None
        except sqlite3.Error as error:
            connection.rollback()
            logger.error("Cases: could not store case %s: %s", case["name"], error)
            raise decisions.DatabaseUnreadable(str(error)) from None
        except CaseAlreadyExists:
            connection.rollback()
            raise
    return case


def _tables_exist(connection):
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='t_cases'").fetchone()
    return row is not None


def _open_readonly(dbname):
    try:
        return db_connect(f"file:{dbname}?mode=ro", uri=True)
    except sqlite3.Error as error:
        if decisions.not_created_yet(error, dbname):
            return None
        logger.error("Cases: investigation database unreadable: %s", error)
        raise decisions.DatabaseUnreadable(str(error)) from None


def _exists(connection, query, args):
    """A case stored before any download has no investigation tables yet: a missing table
    means "not there yet", not an unreadable database (decisions.not_created_yet)."""
    try:
        return connection.execute(query, args).fetchone() is not None
    except sqlite3.OperationalError as error:
        if not decisions.not_created_yet(error):
            raise
        return False


def _downloaded(connection, address, blockchain):
    return _exists(connection, "SELECT 1 FROM t_address_detail WHERE address = ? AND blockChain = ?",
                   (address, blockchain))


def _tx_in_transactions(connection, tx_hash, blockchain):
    return _exists(connection, "SELECT 1 FROM t_transactions WHERE hash = ? AND blockChain = ?",
                   (tx_hash, blockchain))


def _tx_in_internals(connection, tx_hash, blockchain):
    return _exists(connection, "SELECT 1 FROM t_internals WHERE hash = ? AND blockChain = ?",
                   (tx_hash, blockchain))


def _tx_in_transfers(connection, tx_hash, blockchain):
    return _exists(connection, "SELECT 1 FROM t_transfers WHERE hash = ? AND blockChain = ?",
                   (tx_hash, blockchain))


def _tx_stored(connection, tx_hash, blockchain):
    return (_tx_in_transactions(connection, tx_hash, blockchain)
            or _tx_in_internals(connection, tx_hash, blockchain)
            or _tx_in_transfers(connection, tx_hash, blockchain))


def other_case_index(connection, name):
    """R6: (address, network) -> [{case, role, label}] for every address loaded in a case other
    than `name`, sorted by case name. Read-only; sqlite3.Error is for the caller."""
    index = {}
    rows = connection.execute(
        "SELECT address, blockChain, case_name, role, label FROM t_case_addresses "
        "WHERE case_name <> ? ORDER BY case_name", (name,)).fetchall()
    for address, blockchain, case_name, role, label in rows:
        index.setdefault((address, blockchain), []).append(
            {"case": case_name, "role": role, "label": label})
    return index


def list_cases(dbname):
    """Read-only: [{name, description, addresses, transactions, downloaded}] (counts).
    A DB without the case tables answers []."""
    connection = _open_readonly(dbname)
    if connection is None:
        return []
    try:
        with closing(connection):
            if not _tables_exist(connection):
                return []
            cases = connection.execute(
                "SELECT name, description FROM t_cases ORDER BY name").fetchall()
            result = []
            for name, description in cases:
                addresses = connection.execute(
                    "SELECT address, blockChain FROM t_case_addresses WHERE case_name = ?",
                    (name,)).fetchall()
                transactions = connection.execute(
                    "SELECT 1 FROM t_case_transactions WHERE case_name = ?", (name,)).fetchall()
                downloaded = sum(1 for address, blockchain in addresses
                                 if _downloaded(connection, address, blockchain))
                result.append({
                    "name": name, "description": description,
                    "addresses": len(addresses), "transactions": len(transactions),
                    "downloaded": downloaded,
                })
            return result
    except sqlite3.Error as error:
        logger.error("Cases: investigation database unreadable: %s", error)
        raise decisions.DatabaseUnreadable(str(error)) from None


def get_case(dbname, name):
    """Read-only: the case with each address carrying downloaded true|false and each
    transaction carrying stored true|false. None when the case/table does not exist."""
    connection = _open_readonly(dbname)
    if connection is None:
        return None
    try:
        with closing(connection):
            if not _tables_exist(connection):
                return None
            row = connection.execute(
                "SELECT name, description, created_at, source FROM t_cases WHERE name = ?",
                (name,)).fetchone()
            if row is None:
                return None
            case_name, description, created_at, source = row
            addresses = connection.execute(
                "SELECT address, role, label, blockChain FROM t_case_addresses "
                "WHERE case_name = ?", (case_name,)).fetchall()
            transactions = connection.execute(
                "SELECT hash, event, blockChain FROM t_case_transactions "
                "WHERE case_name = ?", (case_name,)).fetchall()
            return {
                "name": case_name, "description": description, "created_at": created_at,
                "source": source,
                "addresses": [
                    {"address": address, "role": role, "label": label, "network": blockchain,
                     "downloaded": _downloaded(connection, address, blockchain)}
                    for address, role, label, blockchain in addresses],
                "transactions": [
                    {"hash": tx_hash, "event": event, "network": blockchain,
                     "stored": _tx_stored(connection, tx_hash, blockchain)}
                    for tx_hash, event, blockchain in transactions],
            }
    except sqlite3.Error as error:
        logger.error("Cases: investigation database unreadable: %s", error)
        raise decisions.DatabaseUnreadable(str(error)) from None
