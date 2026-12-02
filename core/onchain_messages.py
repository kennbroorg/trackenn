#!/usr/bin/env python
# -*- encoding: utf-8 -*-

"""Decode the `input` hex of a transaction into on-chain message text (R2, S1).

A message is readable UTF-8 text, not an ABI-encoded contract call. Pure decoding,
no I/O: the DB query lives in get_messages below."""

import logging
import sqlite3
from contextlib import closing

from core.decisions import DatabaseUnreadable, not_created_yet
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

MIN_MESSAGE_LENGTH = 4
MIN_PRINTABLE_RATIO = 0.9


def _is_message_char(char):
    return char.isprintable() or char.isspace()


def decode_message(input_hex):
    """Return the decoded message text, or None if `input_hex` is not a message."""
    if not input_hex or not input_hex.startswith("0x"):
        return None

    hex_body = input_hex[2:]
    try:
        raw = bytes.fromhex(hex_body)
    except ValueError:
        return None

    raw = raw.rstrip(b"\x00")

    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None

    if len(text) < MIN_MESSAGE_LENGTH:
        return None

    printable = sum(1 for char in text if _is_message_char(char))
    if printable / len(text) < MIN_PRINTABLE_RATIO:
        return None

    return text


def get_messages(dbname, address, blockchain="eth"):
    """Read-only: messages of stored normal transactions where `address` is `from`
    or `to` (case-insensitive), ordered by timeStamp. Returns a list of dicts
    (hash, blockNumber, timeStamp, from, to, text). A DB not created yet has no messages;
    one that exists but cannot be read raises DatabaseUnreadable."""
    messages, _ = get_messages_and_skipped(dbname, address, blockchain)
    return messages


def get_messages_and_skipped(dbname, address, blockchain="eth"):
    """Same as get_messages, plus how many of the address's transactions were skipped
    because their input did not decode to a message (S4). Returns (messages, skipped).

    skipped always counts every non-message transaction of the address, independent of
    any later grouping/pagination (R21, decision counts refer to all messages, not a page)."""
    address = address.lower()
    # INFO: read-only URI never creates the file; a DB not initialised yet has no messages
    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            cursor = connection.cursor()
            # INFO: two indexed lookups (idx_transactions_from_lower / idx_transactions_to_lower,
            #       core/misc.py ensure_message_indexes) combined with UNION, so SQLite does not
            #       fall back to a full-table scan computing lower() on every row (R21, C4)
            cursor.execute(
                "SELECT hash, blockNumber, timeStamp, `from`, `to`, input "
                "FROM t_transactions WHERE blockChain = ? AND lower(`from`) = ? "
                "UNION "
                "SELECT hash, blockNumber, timeStamp, `from`, `to`, input "
                "FROM t_transactions WHERE blockChain = ? AND lower(`to`) = ? "
                "ORDER BY timeStamp ASC",
                (blockchain, address, blockchain, address),
            )
            rows = cursor.fetchall()
    except sqlite3.Error as error:
        if not_created_yet(error, dbname):
            return [], 0
        # INFO: a locked or broken DB must not look like "no messages" (R17)
        logger.error("Could not read messages of %s from %s: %s", address, dbname, error)
        raise DatabaseUnreadable(str(error)) from None

    messages = []
    skipped = 0
    for trx_hash, block_number, timestamp, from_addr, to_addr, input_hex in rows:
        text = decode_message(input_hex)
        if text is None:
            skipped += 1
            continue
        messages.append({
            "hash": trx_hash,
            "blockNumber": block_number,
            "timeStamp": timestamp,
            "from": from_addr,
            "to": to_addr,
            "text": text,
        })
    return messages, skipped


def group_messages(messages):
    """Group messages by (lower(from), lower(to), text) (R21, C1). Returns a list of
    {from, to, text, count, first_timeStamp, last_timeStamp, hashes} ordered by
    first_timeStamp; `messages` must already be ordered by timeStamp (every hash is kept,
    in that same time order, so no detail is lost behind the count)."""
    groups_by_key = {}
    order = []
    for message in messages:
        key = (message["from"].lower(), message["to"].lower(), message["text"])
        group = groups_by_key.get(key)
        if group is None:
            group = {
                "from": message["from"],
                "to": message["to"],
                "text": message["text"],
                "count": 0,
                "first_timeStamp": message["timeStamp"],
                "last_timeStamp": message["timeStamp"],
                "hashes": [],
            }
            groups_by_key[key] = group
            order.append(key)
        group["count"] += 1
        group["last_timeStamp"] = message["timeStamp"]
        group["hashes"].append(message["hash"])
    return [groups_by_key[key] for key in order]
