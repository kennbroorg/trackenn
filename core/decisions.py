#!/usr/bin/env python
# -*- encoding: utf-8 -*-

"""Evidence of automatic decisions (odd/tasks/created-contracts-cache.md, S5).

Whenever the backend decides something on the analyst's behalf (cuts a walk, serves cached
data, skips an address after an error) it records a decision so the UI can show what was
hidden, cut or assumed. A decision never deletes data: it says what was left out and why.

Shape: {code, scope, rule, reason, details}. `code` is a closed catalogue (CODES) the front
maps to a notice; `scope` is the address the decision affects; `rule` names the parameter or
rule that took it, so it can be audited and changed."""

import json
import logging
import os
import sqlite3
import time
from contextlib import closing

from core.api_client import redact
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

CODES = {
    "served_from_cache": "Data came from the local cache, not from a fresh API call",
    "cache_unavailable": "The cache could not be read or written; every call went to the API",
    "upstream_error": "The explorer API failed; some addresses were not expanded",
    "history_incomplete": "An account list hit its row cap; creations past it are missing",
    "call_cap_reached": "The per-query API call budget ran out; some addresses were not expanded",
    "depth_cap_reached": "The depth limit was reached and deeper creations exist; they were not listed",
    "depth_cut_unverified": "The depth limit was reached; deeper creations were not checked",
    "size_cap_reached": "The total contracts cap was reached; further contracts were dropped",
    "db_error": "The investigation database could not be read",
    "token_flagged": "The internal spam/phishing classifier tagged a token contract",
    "tag_removed": "A classifier tag the current rule would no longer set was removed",
    "balance_partial": "Collected history was cut; computed balances are bounds, not exact values",
    "balance_negative": "More left than entered; history is missing or the token behaves unusually",
    "balance_mismatch": "The computed balance differs from the live chain balance",
    "non_message_skipped": "Some transactions were not shown because their input is not readable text",
    "value_unreadable": "A stored numeric field was not a number and was counted as 0",
    "flow_risky": "Funds moved directly between the address and a mixer or a sanctioned address",
    "mixer_trail_lost": "Funds came out of a mixer; the trail cannot be followed back from there",
    "decimals_inconsistent": "One contract's stored tokenDecimal is not the same on every row",
    "selector_unknown": "A call selector could not be named by any available source",
    "selector_ambiguous": "Several pinned signatures fit a selector's calldata; none was chosen",
    "value_undecoded": "Some call parameters are dynamic types the decoder does not resolve",
    "pattern_partial": "Only the queried address's own transfers are stored; a flash loan or swap"
                        " spanning other contracts' legs can be missing",
    "flash_loan_suspect": "A borrow-and-repay shape with an implausible fee was not reported as a flash loan",
    "timeline_partial": "Some case addresses were never downloaded; their events can be missing",
    "links_partial": "Some case addresses were never downloaded; their links to other cases can be missing",
    "key_tx_unstored": "A case key transaction has no stored data; only its recorded event is shown",
    "kind_conflict": "An address signed a transaction and also has contract creation/verification"
                     " evidence; kept as contract, never silently resolved",
    "kind_unknown": "Some addresses have no stored signing or contract evidence",
}


class DatabaseUnreadable(Exception):
    """The investigation DB exists but could not be read (locked by a write in progress,
    corrupt, I/O error). Distinct from a DB not created yet, which is just no data (R17)."""


def not_created_yet(error, dbname=None):
    """True when a read-only open failed only because the DB or its table does not exist yet.
    sqlite answers "unable to open database file" both for a missing file and for an existing
    one it cannot open (permissions, read-only mount); only the missing file is "no data"."""
    message = str(error)
    if message.startswith("no such table"):
        return True
    if message == "unable to open database file":
        return dbname is None or not os.path.exists(dbname)
    return False


def make(code, scope, rule, reason, details=None):
    if code not in CODES:
        raise ValueError(f"Unknown decision code: {code}")
    # INFO: reasons often come from str(error); an explorer error may embed the request url
    return {"code": code, "scope": scope, "rule": rule, "reason": redact(reason), "details": details or {}}


def persist(dbname, endpoint, query_address, blockchain, decisions):
    """Append decisions to t_decisions so a later report can explain them. Never creates the
    DB file; a failure is logged and returned as False (the response still carries them)."""
    if not decisions:
        return True
    try:
        with closing(db_connect(f"file:{dbname}?mode=rw", uri=True)) as connection:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS t_decisions (created_at integer, endpoint text, "
                "query_address text, blockChain text, code text, scope text, rule text, "
                "reason text, details text)")
            now = int(time.time())
            connection.executemany(
                "INSERT INTO t_decisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(now, endpoint, query_address, blockchain, d["code"], d["scope"], d["rule"],
                  d["reason"], json.dumps(d["details"])) for d in decisions])
            connection.commit()
    except sqlite3.Error as error:
        logger.error("Could not persist %d decisions for %s: %s", len(decisions), query_address, error)
        return False
    return True


def persist_new(connection, endpoint, query_address, blockchain, decisions):
    """Append decisions to t_decisions on an already-open connection, skipping any whose
    (code, scope, rule, details) is already recorded for query_address (dedup across
    re-collection/re-tagging of the same address, decision-evidence-retrofit T1/T2).
    details is part of the key: two history_incomplete decisions for the same address and
    cap but different lists are different evidence. Commits on success."""
    if not decisions:
        return True
    connection.execute(
        "CREATE TABLE IF NOT EXISTS t_decisions (created_at integer, endpoint text, "
        "query_address text, blockChain text, code text, scope text, rule text, "
        "reason text, details text)")
    existing = set(connection.execute(
        "SELECT code, scope, rule, details FROM t_decisions WHERE query_address = ?", (query_address,)))
    new_decisions = []
    for decision in decisions:
        key = (decision["code"], decision["scope"], decision["rule"], json.dumps(decision["details"]))
        if key not in existing:
            existing.add(key)
            new_decisions.append(decision)
    if not new_decisions:
        return True
    now = int(time.time())
    connection.executemany(
        "INSERT INTO t_decisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(now, endpoint, query_address, blockchain, d["code"], d["scope"], d["rule"],
          d["reason"], json.dumps(d["details"])) for d in new_decisions])
    connection.commit()
    return True
