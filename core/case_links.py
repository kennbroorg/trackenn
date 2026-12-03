"""R6: links between loaded cases, from stored data only (odd/tasks/backend-backlog-c.md, T26, S19).

Two generic link kinds, with no case-specific constant:
  shared_address -- the same address (same network) is loaded in this case and in another one
  counterparty   -- a stored movement (normal tx, internal transfer, token transfer; same
                    network) between an address of this case and an address of another case
                    that is not also an address of this case; grouped per (this address, other
                    address, other case, direction) with count, every hash and totals per symbol

A case address that was never downloaded leaves links_partial: its counterparty links can be
missing. Read-only except decisions.
"""
import logging
import sqlite3
from collections import defaultdict
from contextlib import closing

from core import cases, decisions, timeline
from core.balances import to_int, to_units, track_unreadable
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

ENDPOINT = "/cases/{name}/links"


def _shared_addresses(case, others):
    shared = []
    for entry in case["addresses"]:
        for other in others.get((entry["address"], entry["network"]), []):
            shared.append({
                "address": entry["address"], "network": entry["network"],
                "role": entry["role"], "label": entry["label"],
                "other_case": other["case"], "other_role": other["role"],
                "other_label": other["label"]})
    return shared


def _track_row_unreadable(unreadable, case_addresses, table, row):
    """Same shape/helper as /balances, /risk-flows and the timeline: core.balances.track_unreadable,
    scoped to the token contract for an ERC-20 row, or to the case address side otherwise."""
    if table == "t_transfers":
        scope, fields = str(row["contractAddress"]).lower(), ("value", "tokenDecimal", "timeStamp")
    else:
        sender, receiver = str(row["from"]).lower(), str(row["to"]).lower()
        scope = sender if sender in case_addresses else receiver
        fields = ("value", "timeStamp")
    track_unreadable(unreadable, scope, row, fields)


def _counterparties(connection, case, others, unreadable):
    role_map = {entry["address"]: entry for entry in case["addresses"]}
    by_network = defaultdict(set)
    for entry in case["addresses"]:
        by_network[entry["network"]].add(entry["address"])

    groups = {}
    for blockchain, case_addresses in by_network.items():
        data = timeline.read_network(connection, blockchain, case_addresses)
        for table, is_native in (("t_transactions", True), ("t_internals", True), ("t_transfers", False)):
            for row in data[table]:
                _track_row_unreadable(unreadable, case_addresses, table, row)
                if is_native and str(row.get("isError")) == "1":
                    continue
                for address, other_address, direction in timeline.sides(row, case_addresses):
                    if other_address in case_addresses:
                        continue
                    token, symbol, decimals = timeline.movement_amount(row, is_native, blockchain)
                    for other in others.get((other_address, blockchain), []):
                        key = (address, blockchain, other["case"], other_address, direction)
                        group = groups.setdefault(key, {
                            "other": other, "rows": [], "totals": {}})
                        group["rows"].append((timeline.timestamp_or_none(row["timeStamp"]), str(row["hash"])))
                        total = group["totals"].setdefault(token, {"symbol": symbol, "decimals": decimals, "raw": 0})
                        total["raw"] += to_int(row["value"])

    result = []
    for key in sorted(groups):
        address, blockchain, other_case, other_address, direction = key
        group = groups[key]
        group["rows"].sort(key=lambda item: (item[0] is None, item[0] or 0, item[1]))
        hashes = list(dict.fromkeys(row_hash for _ts, row_hash in group["rows"]))
        tokens = {}
        for total in group["totals"].values():
            tokens[str(total["symbol"])] = to_units(total["raw"], total["decimals"])
        entry = role_map[address]
        result.append({
            "address": address, "network": blockchain, "role": entry["role"], "label": entry["label"],
            "other_case": other_case, "other_address": other_address,
            "other_role": group["other"]["role"], "other_label": group["other"]["label"],
            "direction": direction, "count": len(group["rows"]), "hashes": hashes, "tokens": tokens})
    return result


def _persist(dbname, name, found):
    if not found:
        return
    try:
        with closing(db_connect(f"file:{dbname}?mode=rw", uri=True)) as connection:
            decisions.persist_new(connection, ENDPOINT, name, None, found)
    except sqlite3.Error as error:
        logger.error("Case links: could not persist %d decisions for case %s: %s", len(found), name, error)


def get_links(dbname, name):
    """{case, shared_addresses, counterparties, decisions}, or None for an unknown case."""
    case = cases.get_case(dbname, name)
    if case is None:
        return None
    unreadable = {}
    shared, counterparties = [], []
    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            others = cases.other_case_index(connection, name)
            shared = _shared_addresses(case, others)
            counterparties = _counterparties(connection, case, others, unreadable)
    except sqlite3.Error as error:
        if not decisions.not_created_yet(error):
            logger.error("Case links: investigation database unreadable: %s", error)
            raise decisions.DatabaseUnreadable(str(error)) from None

    found = []
    undownloaded = sorted(entry["address"] for entry in case["addresses"] if not entry["downloaded"])
    if undownloaded:
        found.append(decisions.make(
            "links_partial", name, "undownloaded case address",
            "Some case addresses were never downloaded; their links to other cases can be missing",
            {"addresses": undownloaded}))
    for scope in sorted(unreadable):
        entry = unreadable[scope]
        details = {"count": entry["count"], "fields": sorted(entry["fields"]), "hashes": entry["hashes"]}
        logger.warning("Case links: unreadable stored value for %s: %s", scope, details)
        found.append(decisions.make(
            "value_unreadable", scope, "non-numeric stored value counted as 0",
            "A stored numeric field was not a number and was counted as 0", details))
    _persist(dbname, name, found)
    return {"case": name, "shared_addresses": shared, "counterparties": counterparties,
            "decisions": found}
