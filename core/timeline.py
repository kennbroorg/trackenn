"""R4: case timeline, from stored data only (odd/tasks/backend-backlog-c.md, T18, S16).

Builds a read-only event timeline for an investigation case: every stored transaction,
internal transfer and token transfer touching the case's own addresses, classified by
generic rules that know nothing about any particular case (TL8) -- each rule is the same
judgment another endpoint already makes, reused here instead of re-implemented:
  creation      -- tx with no `to` (core.calls.classify_kind)
  message       -- readable on-chain text (core.onchain_messages.decode_message)
  mixer_in/out  -- counterparty labelled a mixer (core.risk_flows.kinds_for)
  sanctioned    -- counterparty in a sanction list (core.risk_flows.kinds_for)
  flash_loan    -- borrow/repay balance within one tx (core.patterns.flash_loans)
  case_transfer -- both sides of a movement are case addresses; consecutive transfers of the
                   same ordered pair and token, with no other event of that pair in between,
                   merge into one event with count/total/every hash (no amount threshold)
  case_link     -- R6 (S19): the counterparty of a case address is an address of another loaded
                   case (and not of this one); carries linked_cases, and the counterparty's
                   mixer/sanctioned label kinds as risk instead of a separate risk event
  key           -- one of the case's own key transactions; merges into a derived event that
                   shares its hash, or stands alone (null timeStamp, key_tx_unstored) when
                   nothing was ever downloaded for it

Each row (one normal tx, one internal transfer, one token transfer) carries at most one of
creation/message/mixer_in/mixer_out/sanctioned/case_transfer, chosen by priority (creation and
message only apply to normal transactions; a row between two case addresses is a case_transfer;
otherwise a labelled counterparty makes it a risk event; anything else is not shown). flash_loan
is a separate, transaction-level overlay: it can coexist with another row's event in the same tx.
Message events are then grouped by (sender, recipient, text), same rule as /messages group=true,
except a message whose hash is a case key tx is excluded from the group and stays standalone.

An unreadable stored value or timeStamp (non-numeric text) leaves a value_unreadable decision,
like /balances and /risk-flows; an unreadable timeStamp sorts with the unstored key txs, at the
end, instead of being silently coerced to epoch 0.

No case-specific constant (address, amount, protocol name, event text) appears in this module;
every address and label comes from the case itself or from stored labels/data.
"""
import json
import logging
import sqlite3
from collections import defaultdict
from contextlib import closing

from core import calls, cases, decisions, patterns, risk_flows
from core.balances import _is_unreadable, to_int, to_units, track_unreadable
from core.onchain_messages import decode_message, group_messages
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

ENDPOINT = "/cases/{name}/timeline"
NATIVE_SYMBOL = {"eth": "ETH", "bsc": "BNB"}
NATIVE_DECIMALS = 18
KINDS = ("creation", "mixer_in", "mixer_out", "sanctioned", "flash_loan", "message",
         "case_transfer", "case_link", "key")


class InvalidKinds(Exception):
    """One or more requested kinds are not in KINDS; the message names the valid ones."""

    def __init__(self, invalid):
        self.invalid = invalid
        super().__init__(f"Invalid kinds: {', '.join(invalid)}. Valid kinds: {', '.join(KINDS)}")


def _rows(cursor):
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def read_network(connection, blockchain, addresses):
    """Every stored row of this network where a case address is a party, plus every labelled
    address of this network's label source. Read-only; raises nothing here, sqlite3.Error is
    for the caller. The address set is bound as a single JSON string and unpacked by SQLite's
    own json_each, instead of interpolating one "?" per value into the SQL text."""
    if not addresses:
        return {"t_transactions": [], "t_internals": [], "t_transfers": [], "labels": []}
    address_json = json.dumps(sorted(addresses))
    # INFO: fixed single-line SQL literals (core/risk_flows.py style); caller values are bound
    #       parameters only, the address set is a single JSON parameter unpacked by json_each
    data = {
        "t_transactions": _rows(connection.execute("SELECT hash, `from`, `to`, value, timeStamp, isError, input, contractAddress FROM t_transactions WHERE blockChain = ? AND (lower(`from`) IN (SELECT value FROM json_each(?)) OR lower(`to`) IN (SELECT value FROM json_each(?)))", (blockchain, address_json, address_json))),  # noqa: E501
        "t_internals": _rows(connection.execute("SELECT hash, `from`, `to`, value, timeStamp, isError FROM t_internals WHERE blockChain = ? AND (lower(`from`) IN (SELECT value FROM json_each(?)) OR lower(`to`) IN (SELECT value FROM json_each(?)))", (blockchain, address_json, address_json))),  # noqa: E501
        "t_transfers": _rows(connection.execute("SELECT hash, `from`, `to`, value, timeStamp, contractAddress, tokenSymbol, tokenDecimal FROM t_transfers WHERE blockChain = ? AND (lower(`from`) IN (SELECT value FROM json_each(?)) OR lower(`to`) IN (SELECT value FROM json_each(?)))", (blockchain, address_json, address_json))),  # noqa: E501
    }
    label_chain = risk_flows.LABEL_CHAIN.get(blockchain)
    data["labels"] = connection.execute(
        "SELECT lower(address), name, labels FROM t_labels WHERE blockChain = ?",
        (label_chain,)).fetchall() if label_chain else []
    return data


def _key_tx_rows(connection, blockchain, hashes):
    """Same json_each binding as read_network, for a set of transaction hashes."""
    if not hashes:
        return {"t_transactions": [], "t_internals": [], "t_transfers": []}
    hash_json = json.dumps(sorted(hashes))
    return {
        "t_transactions": _rows(connection.execute("SELECT hash, `from`, `to`, value, timeStamp FROM t_transactions WHERE blockChain = ? AND lower(hash) IN (SELECT value FROM json_each(?))", (blockchain, hash_json))),  # noqa: E501
        "t_internals": _rows(connection.execute("SELECT hash, `from`, `to`, value, timeStamp FROM t_internals WHERE blockChain = ? AND lower(hash) IN (SELECT value FROM json_each(?))", (blockchain, hash_json))),  # noqa: E501
        "t_transfers": _rows(connection.execute("SELECT hash, `from`, `to`, value, timeStamp, contractAddress, tokenSymbol, tokenDecimal FROM t_transfers WHERE blockChain = ? AND lower(hash) IN (SELECT value FROM json_each(?))", (blockchain, hash_json))),  # noqa: E501
    }


def _labelled_index(label_rows):
    """address -> {name, kinds} for every address carrying a mixer/sanctioned label
    (core.risk_flows.kinds_for), merged across its rows the same way /risk-flows does."""
    merged = {}
    for address, name, raw in label_rows:
        try:
            raw_labels = json.loads(str(raw or "[]"))
        except ValueError:
            raw_labels = []
        text_labels = [str(label) for label in raw_labels] if isinstance(raw_labels, list) else []
        entry = merged.setdefault(address, {"name": None, "kinds": set()})
        if not entry["name"] and name:
            entry["name"] = name
        entry["kinds"].update(risk_flows.kinds_for(name, text_labels))
    return {address: entry for address, entry in merged.items() if entry["kinds"]}


def timestamp_or_none(value):
    """review-89b56c4cdf6a591b R3-002: an unreadable timeStamp is None, never epoch 0 (silent
    coercion would sort it first instead of with the other unknown-position events)."""
    return None if _is_unreadable(value) else to_int(value)


def _unreadable_scope(row, case_addresses):
    """Same scoping as core.balances/core.risk_flows: the case address side of a native
    movement, the token contract for an ERC-20 row."""
    sender, receiver = str(row["from"]).lower(), str(row["to"]).lower()
    return sender if sender in case_addresses else receiver


def _track_unreadable(unreadable, case_addresses, table, row):
    """review-89b56c4cdf6a591b R3-002: every stored row leaves value_unreadable evidence for a
    non-numeric value/timeStamp/tokenDecimal, the same core.balances.track_unreadable shape
    /balances and /risk-flows already use, regardless of which event (if any) the row becomes."""
    if table == "t_transfers":
        scope, fields = str(row["contractAddress"]).lower(), ("value", "tokenDecimal", "timeStamp")
    else:
        scope, fields = _unreadable_scope(row, case_addresses), ("value", "timeStamp")
    track_unreadable(unreadable, scope, row, fields)


def _party(address, role_map, labels):
    address = str(address).lower()
    case_entry = role_map.get(address)
    if case_entry:
        return {"address": address, "role": case_entry["role"], "label": case_entry["label"]}
    labelled = labels.get(address)
    return {"address": address, "role": None, "label": labelled["name"] if labelled else None}


def _risk_kind(kinds, direction):
    # INFO: an address carrying both labels (core/risk_flows.py test fixture) is shown as its
    #       mixer kind: the trail being lost is the stronger signal
    if "mixer" in kinds:
        return "mixer_in" if direction == "in" else "mixer_out"
    return "sanctioned"


def _direction_of(sender, receiver, case_addresses, membership):
    """S20(e): the one direction rule case_link and risk both need -- a case address on one
    side, a member of `membership` (labels or the other-case index) on the other -- shared
    instead of repeated once per event kind."""
    if sender in case_addresses and receiver in membership:
        return {"address": sender, "counterparty": receiver, "direction": "out"}
    if receiver in case_addresses and sender in membership:
        return {"address": receiver, "counterparty": sender, "direction": "in"}
    return None


def _classify_movement(sender, receiver, case_addresses, labels, others=None):
    """One row (sender -> receiver) becomes at most one of case_transfer/case_link/risk, by
    priority: both sides being case addresses wins (case_transfer); otherwise a counterparty
    of a case address that belongs to another loaded case makes it a case_link; otherwise a
    labelled counterparty makes it a risk event; anything else is not a timeline event on its
    own (it may still be part of a flash_loan, computed separately)."""
    if sender == receiver:
        return None
    if sender in case_addresses and receiver in case_addresses:
        return {"type": "case_transfer", "from": sender, "to": receiver}
    link = _direction_of(sender, receiver, case_addresses, others or {})
    if link:
        return {"type": "case_link", **link}
    risk = _direction_of(sender, receiver, case_addresses, labels)
    if risk:
        return {"type": "risk", **risk}
    return None


def movement_amount(row, is_native, blockchain):
    if is_native:
        return "eth", NATIVE_SYMBOL[blockchain], NATIVE_DECIMALS
    return str(row["contractAddress"]).lower(), row["tokenSymbol"], to_int(row["tokenDecimal"])


def _derive_movement_events(data, case_addresses, labels, role_map, blockchain, skip_hashes, unreadable,
                            others=None):
    """case_transfer/mixer_in/mixer_out/sanctioned events from t_internals and t_transfers, and
    from t_transactions rows that are not already a creation or a message (skip_hashes holds
    those: a normal tx already classified as creation/message is not double-counted here)."""
    others = others or {}
    events = []
    for table, is_native in (("t_transactions", True), ("t_internals", True), ("t_transfers", False)):
        for row in data[table]:
            _track_unreadable(unreadable, case_addresses, table, row)
            if is_native and str(row.get("isError")) == "1":
                continue
            if table == "t_transactions" and row["hash"] in skip_hashes:
                continue
            sender, receiver = str(row["from"]).lower(), str(row["to"]).lower()
            classification = _classify_movement(sender, receiver, case_addresses, labels, others)
            if classification is None:
                continue
            token, symbol, decimals = movement_amount(row, is_native, blockchain)
            raw = to_int(row["value"])
            amount_text = to_units(raw, decimals)
            if classification["type"] == "case_transfer":
                events.append({
                    "timeStamp": timestamp_or_none(row["timeStamp"]), "hash": str(row["hash"]),
                    "kind": "case_transfer", "source": ["derived"], "summary": None,
                    "parties": [_party(classification["from"], role_map, labels),
                                _party(classification["to"], role_map, labels)],
                    "amount": {"token": token, "symbol": symbol, "amount": None},
                    "_pair": (classification["from"], classification["to"]),
                    "_raw_amount": raw, "_decimals": decimals,
                })
                continue
            verb = "Received" if classification["direction"] == "in" else "Sent"
            preposition = "from" if classification["direction"] == "in" else "to"
            if classification["type"] == "case_link":
                address, counterparty = classification["address"], classification["counterparty"]
                linked = others[counterparty]
                case_names = ", ".join(entry["case"] for entry in linked)
                event = {
                    "timeStamp": timestamp_or_none(row["timeStamp"]), "hash": str(row["hash"]),
                    "kind": "case_link", "source": ["derived"],
                    "summary": (f"{verb} {amount_text} {symbol} {preposition} {counterparty}, "
                                f"an address of case {case_names}"),
                    "parties": [_party(address, role_map, labels), _party(counterparty, role_map, labels)],
                    "amount": {"token": token, "symbol": symbol, "amount": amount_text},
                    "linked_cases": [{"case": entry["case"], "address": counterparty,
                                      "role": entry["role"], "label": entry["label"]} for entry in linked],
                    "_pair": None,
                }
                if counterparty in labels:
                    event["risk"] = sorted(labels[counterparty]["kinds"])
                events.append(event)
                continue
            info = labels[classification["counterparty"]]
            kind = _risk_kind(info["kinds"], classification["direction"])
            descriptor = "a mixer" if "mixer" in kind else "a sanctioned address"
            address, counterparty = classification["address"], classification["counterparty"]
            events.append({
                "timeStamp": timestamp_or_none(row["timeStamp"]), "hash": str(row["hash"]),
                "kind": kind, "source": ["derived"],
                "summary": f"{verb} {amount_text} {symbol} {preposition} {descriptor}",
                "parties": [_party(address, role_map, labels), _party(counterparty, role_map, labels)],
                "amount": {"token": token, "symbol": symbol, "amount": amount_text},
                "_pair": None,
            })
    return events


def _derive_creation_events(data, role_map, labels):
    events, hashes = [], set()
    for row in data["t_transactions"]:
        if calls.classify_kind(row["to"], row["input"]) != "creation":
            continue
        hashes.add(row["hash"])
        creator = str(row["from"]).lower()
        parties = [_party(creator, role_map, labels)]
        if row.get("contractAddress"):
            parties.append(_party(row["contractAddress"], role_map, labels))
        events.append({
            "timeStamp": timestamp_or_none(row["timeStamp"]), "hash": str(row["hash"]),
            "kind": "creation", "source": ["derived"], "summary": "Contract creation",
            "parties": parties, "amount": None, "_pair": None,
        })
    return events, hashes


def _derive_message_events(data, role_map, labels, key_hashes):
    """TL9: a message whose hash is a case key tx stays standalone (so _attach_key_sources can
    merge its "key" source onto it, same as any other derived kind); every other message is
    grouped by (sender, recipient, text) with core.onchain_messages.group_messages, the same
    rule /messages group=true uses, placed at its group's earliest timeStamp."""
    standalone, grouped_input, hashes = [], [], set()
    for row in data["t_transactions"]:
        text = decode_message(row["input"])
        if text is None:
            continue
        row_hash = str(row["hash"])
        hashes.add(row["hash"])
        sender, receiver = str(row["from"]).lower(), str(row["to"]).lower()
        timestamp = timestamp_or_none(row["timeStamp"])
        if row_hash in key_hashes:
            pair = (sender, receiver) if sender in role_map and receiver in role_map else None
            standalone.append({
                "timeStamp": timestamp, "hash": row_hash,
                "kind": "message", "source": ["derived"], "summary": text,
                "parties": [_party(sender, role_map, labels), _party(receiver, role_map, labels)],
                "amount": None, "_pair": pair,
            })
            continue
        grouped_input.append({"from": sender, "to": receiver, "text": text,
                              "timeStamp": timestamp, "hash": row_hash})

    grouped_input.sort(key=lambda message: (message["timeStamp"] is None, message["timeStamp"] or 0))
    grouped_events = []
    for group in group_messages(grouped_input):
        sender, receiver = group["from"], group["to"]
        grouped_events.append({
            "timeStamp": group["first_timeStamp"], "hash": None, "hashes": group["hashes"],
            "kind": "message", "source": ["derived"], "summary": group["text"],
            "parties": [_party(sender, role_map, labels), _party(receiver, role_map, labels)],
            "amount": None, "count": group["count"], "_pair": None,
        })
    return standalone + grouped_events, hashes


def _derive_flash_loan_events(data, case_addresses, role_map, labels, blockchain):
    """Transaction-level overlay (core.patterns.flash_loans), independent of the per-row
    classification above: a flash loan can be reported even when its lender is not a case
    address and carries no risk label."""
    native = NATIVE_SYMBOL[blockchain]
    by_address_hash = defaultdict(lambda: defaultdict(list))
    for row in data["t_internals"]:
        if str(row.get("isError")) == "1":
            continue
        for address, counterparty, direction in sides(row, case_addresses):
            by_address_hash[address][row["hash"]].append({
                "token": "eth", "symbol": native, "decimals": NATIVE_DECIMALS,
                "counterparty": counterparty, "direction": direction, "value": to_int(row["value"])})
    for row in data["t_transfers"]:
        contract = str(row["contractAddress"]).lower()
        for address, counterparty, direction in sides(row, case_addresses):
            by_address_hash[address][row["hash"]].append({
                "token": contract, "symbol": row["tokenSymbol"], "decimals": to_int(row["tokenDecimal"]),
                "counterparty": counterparty, "direction": direction, "value": to_int(row["value"])})

    seen = set()
    events = []
    for address, by_hash in by_address_hash.items():
        for tx_hash, movements in by_hash.items():
            found, _remaining = patterns.flash_loans(tx_hash, movements)
            for loan in found:
                key = (tx_hash, loan["token"], loan["lender"], address)
                if key in seen:
                    continue
                seen.add(key)
                events.append({
                    "timeStamp": None,  # filled in by the caller from the owning row's timeStamp
                    "hash": tx_hash, "kind": "flash_loan", "source": ["derived"],
                    "summary": (f"Flash loan of {loan['borrowed']} {loan['symbol']} from "
                                f"{loan['lender']}, repaid {loan['repaid']} "
                                f"(fee {loan['fee']}, {loan['fee_pct']}%)"),
                    "parties": [_party(address, role_map, labels), _party(loan["lender"], role_map, labels)],
                    "amount": {"token": loan["token"], "symbol": loan["symbol"], "amount": loan["borrowed"]},
                    "_pair": None,
                })
    return events


def sides(row, case_addresses):
    sender, receiver = str(row["from"]).lower(), str(row["to"]).lower()
    sides = []
    if sender in case_addresses and sender != receiver:
        sides.append((sender, receiver, "out"))
    if receiver in case_addresses and sender != receiver:
        sides.append((receiver, sender, "in"))
    return sides


def _timestamps_by_hash(data):
    by_hash = {}
    for table in ("t_transactions", "t_internals", "t_transfers"):
        for row in data[table]:
            by_hash.setdefault(str(row["hash"]), timestamp_or_none(row["timeStamp"]))
    return by_hash


def _merge_case_transfers(events):
    """TL3: consecutive case_transfer events of the same ordered pair and token merge into one,
    with count/total/every hash; any other event involving either address of an open pair in
    between breaks that run (not only another event of the exact same pair). An unreadable
    (None) timeStamp sorts last, same as the final event ordering (R3-002)."""
    events = sorted(events, key=lambda event: (
        event["timeStamp"] is None, event["timeStamp"] or 0, event["hash"] or ""))
    open_groups = {}
    merged = []
    for event in events:
        pair = event.get("_pair")
        if event["kind"] != "case_transfer":
            touched = {party["address"] for party in event["parties"]}
            for open_pair in [p for p in open_groups if touched & set(p)]:
                del open_groups[open_pair]
            merged.append(event)
            continue
        token = event["amount"]["token"]
        open_group = open_groups.get(pair)
        if open_group and open_group["token"] == token:
            group = open_group["event"]
            group["hashes"].append(event["hash"])
            group["count"] += 1
            group["_raw_amount"] += event["_raw_amount"]
            if event["timeStamp"] is not None and (
                    group["timeStamp"] is None or event["timeStamp"] < group["timeStamp"]):
                group["timeStamp"] = event["timeStamp"]
        else:
            group = {
                "timeStamp": event["timeStamp"], "hash": None, "hashes": [event["hash"]],
                "kind": "case_transfer", "source": ["derived"], "summary": None,
                "parties": event["parties"], "amount": dict(event["amount"]),
                "count": 1, "_raw_amount": event["_raw_amount"], "_decimals": event["_decimals"],
                "_pair": pair,
            }
            merged.append(group)
            open_groups[pair] = {"token": token, "event": group}
    for event in merged:
        if event["kind"] == "case_transfer":
            total = to_units(event["_raw_amount"], event["_decimals"])
            event["amount"]["amount"] = total
            parties = event["parties"]
            event["summary"] = (f"{event['count']} transfer(s) of {event['amount']['symbol']} "
                                f"from {parties[0]['address']} to {parties[1]['address']}, total {total}")
            del event["_raw_amount"], event["_decimals"]
    return merged


def _attach_key_sources(events, key_hash):
    attached = False
    for event in events:
        if event.get("hash") == key_hash or key_hash in (event.get("hashes") or []):
            if "key" not in event["source"]:
                event["source"] = sorted(set(event["source"]) | {"key"})
            attached = True
    return attached


def _key_events(connection, case, role_map, labels_by_network, events):
    """labels_by_network keeps each network's own labels separate (R2-dead-parameter): a
    counterparty labelled on one network is never shown with another network's label."""
    by_network = defaultdict(list)
    for tx in case["transactions"]:
        by_network[tx["network"]].append(tx["hash"].lower())

    row_timestamps, row_parties, row_amounts, row_network = {}, {}, {}, {}
    for blockchain, hashes in by_network.items():
        key_data = _key_tx_rows(connection, blockchain, hashes)
        for row in key_data["t_transactions"] + key_data["t_internals"]:
            row_timestamps.setdefault(row["hash"], timestamp_or_none(row["timeStamp"]))
            row_parties.setdefault(row["hash"], (row["from"], row["to"]))
            row_network.setdefault(row["hash"], blockchain)
        for row in key_data["t_transfers"]:
            row_timestamps.setdefault(row["hash"], timestamp_or_none(row["timeStamp"]))
            row_parties.setdefault(row["hash"], (row["from"], row["to"]))
            row_network.setdefault(row["hash"], blockchain)
            row_amounts.setdefault(row["hash"], {
                "token": str(row["contractAddress"]).lower(), "symbol": row["tokenSymbol"],
                "amount": to_units(to_int(row["value"]), to_int(row["tokenDecimal"]))})

    standalone, found_decisions = [], []
    for tx in case["transactions"]:
        tx_hash = tx["hash"].lower()
        if _attach_key_sources(events, tx_hash):
            continue
        if tx_hash not in row_timestamps:
            found_decisions.append(decisions.make(
                "key_tx_unstored", tx_hash, "case key transaction",
                "A case key transaction has no stored data; only its recorded event is shown",
                {"hash": tx_hash}))
            standalone.append({
                "timeStamp": None, "hash": tx_hash, "kind": "key", "source": ["key"],
                "summary": tx["event"], "parties": [], "amount": None,
            })
            continue
        labels = labels_by_network.get(row_network[tx_hash], {})
        sender, receiver = row_parties.get(tx_hash, (None, None))
        parties = [_party(sender, role_map, labels), _party(receiver, role_map, labels)] \
            if sender and receiver else []
        standalone.append({
            "timeStamp": row_timestamps[tx_hash], "hash": tx_hash, "kind": "key", "source": ["key"],
            "summary": tx["event"], "parties": parties, "amount": row_amounts.get(tx_hash),
        })
    return standalone, found_decisions


def _public_event(event):
    return {
        "timeStamp": event["timeStamp"],
        "hash": event.get("hash"),
        "hashes": event.get("hashes"),
        "kind": event["kind"],
        "source": event["source"],
        "summary": event["summary"],
        "addresses": event["parties"],
        "amount": event["amount"],
        **({"count": event["count"]} if "count" in event else {}),
        **({"linked_cases": event["linked_cases"]} if "linked_cases" in event else {}),
        **({"risk": event["risk"]} if "risk" in event else {}),
    }


def _persist(dbname, name, found):
    if not found:
        return
    try:
        with closing(db_connect(f"file:{dbname}?mode=rw", uri=True)) as connection:
            decisions.persist_new(connection, ENDPOINT, name, None, found)
    except sqlite3.Error as error:
        logger.error("Timeline: could not persist %d decisions for case %s: %s", len(found), name, error)


def get_timeline(dbname, name, kinds=None):
    if kinds is not None:
        invalid = sorted(set(kinds) - set(KINDS))
        if invalid:
            raise InvalidKinds(invalid)

    case = cases.get_case(dbname, name)
    if case is None:
        return None

    role_map = {entry["address"]: entry for entry in case["addresses"]}
    by_network = defaultdict(list)
    for entry in case["addresses"]:
        by_network[entry["network"]].append(entry["address"])

    found_decisions = []
    undownloaded = sorted(entry["address"] for entry in case["addresses"] if not entry["downloaded"])
    if undownloaded:
        found_decisions.append(decisions.make(
            "timeline_partial", name, "undownloaded case address",
            "Some case addresses were never downloaded; their events can be missing",
            {"addresses": undownloaded}))

    key_hashes_by_network = defaultdict(set)
    for tx in case["transactions"]:
        key_hashes_by_network[tx["network"]].add(tx["hash"].lower())

    events = []
    unreadable = {}
    key_events, key_decisions = [], []
    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            # INFO: R2-dead-parameter: labels are loaded once per network here and reused by
            # _key_events below (kept per network, never merged/overwritten across networks)
            labels_by_network = {}
            other_index = cases.other_case_index(connection, name)
            for blockchain, addresses in by_network.items():
                case_addresses = set(addresses)
                data = read_network(connection, blockchain, case_addresses)
                labels = _labelled_index(data["labels"])
                labels_by_network[blockchain] = labels
                creation_events, creation_hashes = _derive_creation_events(data, role_map, labels)
                message_events, message_hashes = _derive_message_events(
                    data, role_map, labels, key_hashes_by_network[blockchain])
                skip_hashes = creation_hashes | message_hashes
                events.extend(creation_events)
                events.extend(message_events)
                events.extend(_derive_movement_events(
                    data, case_addresses, labels, role_map, blockchain, skip_hashes, unreadable,
                    {address: entries for (address, network), entries in other_index.items()
                     if network == blockchain}))
                loans = _derive_flash_loan_events(data, case_addresses, role_map, labels, blockchain)
                timestamps = _timestamps_by_hash(data)
                for loan in loans:
                    loan["timeStamp"] = timestamps.get(loan["hash"])
                events.extend(loans)
            events = _merge_case_transfers(events)
            key_events, key_decisions = _key_events(connection, case, role_map, labels_by_network, events)
    except sqlite3.Error as error:
        if not decisions.not_created_yet(error, dbname):
            logger.error("Timeline: investigation database unreadable: %s", error)
            raise decisions.DatabaseUnreadable(str(error)) from None

    events.extend(key_events)
    found_decisions.extend(key_decisions)
    for scope in sorted(unreadable):
        entry = unreadable[scope]
        details = {"count": entry["count"], "fields": sorted(entry["fields"]), "hashes": entry["hashes"]}
        logger.warning("Timeline: unreadable stored value for %s: %s", scope, details)
        found_decisions.append(decisions.make(
            "value_unreadable", scope, "non-numeric stored value counted as 0",
            "A stored numeric field was not a number and was counted as 0", details))
    events.sort(key=lambda event: (event["timeStamp"] is None, event["timeStamp"] or 0, event.get("hash") or ""))

    public_events = [_public_event(event) for event in events]
    if kinds is not None:
        public_events = [event for event in public_events if event["kind"] in kinds]

    _persist(dbname, name, found_decisions)
    return {"case": name, "events": public_events, "decisions": found_decisions}
