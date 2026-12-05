"""One evidence-based wallet/contract classifier (odd/tasks/address-kind.md, T1 S2-S4).

Reads only stored data (t_transactions, t_internals, t_transfers, t_nfts, t_multitoken,
t_contract) -- zero explorer calls. A table missing because the database was never
collected means no evidence for that source, not an error (core.decisions.not_created_yet,
same pattern as core/cases.py, core/patterns.py).

Evidence (S2), in priority order:
  contract: `contractAddress` of a creation transaction (t_transactions, `to` empty), or a
    create/create2 internal (t_internals), or `contractAddress` of an ERC-20/721/1155
    transfer (t_transfers/t_nfts/t_multitoken), or a t_contract row with a non-empty ABI or
    SourceCode (verified source);
  wallet: `from` of a stored normal transaction (t_transactions), since only a key-holding
    account can sign one.
Never defaults to contract: no evidence at all is "unknown" (S2).

S3: an address with both signer and contract evidence (e.g. EIP-7702) is kept as contract
and leaves a `kind_conflict` decision with the hashes, never silently resolved.

S4: the kind is persisted per address in t_address_kind (created idempotently here), so it
is computed once and reused. Re-running only adds evidence: a stored "contract" or "wallet"
is never downgraded to "unknown", and a row already sourced from the explorer (source=
"explorer", for the later verification task T4) is never overwritten by local evidence.
"""
import json
import logging
import sqlite3
import time

from core import decisions

logger = logging.getLogger(__name__)

ENDPOINT = "/address-kind"
EXAMPLE_HASHES = 5
CREATE_TYPES = ("create", "create2")

_RANK = {"unknown": 0, "wallet": 1, "contract": 2}


def _select(connection, query, params):
    """One query, tolerant of a table not created yet (no evidence, not an error)."""
    try:
        return connection.execute(query, params).fetchall()
    except sqlite3.OperationalError as error:
        if decisions.not_created_yet(error):
            return []
        raise


def _add_evidence(entry, kind, source, hash_value=None):
    if source not in entry["evidence"]:
        entry["evidence"].append(source)
    if hash_value and hash_value not in entry["hashes"]:
        if len(entry["hashes"]) < EXAMPLE_HASHES:
            entry["hashes"].append(hash_value)
    if _RANK[kind] > _RANK[entry["kind"]]:
        entry["kind"] = kind


def _collect(connection, addresses, blockchain):
    entries = {address: {"kind": "unknown", "evidence": [], "hashes": []} for address in addresses}
    placeholders = ",".join("?" for _ in addresses)

    for hash_value, contract_address in _select(
            connection,
            f"SELECT hash, contractAddress FROM t_transactions WHERE blockChain = ? "
            f"AND `to` = '' AND contractAddress != '' AND lower(contractAddress) IN ({placeholders})",
            (blockchain, *addresses)):
        key = contract_address.lower()
        if key in entries:
            _add_evidence(entries[key], "contract", "creation_transaction", hash_value)

    create_placeholder = ",".join("?" for _ in CREATE_TYPES)
    for hash_value, contract_address in _select(
            connection,
            f"SELECT hash, contractAddress FROM t_internals WHERE blockChain = ? "
            f"AND type IN ({create_placeholder}) AND contractAddress != '' "
            f"AND lower(contractAddress) IN ({placeholders})",
            (blockchain, *CREATE_TYPES, *addresses)):
        key = contract_address.lower()
        if key in entries:
            _add_evidence(entries[key], "contract", "creation_internal", hash_value)

    for table, source in (("t_transfers", "token_transfer_erc20"),
                           ("t_nfts", "token_transfer_erc721"),
                           ("t_multitoken", "token_transfer_erc1155")):
        for hash_value, contract_address in _select(
                connection,
                f"SELECT hash, contractAddress FROM {table} WHERE blockChain = ? "
                f"AND contractAddress != '' AND lower(contractAddress) IN ({placeholders})",
                (blockchain, *addresses)):
            key = contract_address.lower()
            if key in entries:
                _add_evidence(entries[key], "contract", source, hash_value)

    for contract_address, in _select(
            connection,
            f"SELECT contract FROM t_contract WHERE blockChain = ? "
            f"AND (ABI != '' OR SourceCode != '') AND lower(contract) IN ({placeholders})",
            (blockchain, *addresses)):
        key = contract_address.lower()
        if key in entries:
            _add_evidence(entries[key], "contract", "verified_source", None)

    for hash_value, from_address in _select(
            connection,
            f"SELECT hash, `from` FROM t_transactions WHERE blockChain = ? "
            f"AND lower(`from`) IN ({placeholders})",
            (blockchain, *addresses)):
        key = from_address.lower()
        if key in entries:
            _add_evidence(entries[key], "wallet", "signer", hash_value)

    return entries


def _conflicts(entries):
    """S3: both signer and contract evidence on the same address. Kind is already
    "contract" (the rank resolves it); this only produces the decision."""
    for address, entry in entries.items():
        if "signer" in entry["evidence"] and any(
                source != "signer" for source in entry["evidence"]):
            yield address, entry


def _ensure_table(connection):
    connection.execute(
        "CREATE TABLE IF NOT EXISTS t_address_kind (blockChain text NOT NULL, "
        "address text NOT NULL, kind text NOT NULL, evidence text NOT NULL, "
        "source text NOT NULL, updated_at integer NOT NULL, "
        "UNIQUE(blockChain, address))")


def _persist_kinds(connection, blockchain, entries):
    """S4: upsert per address, never downgrading a stored contract/wallet to unknown, and
    never overwriting an explorer-verified row (source="explorer", T4) with local evidence."""
    _ensure_table(connection)
    now = int(time.time())
    for address, entry in entries.items():
        existing = connection.execute(
            "SELECT kind, evidence, source FROM t_address_kind WHERE blockChain = ? AND address = ?",
            (blockchain, address)).fetchone()
        if existing is None:
            connection.execute(
                "INSERT INTO t_address_kind (blockChain, address, kind, evidence, source, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (blockchain, address, entry["kind"], json.dumps(entry["evidence"]), "local", now))
            continue

        existing_kind, existing_evidence_raw, existing_source = existing
        if existing_source == "explorer":
            continue  # INFO: a verified kind is never overwritten by local evidence (S4)

        try:
            existing_evidence = json.loads(existing_evidence_raw)
        except (TypeError, ValueError):
            existing_evidence = []
        merged_evidence = existing_evidence + [e for e in entry["evidence"] if e not in existing_evidence]
        merged_kind = existing_kind if _RANK[existing_kind] > _RANK[entry["kind"]] else entry["kind"]
        connection.execute(
            "UPDATE t_address_kind SET kind = ?, evidence = ?, updated_at = ? "
            "WHERE blockChain = ? AND address = ?",
            (merged_kind, json.dumps(merged_evidence), now, blockchain, address))


def classify_addresses(conn, addresses, blockchain="eth"):
    """Classify `addresses` (any case) from stored data only, persisting the result (S4).

    Returns {address: {"kind": "wallet"|"contract"|"unknown", "evidence": [...],
    "hashes": [...]}} keyed by the lower-cased address, plus "decisions": a `kind_conflict`
    decision per address with both signer and contract evidence (S3, hashes in `details`),
    and one `kind_unknown` decision with the count of addresses left unclassified (S5)."""
    addresses = sorted({a.lower() for a in addresses})
    if not addresses:
        return {"decisions": []}

    entries = _collect(conn, addresses, blockchain)

    found_decisions = []
    for address, entry in _conflicts(entries):
        found_decisions.append(decisions.make(
            "kind_conflict", address, "signer-and-contract-evidence",
            "This address signed a transaction and also has contract creation/verification "
            "evidence; kept as contract (EIP-7702 style conflicts are never silently resolved)",
            {"hashes": entry["hashes"]}))

    unknown_count = sum(1 for entry in entries.values() if entry["kind"] == "unknown")
    if unknown_count:
        found_decisions.append(decisions.make(
            "kind_unknown", None, "no-local-evidence",
            "Some addresses have no stored signing or contract evidence; left unknown, never "
            "defaulted to contract", {"count": unknown_count}))

    try:
        _persist_kinds(conn, blockchain, entries)
        conn.commit()
    except sqlite3.Error as error:
        conn.rollback()
        logger.error("Address kind: could not persist classification: %s", error)

    return {
        **{address: {"kind": entry["kind"], "evidence": entry["evidence"], "hashes": entry["hashes"]}
           for address, entry in entries.items()},
        "decisions": found_decisions,
    }
