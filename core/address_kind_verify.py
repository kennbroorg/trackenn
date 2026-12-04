"""Explorer verification of addresses left `unknown` by core/address_kind.py (odd/tasks/
address-kind.md, T4, S6: Dig deeper "Verify address types").

Two costs:
- `get_report` (zero cost, no explorer call): counts and the unknown list for the addresses
  of the central's stored graph -- the addresses already tagged wallet/contract/unknown in
  t_tags -- read from t_address_kind (the single source of truth, S4), so the front can show
  the cost before the analyst opts in.
- `verify_unknown` (opt-in, spends calls): checks only the unknown addresses (at most
  `max_addresses`), batched 5 per call with Etherscan's getcontractcreation (same call
  core/eth.py ~323 uses for one address, `module=contract&action=getcontractcreation&
  contractaddresses=a,b,c,d,e`). An address the explorer returns as created is a `contract`;
  an address in a batch the explorer answered successfully but did not return is a `wallet`
  (no creation record means no code deployed by a CREATE/CREATE2 transaction; precompiles and
  a handful of genesis-allocated contracts are rare exceptions this rule does not catch).
  A failed batch (explorer error, rate limit, network, an unparsable body) leaves its
  addresses unknown and adds one `upstream_error` decision, never guesses.

Results are stored with source='explorer' (core.address_kind._persist_kinds never lets local
evidence overwrite it again, S4), and t_tags / t_nodes_classification are updated so both
graph modes show the verified kind on their next read: the stale 'unknown' tag is replaced by
the verified one in t_tags, and in t_nodes_classification's frozen tag JSON list the same way
core/eth.py's apply_classifier_tags merges spam tags into it (~1463) -- 'unknown' removed,
the verified kind added, nothing else touched.
"""
import json
import logging
import sqlite3
import time
from contextlib import closing

from core import address_kind, api_client, decisions
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

ENDPOINT = "/address-kind"
BATCH_SIZE = 5
DEFAULT_MAX_UNKNOWN = 50
MAX_UNKNOWN_CEILING = 200
GRAPH_TAGS = ("wallet", "contract", "unknown")


class UpstreamError(Exception):
    """getcontractcreation failed for a reason other than a normal answer (NOTOK status, a
    transport error, an unparsable body): the batch's addresses stay unknown, never guessed."""


def _graph_addresses(connection, blockchain):
    """Addresses of the central's stored graph: every address t_tags already carries a
    wallet/contract/unknown tag for (written by core.address_kind.classify_addresses via
    core/eth.py's tagging). A table not created yet means no graph stored, not an error."""
    try:
        rows = connection.execute(
            "SELECT DISTINCT address FROM t_tags WHERE blockChain = ? AND tag IN "
            "('wallet', 'contract', 'unknown')", (blockchain,)).fetchall()
    except sqlite3.OperationalError as error:
        if decisions.not_created_yet(error):
            return []
        raise
    return sorted({row[0].lower() for row in rows})


def _kinds_for(connection, blockchain, addresses):
    """t_address_kind is the single source of truth for an address's kind (S4): more current
    than t_tags, which only ever adds a tag and never removes a stale one on its own."""
    if not addresses:
        return {}
    placeholders = ",".join("?" for _ in addresses)
    rows = connection.execute(
        f"SELECT address, kind FROM t_address_kind WHERE blockChain = ? AND lower(address) IN ({placeholders})",
        (blockchain, *addresses)).fetchall()
    return {address.lower(): kind for address, kind in rows}


def _read_report(dbname, blockchain):
    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            addresses = _graph_addresses(connection, blockchain)
            kinds = _kinds_for(connection, blockchain, addresses)
    except sqlite3.Error as error:
        if decisions.not_created_yet(error, dbname):
            return [], {}
        logger.error("Address kind verify: investigation database unreadable: %s", error)
        raise decisions.DatabaseUnreadable(str(error)) from None
    return addresses, kinds


def _summarize(addresses, kinds):
    counts = {"wallet": 0, "contract": 0, "unknown": 0}
    unknown = []
    for address in addresses:
        kind = kinds.get(address, "unknown")
        counts[kind] = counts.get(kind, 0) + 1
        if kind == "unknown":
            unknown.append(address)
    return counts, sorted(unknown)


def get_report(dbname, blockchain="eth"):
    """Zero-cost read (S6): no explorer call, `explorer_calls` is always 0."""
    addresses, kinds = _read_report(dbname, blockchain)
    counts, unknown = _summarize(addresses, kinds)
    return {"counts": counts, "unknown": unknown, "decisions": [], "explorer_calls": 0}


def _check_batch(chainid, key, batch, fetch):
    url = api_client.explorer_url(
        chainid, module="contract", action="getcontractcreation",
        contractaddresses=",".join(batch), apikey=key)
    try:
        response = fetch(url)
        payload = response.json()
    except Exception as error:
        raise UpstreamError(api_client.redact(error)) from None
    if payload.get("message") == "NOTOK":
        raise UpstreamError(str(payload.get("result") or "NOTOK"))
    # INFO: "No data found" is the normal answer when no address in the batch was created
    #       (all wallets); any other non-list result (timeouts, errors) is a failed batch
    if str(payload.get("message", "")).startswith("No data found"):
        return set()
    result = payload.get("result")
    if not isinstance(result, list):
        raise UpstreamError(str(result or payload.get("message") or "unexpected answer"))
    return {str(entry["contractAddress"]).lower() for entry in result if entry.get("contractAddress")}


def _persist_verified(connection, blockchain, address, kind):
    """Writes the verified kind with source='explorer' (never overwritten again by local
    evidence, S4), and mirrors it into t_tags and t_nodes_classification so both graph modes
    show it on their next read without recomputing."""
    address_kind._ensure_table(connection)
    now = int(time.time())
    connection.execute(
        "INSERT INTO t_address_kind (blockChain, address, kind, evidence, source, updated_at) "
        "VALUES (?, ?, ?, ?, 'explorer', ?) "
        "ON CONFLICT(blockChain, address) DO UPDATE SET kind = excluded.kind, "
        "evidence = excluded.evidence, source = excluded.source, updated_at = excluded.updated_at",
        (blockchain, address, kind, json.dumps(["explorer_getcontractcreation"]), now))

    connection.execute(
        "DELETE FROM t_tags WHERE blockChain = ? AND lower(address) = ? AND tag = 'unknown'",
        (blockchain, address))
    connection.execute(
        "INSERT OR IGNORE INTO t_tags (blockChain, address, tag) VALUES (?, ?, ?)",
        (blockchain, address, kind))

    # INFO: same merge pattern as core/eth.py apply_classifier_tags (~1463): the frozen JSON
    # tag list is only ever updated in place, 'unknown' dropped and the verified kind added.
    row = connection.execute(
        "SELECT tag FROM t_nodes_classification WHERE address = ?", (address,)).fetchone()
    if row:
        try:
            existing = json.loads(row[0])
        except (TypeError, ValueError):
            existing = []
        updated = [tag for tag in existing if tag != "unknown"]
        if kind not in updated:
            updated.append(kind)
        if updated != existing:
            connection.execute(
                "UPDATE t_nodes_classification SET tag = ? WHERE address = ?",
                (json.dumps(updated), address))


def verify_unknown(dbname, blockchain, chainid, key, max_addresses=DEFAULT_MAX_UNKNOWN, fetch=None):
    """Checks at most `max_addresses` of the stored unknown addresses, batched 5 per
    getcontractcreation call. Returns the same shape as get_report plus the decisions found
    and the number of explorer calls actually made."""
    fetch = fetch or api_client.api_get
    max_addresses = max(1, min(MAX_UNKNOWN_CEILING, max_addresses))
    addresses, kinds = _read_report(dbname, blockchain)
    _, unknown = _summarize(addresses, kinds)
    to_check = unknown[:max_addresses]

    found_decisions = []
    explorer_calls = 0
    if to_check:
        try:
            with closing(db_connect(f"file:{dbname}?mode=rw", uri=True)) as connection:
                for start in range(0, len(to_check), BATCH_SIZE):
                    batch = to_check[start:start + BATCH_SIZE]
                    try:
                        created = _check_batch(chainid, key, batch, fetch)
                    except UpstreamError as error:
                        explorer_calls += 1
                        found_decisions.append(decisions.make(
                            "upstream_error", None, "getcontractcreation", str(error),
                            {"addresses": batch}))
                        continue
                    explorer_calls += 1
                    for candidate in batch:
                        kind = "contract" if candidate in created else "wallet"
                        _persist_verified(connection, blockchain, candidate, kind)
                connection.commit()
        except sqlite3.Error as error:
            logger.error("Address kind verify: could not persist results: %s", error)
            raise decisions.DatabaseUnreadable(str(error)) from None

    addresses, kinds = _read_report(dbname, blockchain)
    counts, unknown = _summarize(addresses, kinds)
    return {"counts": counts, "unknown": unknown, "decisions": found_decisions, "explorer_calls": explorer_calls}
