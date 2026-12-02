"""R3: flash loans and swaps inside a single transaction, from stored data only
(odd/tasks/backend-backlog-c.md, T16, S14). Reads t_transfers (ERC-20) and t_internals (native
coin) already collected for the queried address, grouped by transaction hash; the explorer is
never called.

flash_loan: within one tx, the address receives X of one token from a counterparty and sends
that same counterparty back at least X of the same token (no protocol knowledge: the "lender"
is whoever the borrow/repay legs name, not a hardcoded list of known lending pools).

swap: within one tx the address sends a token it does not also receive, and receives another
token it does not also send (a flash loan's own borrow/repay legs are removed from the pool
first, so they are never reported twice). `function` is the call name /calls would resolve for
the hash: the stored functionName, then a contract ABI already cached in t_abi_cache (read-only;
a cache miss is left unresolved, this module never calls getabi), then the pinned
data/functionSignatures.json table filtered by calldata shape -- the same sources and order as
core.calls, minus the network fetch, since a live getabi call does not belong in a read-only
pattern report. `basis` is "function" when a name was resolved this way, "flow" when the swap is
reported purely from the token movements with no resolved name.

ordering (S18, odd/tasks/backend-backlog-c.md T25): t_transfers carries no logIndex, so a flash
loan candidate's borrow/repay order cannot be judged from stored data alone (L79). With order=True
each candidate's tx gets its ERC-20 Transfer logs from eth_getTransactionReceipt -- cached in
t_tx_logs, fetched at most once per tx, never written by collection -- and a candidate is kept
only when the borrow leg (counterparty -> address) has a lower logIndex than the repay leg
(address -> counterparty); otherwise it moves out of flash_loans into the flash_loan_suspect
decision, reason "repay before borrow". order=False (default) never calls the explorer and every
candidate carries ordering: "unchecked"; so does a candidate whose receipt could not be obtained
(call cap, explorer error) or whose token is the native coin (no ERC-20 log exists for it).
"""
import json
import logging
import sqlite3
from contextlib import closing
from decimal import Decimal

from core import api_client, calls, decisions
from core.balances import to_int, to_units, track_unreadable
from core.db import connect as db_connect

logger = logging.getLogger(__name__)

ENDPOINT = "/patterns"
NATIVE_SYMBOL = {"eth": "ETH", "bsc": "BNB"}
NATIVE_DECIMALS = 18
EXAMPLE_HASHES = 5

# S18: per-query receipt call budget, same defaults as /calls and /created-contracts
DEFAULT_MAX_CALLS = 20
MAX_CALLS_CEILING = 200

TRANSFER_EVENT_TOPIC = "0x" + calls.keccak256(b"Transfer(address,address,uint256)").hex()

_signatures_cache = None


def _signatures():
    global _signatures_cache
    if _signatures_cache is None:
        try:
            with open(calls.SIGNATURES_PATH) as file:
                _signatures_cache = json.load(file).get("signatures", {})
        except (OSError, ValueError):
            _signatures_cache = {}
    return _signatures_cache


def _rows(cursor):
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _read(dbname, address, blockchain):
    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            return {
                "t_transfers": _rows(connection.execute(
                    "SELECT hash, `from`, `to`, value, contractAddress, tokenSymbol, tokenDecimal "
                    "FROM t_transfers WHERE blockChain = ? AND (lower(`from`) = ? OR lower(`to`) = ?)",
                    (blockchain, address, address))),
                "t_internals": _rows(connection.execute(
                    "SELECT hash, `from`, `to`, value, isError FROM t_internals "
                    "WHERE blockChain = ? AND (lower(`from`) = ? OR lower(`to`) = ?)",
                    (blockchain, address, address))),
            }
    except sqlite3.Error as error:
        if decisions.not_created_yet(error, dbname):
            return {"t_transfers": [], "t_internals": []}
        logger.error("Patterns: investigation database unreadable: %s", error)
        raise decisions.DatabaseUnreadable(str(error)) from None


def _sides(row, address):
    sender, receiver = str(row["from"]).lower(), str(row["to"]).lower()
    sides = []
    if sender == address and receiver != address:
        sides.append((receiver, "out"))
    if receiver == address and sender != address:
        sides.append((sender, "in"))
    return sides


def _movements_by_hash(data, address, blockchain, unreadable):
    native = NATIVE_SYMBOL[blockchain]
    by_hash = {}
    for row in data["t_internals"]:
        if str(row["isError"]) == "1":
            continue
        track_unreadable(unreadable, address, row, ("value",))
        for counterparty, direction in _sides(row, address):
            by_hash.setdefault(row["hash"], []).append({
                "token": "eth", "symbol": native, "decimals": NATIVE_DECIMALS,
                "counterparty": counterparty, "direction": direction, "value": to_int(row["value"])})
    for row in data["t_transfers"]:
        contract = str(row["contractAddress"]).lower()
        track_unreadable(unreadable, contract, row, ("value", "tokenDecimal"))
        decimals = to_int(row["tokenDecimal"])
        for counterparty, direction in _sides(row, address):
            by_hash.setdefault(row["hash"], []).append({
                "token": contract, "symbol": row["tokenSymbol"], "decimals": decimals,
                "counterparty": counterparty, "direction": direction, "value": to_int(row["value"])})
    return by_hash


ZERO_ADDRESS = "0x" + "0" * 40


# INFO: real flash loan fees are well below 1% (0% to a few tenths of a percent); a round trip whose
#       "fee" exceeds this is vault-style mint/burn or a deposit/withdraw, not a loan (L72). Generic
#       bound, no protocol knowledge.
MAX_FLASH_LOAN_FEE_PCT = 1.0


def flash_loans(tx_hash, movements):
    """Groups movements of one tx by (token, counterparty): a group that both received from and
    sent back to the same counterparty, with at least as much sent as received, is a flash loan
    leg pair. Returns (flash_loans, remaining) where remaining excludes those legs, so they are
    never also counted as a swap. Public for reuse (core/timeline.py, S16). Round trips with an
    implausible fee are neither loans nor swaps (see classify_round_trips)."""
    loans, _suspects, remaining = classify_round_trips(tx_hash, movements)
    return loans, remaining


def classify_round_trips(tx_hash, movements):
    """Same grouping as flash_loans, returning (loans, suspects, remaining): a round trip whose fee
    exceeds MAX_FLASH_LOAN_FEE_PCT is a suspect, not a loan; its legs are still removed from
    remaining so they are never reported as a swap either."""
    groups = {}
    for movement in movements:
        key = (movement["token"], movement["counterparty"])
        group = groups.setdefault(key, {
            "in": 0, "out": 0, "symbol": movement["symbol"], "decimals": movement["decimals"], "legs": []})
        group["legs"].append(movement)
        group["in" if movement["direction"] == "in" else "out"] += movement["value"]

    found, suspects = [], []
    used = set()
    for (token, counterparty), group in groups.items():
        if counterparty == ZERO_ADDRESS:  # INFO: mint then burn of a token is not a loan; nobody lends from 0x0
            continue
        if group["in"] <= 0 or group["out"] < group["in"]:
            continue
        borrowed, repaid = group["in"], group["out"]
        fee = repaid - borrowed
        fee_pct = round(float(Decimal(fee) / Decimal(borrowed) * 100), 4)
        used.update(id(leg) for leg in group["legs"])
        if fee_pct > MAX_FLASH_LOAN_FEE_PCT:
            suspects.append({"hash": tx_hash, "token": token, "lender": counterparty, "fee_pct": fee_pct})
            continue
        found.append({
            "hash": tx_hash, "token": token, "symbol": group["symbol"], "lender": counterparty,
            "borrowed": to_units(borrowed, group["decimals"]), "repaid": to_units(repaid, group["decimals"]),
            "fee": to_units(fee, group["decimals"]), "fee_pct": fee_pct})
    remaining = [movement for movement in movements if id(movement) not in used]
    return found, suspects, remaining


def _swap_kind(minted, burned):
    """Generic, protocol-free reading of an exchange (L78): a token minted to the address (from 0x0)
    is a receipt for a deposit, a token burned by it (to 0x0) is redeemed in a withdrawal, both is a
    conversion between receipt tokens; otherwise it is a market swap."""
    if minted and burned:
        return "convert"
    if minted:
        return "deposit"
    if burned:
        return "withdraw"
    return "swap"


def _swap(tx_hash, movements):
    sent, received = {}, {}
    for movement in movements:
        key = (movement["token"], movement["counterparty"])
        if movement["direction"] == "out":
            entry = sent.setdefault(key, {
                "token": movement["token"], "symbol": movement["symbol"], "decimals": movement["decimals"],
                "to": movement["counterparty"], "amount": 0})
        else:
            entry = received.setdefault(key, {
                "token": movement["token"], "symbol": movement["symbol"], "decimals": movement["decimals"],
                "from": movement["counterparty"], "amount": 0})
        entry["amount"] += movement["value"]

    sent_tokens = {entry["token"] for entry in sent.values()}
    received_tokens = {entry["token"] for entry in received.values()}
    if not (sent_tokens - received_tokens) or not (received_tokens - sent_tokens):
        return None  # no token sent that was not also received back, or vice versa: not T1 -> T2

    minted = any(entry["from"] == ZERO_ADDRESS for entry in received.values())
    burned = any(entry["to"] == ZERO_ADDRESS for entry in sent.values())
    return {
        "hash": tx_hash,
        "kind": _swap_kind(minted, burned),
        "sent": [{"token": e["token"], "symbol": e["symbol"], "amount": to_units(e["amount"], e["decimals"]),
                  "to": e["to"]} for e in sorted(sent.values(), key=lambda e: (e["token"], e["to"]))],
        "received": [{"token": e["token"], "symbol": e["symbol"], "amount": to_units(e["amount"], e["decimals"]),
                      "from": e["from"]} for e in sorted(received.values(), key=lambda e: (e["token"], e["from"]))],
    }


def _resolve_function(dbname, blockchain, tx_hash):
    """The /calls-resolved name for tx_hash, without ever calling the explorer: the stored
    functionName, then a contract ABI already cached in t_abi_cache (a cache miss is simply left
    unresolved, no getabi call), then the pinned signature table filtered by calldata shape.
    Reusing core.calls here instead of a network call is the cheap option: both the cache lookup
    and the signature match are pure, already-tested local lookups."""
    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            row = connection.execute(
                "SELECT `to`, input, methodId, functionName FROM t_transactions "
                "WHERE blockChain = ? AND lower(hash) = ?", (blockchain, tx_hash.lower())).fetchone()
    except sqlite3.Error:
        return None
    if not row:
        return None
    to_contract, input_hex, method_id, function_name = row

    if function_name:
        try:
            calls.parse_signature(function_name)
        except ValueError:
            pass
        else:
            return function_name

    if not input_hex or not str(input_hex).startswith("0x") or len(input_hex) < 10:
        return None
    try:
        data = bytes.fromhex(input_hex[2:])[4:]
    except ValueError:  # INFO: malformed stored input is not decodable; the swap stays basis "flow"
        return None
    selector = str(method_id) if method_id else "0x" + input_hex[2:10]

    try:
        with closing(db_connect(f"file:{dbname}?mode=ro", uri=True)) as connection:
            cached = connection.execute(
                "SELECT verified, abi FROM t_abi_cache WHERE blockChain = ? AND address = ?",
                (blockchain, str(to_contract or "").lower())).fetchone()
    except sqlite3.Error:
        cached = None
    if cached and cached[0] and cached[1]:
        try:
            abi = json.loads(cached[1])
        except ValueError:
            abi = None
        if abi:
            match = calls.match_abi_function(abi, selector)
            if match:
                return match[0]

    candidates = _signatures().get(selector, [])
    if candidates:
        chosen, _fitting, _discarded = calls.resolve_signature_candidates(candidates, data)
        if chosen:
            return chosen
    return None


def _persist(dbname, address, blockchain, found):
    if not found:
        return
    try:
        with closing(db_connect(f"file:{dbname}?mode=rw", uri=True)) as connection:
            decisions.persist_new(connection, ENDPOINT, address, blockchain, found)
    except sqlite3.Error as error:
        logger.error("Patterns: could not persist %d decisions for %s: %s", len(found), address, error)


# ---------------------------------------------------------------------------
# S18: on-demand receipt ordering for flash loan candidates (t_tx_logs cache)
# ---------------------------------------------------------------------------

class CallBudget:
    """Same shape as core.calls.CallBudget/core.created_contracts.CallBudget: counts receipt
    downloads in one query, clamped to [1, MAX_CALLS_CEILING]."""

    def __init__(self, max_calls):
        self.max_calls = max(1, min(MAX_CALLS_CEILING, max_calls))
        self.calls = 0

    def available(self):
        return self.calls < self.max_calls

    def spend(self):
        self.calls += 1


class UpstreamError(Exception):
    """eth_getTransactionReceipt failed; the candidate stays unchecked (no 500, S18)."""


class BudgetExhausted(Exception):
    """The per-query receipt call budget ran out; the candidate stays unchecked."""


def fetch_transfer_logs(chainid, key, tx_hash):
    """ERC-20 Transfer logs of tx_hash via eth_getTransactionReceipt (Etherscan's `proxy`
    module), as [{logIndex, token, from, to, value}]. Raises UpstreamError on any transport or
    protocol failure, redacted so the API key never reaches a decision reason (same pattern as
    core.calls.fetch_abi / core.balances._chain_value)."""
    url = api_client.explorer_url(
        chainid, module="proxy", action="eth_getTransactionReceipt", txhash=tx_hash, apikey=key)
    try:
        response = api_client.api_get(url)
        payload = response.json()
    except Exception as error:
        raise UpstreamError(api_client.redact(error)) from None
    result = payload.get("result")
    if not result:
        raise UpstreamError(api_client.redact(str(payload.get("error") or "empty receipt")))
    logs = []
    for log in result.get("logs", []):
        topics = log.get("topics") or []
        if not topics or topics[0].lower() != TRANSFER_EVENT_TOPIC or len(topics) < 3:
            continue
        logs.append({
            "logIndex": int(log["logIndex"], 16),
            "token": str(log["address"]).lower(),
            "from": ("0x" + topics[1][-40:]).lower(),
            "to": ("0x" + topics[2][-40:]).lower(),
            "value": str(int(log.get("data", "0x0"), 16)),
        })
    return logs


class TxLogsCache:
    """Per-tx cache of ERC-20 Transfer logs (t_tx_logs), created idempotently like
    t_abi_cache/t_created_contracts_cache. A tx is fetched via eth_getTransactionReceipt at most
    once ever: once cached (even an empty result), it is never re-fetched. Never written by
    collection -- only this module populates it, on demand."""

    def __init__(self, dbname):
        self.dbname = dbname
        self.cache_error = None
        self.served = []

    def _connect(self):
        connection = db_connect(f"file:{self.dbname}?mode=rw", uri=True)
        connection.execute(
            "CREATE TABLE IF NOT EXISTS t_tx_logs (blockChain text, hash text, logIndex integer, "
            "token text, `from` text, `to` text, value text, UNIQUE(blockChain, hash, logIndex))")
        return connection

    def read(self, blockchain, tx_hash):
        """The cached logs for tx_hash, or None when not cached yet. A cached, empty result (a tx
        with no ERC-20 transfers) is [] -- distinct from None (the -1 marker row is filtered out)."""
        if self.dbname is None or self.cache_error:
            return None
        try:
            with closing(self._connect()) as connection:
                rows = connection.execute(
                    "SELECT logIndex, token, `from`, `to`, value FROM t_tx_logs "
                    "WHERE blockChain = ? AND hash = ?", (blockchain, tx_hash)).fetchall()
        except sqlite3.Error as error:
            self.cache_error = str(error)
            return None
        if not rows:
            return None
        self.served.append(tx_hash)
        return [{"logIndex": r[0], "token": r[1], "from": r[2], "to": r[3], "value": r[4]} for r in rows
                if r[0] != -1]

    def write(self, blockchain, tx_hash, logs):
        if self.dbname is None or self.cache_error:
            return
        try:
            with closing(self._connect()) as connection:
                connection.executemany(
                    "INSERT OR IGNORE INTO t_tx_logs VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [(blockchain, tx_hash, log["logIndex"], log["token"], log["from"], log["to"], log["value"])
                     for log in logs])
                if not logs:
                    # INFO: a marker row for a tx with no ERC-20 transfers, so read() can tell
                    # "not cached yet" from "cached, nothing found" without a second column
                    connection.execute(
                        "INSERT OR IGNORE INTO t_tx_logs VALUES (?, ?, -1, '', '', '', '')",
                        (blockchain, tx_hash))
                connection.commit()
        except sqlite3.Error as error:
            self.cache_error = str(error)

    def resolve(self, blockchain, tx_hash, chainid, key, budget, fetcher=None):
        """The Transfer logs for tx_hash, from cache or a fresh receipt call. Raises
        BudgetExhausted or UpstreamError when neither cached nor fetchable; the caller leaves
        the candidate unchecked on either."""
        fetcher = fetcher or fetch_transfer_logs
        cached = self.read(blockchain, tx_hash)
        if cached is not None:
            return cached
        if not budget.available():
            raise BudgetExhausted(tx_hash)
        logs = fetcher(chainid, key, tx_hash)
        budget.spend()
        self.write(blockchain, tx_hash, logs)
        return logs

    def decisions(self):
        found = []
        if self.cache_error:
            found.append(decisions.make("cache_unavailable", None, "t_tx_logs", self.cache_error))
        if self.served:
            found.append(decisions.make(
                "served_from_cache", None, "receipt already cached",
                f"{len(self.served)} transactions answered from the receipt log cache; no "
                "eth_getTransactionReceipt call made", {"hashes": sorted(set(self.served))}))
        return found


def _first_log_index(logs, frm, to, token):
    indexes = [log["logIndex"] for log in logs
               if log["token"] == token and log["from"] == frm and log["to"] == to]
    return min(indexes) if indexes else None


def _apply_ordering(candidates, address, dbname, blockchain, chainid, key, max_calls):
    """Splits candidates (found_loans for the queried address) into (kept, suspects,
    found_decisions, applied_max_calls): a candidate whose receipt shows the borrow leg
    (counterparty -> address) before the repay leg (address -> counterparty) stays a flash loan
    ("ordering": "checked"); otherwise it becomes a flash_loan_suspect example, reason "repay
    before borrow". A candidate whose receipt could not be checked (call cap, explorer error)
    stays a flash loan but "ordering": "unchecked"."""
    cache = TxLogsCache(dbname)
    budget = CallBudget(max_calls)
    kept, suspects = [], []
    unchecked_hashes = []
    found_decisions = []

    for candidate in candidates:
        candidate = dict(candidate)
        tx_hash, token, lender = candidate["hash"], candidate["token"], candidate["lender"]
        try:
            logs = cache.resolve(blockchain, tx_hash, chainid, key, budget)
        except BudgetExhausted:
            candidate["ordering"] = "unchecked"
            unchecked_hashes.append(tx_hash)
            kept.append(candidate)
            continue
        except UpstreamError as error:
            candidate["ordering"] = "unchecked"
            found_decisions.append(decisions.make(
                "upstream_error", tx_hash, "eth_getTransactionReceipt", str(error), {"hash": tx_hash}))
            kept.append(candidate)
            continue

        borrow_index = _first_log_index(logs, lender, address, token)
        repay_index = _first_log_index(logs, address, lender, token)
        if borrow_index is None or repay_index is None:
            # INFO: no Transfer log for a leg (native coin, other token): the receipt proves nothing,
            #       so the loan stays, unchecked (not a call-cap case, so not in unchecked_hashes)
            candidate["ordering"] = "unchecked"
            kept.append(candidate)
            continue
        if borrow_index < repay_index:
            candidate["ordering"] = "checked"
            kept.append(candidate)
        else:
            suspects.append({"hash": tx_hash, "token": token, "lender": lender, "fee_pct": candidate["fee_pct"],
                             "reason": "repay before borrow"})

    if unchecked_hashes:
        found_decisions.append(decisions.make(
            "call_cap_reached", address, f"max_calls={budget.max_calls}",
            "The receipt call budget ran out; some flash loan candidates were not ordering-checked",
            {"hashes": sorted(set(unchecked_hashes)), "calls": budget.calls}))
    found_decisions.extend(cache.decisions())
    return kept, suspects, found_decisions, budget.max_calls


def get_patterns(dbname, address, blockchain="eth", order=False, chainid=None, key=None,
                 max_calls=DEFAULT_MAX_CALLS):
    address = address.lower()
    data = _read(dbname, address, blockchain)
    unreadable = {}
    by_hash = _movements_by_hash(data, address, blockchain, unreadable)

    found_loans, suspects, swaps = [], [], []
    multi_transfer_hashes = 0
    for tx_hash, movements in by_hash.items():
        if len(movements) > 1:
            multi_transfer_hashes += 1
        loans, tx_suspects, remaining = classify_round_trips(tx_hash, movements)
        found_loans.extend(loans)
        suspects.extend(tx_suspects)
        swap = _swap(tx_hash, remaining)
        if swap:
            function = _resolve_function(dbname, blockchain, tx_hash)
            swap["function"] = function
            swap["basis"] = "function" if function else "flow"
            swaps.append(swap)
    found_loans.sort(key=lambda f: (f["hash"], f["token"], f["lender"]))
    swaps.sort(key=lambda s: s["hash"])

    # S18: order=True checks each candidate's receipt; order=False never calls the explorer and
    # every candidate stays unchecked.
    order_decisions = []
    applied_max_calls = max(1, min(max_calls, MAX_CALLS_CEILING))
    if order and found_loans:
        found_loans, ordering_suspects, order_decisions, applied_max_calls = _apply_ordering(
            found_loans, address, dbname, blockchain, chainid, key, max_calls)
        suspects.extend(ordering_suspects)
        found_loans.sort(key=lambda f: (f["hash"], f["token"], f["lender"]))
    else:
        for loan in found_loans:
            loan["ordering"] = "unchecked"

    found = []
    for scope in sorted(unreadable):
        entry = unreadable[scope]
        details = {"count": entry["count"], "fields": sorted(entry["fields"]), "hashes": entry["hashes"]}
        logger.warning("Patterns: unreadable stored value for %s: %s", scope, details)
        found.append(decisions.make(
            "value_unreadable", scope, "non-numeric stored value counted as 0",
            "A stored numeric field was not a number and was counted as 0", details))
    if suspects:
        suspects.sort(key=lambda s: (s["hash"], s["token"], s["lender"]))
        found.append(decisions.make(
            "flash_loan_suspect", address, f"round trip fee above {MAX_FLASH_LOAN_FEE_PCT}%",
            "A borrow-and-repay shape with an implausible fee was not reported as a flash loan: it is "
            "more likely a vault mint/burn or a deposit/withdraw, or a receipt showed the repay leg "
            "before the borrow leg",
            {"count": len(suspects), "max_fee_pct": MAX_FLASH_LOAN_FEE_PCT, "examples": suspects[:5]}))
    found.extend(order_decisions)
    if found_loans or swaps or multi_transfer_hashes:
        found.append(decisions.make(
            "pattern_partial", address, "tokentx scoped to the queried address",
            "Only the queried address's own transfers are stored; a flash loan or swap spanning "
            "other contracts' legs can be missing. Download the attack contract's own history "
            "for the full picture.",
            {"flash_loans": len(found_loans), "swaps": len(swaps), "multi_transfer_txs": multi_transfer_hashes}))
    _persist(dbname, address, blockchain, found)
    result = {"address": address, "flash_loans": found_loans, "swaps": swaps, "decisions": found}
    if order:
        checked = sum(1 for loan in found_loans if loan["ordering"] == "checked")
        result["order"] = {"max_calls": applied_max_calls, "checked": checked,
                           "unchecked": len(found_loans) - checked}
    return result
