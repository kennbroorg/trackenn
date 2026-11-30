"""odd/tasks/backend-backlog-c.md, T16 S14 (R3): GET /patterns reports flash loans and swaps
inside a single tx, from stored t_transfers/t_internals only."""
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

import app as app_module

FIXTURES = Path(__file__).resolve().parent / "fixtures"

ATTACKER = "0xebc29199c817dc47ba12e3f86102564d640cbf99"
C310_HASH = "0xc310a0affe2169d1f6feec1c63dbc7f7c62a887fa48795d327d4d2da2d6b111d"
ADAI = "0x028171bca77440897b824ca71d1c56cac55b68a3"
DAI = "0x6b175474e89094c44da98b954eedeac495271d0f"

CENTRAL = "0xc2222222222222222222222222222222222222cc"
LENDER = "0x1e11111111111111111111111111111111111111"
POOL = "0xf0000000000000000000000000000000000000f0"
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
VITALIK = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045"

CONFIG = {"ethscan": "K", "bscscan": "K2", "level": "INFO"}


@pytest.fixture
def client(db):
    app_module.app.state.config = {**CONFIG, "dbname": str(db)}
    with TestClient(app_module.app) as test_client:
        yield test_client


def insert(path, table, **values):
    with closing(sqlite3.connect(path)) as conn:
        columns = [row[0] for row in conn.execute(f"SELECT name FROM pragma_table_info('{table}')")]
        row = {column: values.get(column, 0) for column in columns}
        row["blockChain"] = values.get("blockChain", "eth")
        pd.DataFrame([row]).to_sql(table, conn, if_exists="append", index=False)
        conn.commit()


def transfer(path, h, frm, to, value, contract, symbol="TOK", decimals=18, blockchain="eth", timestamp=1,
             log_index=0):
    # INFO: the real schema's UNIQUE constraint on t_transfers does not include logIndex, so two
    # rows of the same tx with the same from/to/value collide; blockNumber stands in for it here.
    insert(path, "t_transfers", hash=h, **{"from": frm, "to": to}, value=str(value),
           contractAddress=contract, tokenSymbol=symbol, tokenDecimal=str(decimals),
           blockChain=blockchain, timeStamp=str(timestamp), blockNumber=log_index)


def internal(path, h, frm, to, value, blockchain="eth", timestamp=1, is_error=0):
    insert(path, "t_internals", hash=h, **{"from": frm, "to": to}, value=str(value),
           blockChain=blockchain, timeStamp=str(timestamp), isError=str(is_error))


def tx(path, h, frm, to, input_hex="0x", method_id="", function_name="", blockchain="eth", timestamp=1):
    insert(path, "t_transactions", hash=h, **{"from": frm, "to": to}, input=input_hex,
           methodId=method_id, functionName=function_name, blockChain=blockchain, timeStamp=str(timestamp))


def load_c310_fixture(path):
    """P1: the 20 real ERC-20 transfer logs of tx 0xc310..., fetched once live from the receipt
    via Etherscan's eth_getTransactionReceipt (tests/fixtures/c310_transfers.json), stored exactly
    as collected so the test never touches the network."""
    rows = json.loads((FIXTURES / "c310_transfers.json").read_text())
    for row in rows:
        transfer(path, C310_HASH, row["from"], row["to"], row["value"], row["contract"],
                 symbol=row["symbol"], decimals=row["decimals"], log_index=row["logIndex"])


def by_token_lender(body):
    return {(f["token"], f["lender"]): f for f in body["flash_loans"]}


# ---- P1: the real flash loan of tx 0xc310 ----

def test_p1_real_0xc310_flash_loan_amounts_and_fee(client, db):
    load_c310_fixture(db)

    body = client.get("/patterns", params={"address": ATTACKER}).json()

    assert len(body["flash_loans"]) == 1
    loan = body["flash_loans"][0]
    assert loan["hash"] == C310_HASH
    assert loan["token"] == DAI
    assert loan["lender"] == ADAI
    assert loan["borrowed"] == "30000000"
    assert loan["repaid"] == "30027000"
    assert loan["fee"] == "27000"
    assert loan["fee_pct"] == 0.09
    assert body["swaps"] == []


def test_p1_pattern_partial_decision_emitted_once(client, db):
    load_c310_fixture(db)
    body = client.get("/patterns", params={"address": ATTACKER}).json()
    partial = [d for d in body["decisions"] if d["code"] == "pattern_partial"]
    assert len(partial) == 1
    assert partial[0]["scope"] == ATTACKER


# ---- P2: synthetic swap, both amounts, function vs flow basis ----

def test_p2_synthetic_usdc_to_weth_swap_reported_with_both_amounts(client, db):
    transfer(db, "0xswap", CENTRAL, POOL, 2500 * 10**6, USDC, symbol="USDC", decimals=6)
    transfer(db, "0xswap", POOL, CENTRAL, 1 * 10**18, WETH, symbol="WETH", decimals=18)

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert len(body["swaps"]) == 1
    swap = body["swaps"][0]
    assert swap["hash"] == "0xswap"
    assert swap["sent"] == [{"token": USDC, "symbol": "USDC", "amount": "2500", "to": POOL}]
    assert swap["received"] == [{"token": WETH, "symbol": "WETH", "amount": "1", "from": POOL}]
    assert swap["basis"] == "flow"
    assert swap["function"] is None


def test_p2_swap_function_resolved_from_stored_function_name(client, db):
    tx(db, "0xswap", CENTRAL, POOL, "0x12345678", method_id="0x12345678", function_name="swapExactTokensForTokens()")
    transfer(db, "0xswap", CENTRAL, POOL, 2500 * 10**6, USDC, symbol="USDC", decimals=6)
    transfer(db, "0xswap", POOL, CENTRAL, 1 * 10**18, WETH, symbol="WETH", decimals=18)

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    swap = body["swaps"][0]
    assert swap["function"] == "swapExactTokensForTokens()"
    assert swap["basis"] == "function"


# ---- P3: round trip across different txs is not a flash loan ----

def test_p3_round_trip_across_different_txs_is_not_a_flash_loan(client, db):
    transfer(db, "0xborrow", LENDER, CENTRAL, 1000 * 10**18, DAI, symbol="DAI", timestamp=1)
    transfer(db, "0xrepay", CENTRAL, LENDER, 1005 * 10**18, DAI, symbol="DAI", timestamp=2)

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert body["flash_loans"] == []


# ---- P4: repayment smaller than the borrowed amount is not a flash loan ----

def test_p4_partial_repayment_is_not_a_flash_loan(client, db):
    transfer(db, "0xtx", LENDER, CENTRAL, 1000 * 10**18, DAI, symbol="DAI")
    transfer(db, "0xtx", CENTRAL, LENDER, 900 * 10**18, DAI, symbol="DAI")

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert body["flash_loans"] == []


# ---- P5 justification helper is exercised live separately (see task report); here a synthetic
#      "benign control" shape is pinned: unrelated in/out transfers to different counterparties
#      never form a flash loan or a swap. ----

def test_p5_unrelated_transfers_to_different_counterparties_report_nothing(client, db):
    transfer(db, "0xa", LENDER, CENTRAL, 10 * 10**18, DAI, symbol="DAI", timestamp=1)
    transfer(db, "0xb", CENTRAL, POOL, 5 * 10**18, DAI, symbol="DAI", timestamp=2)

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert body["flash_loans"] == [] and body["swaps"] == []


# ---- P6: no writes to investigation tables, idempotent decisions ----

def table_counts(path):
    with closing(sqlite3.connect(path)) as conn:
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
                  if r[0] != "t_decisions"]
        return {t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables}


def stored_decisions(path):
    with closing(sqlite3.connect(path)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='t_decisions'").fetchone():
            return []
        return conn.execute("SELECT code, scope, details FROM t_decisions ORDER BY rowid").fetchall()


def test_p6_no_writes_to_investigation_tables_and_idempotent_decisions(client, db):
    load_c310_fixture(db)
    before = table_counts(db)
    first = client.get("/patterns", params={"address": ATTACKER}).json()
    stored = stored_decisions(db)
    second = client.get("/patterns", params={"address": ATTACKER}).json()
    assert first == second
    assert table_counts(db) == before
    assert len(stored) == 1
    assert stored_decisions(db) == stored


# ---- a flash loan's own borrow/repay legs are not also reported as a swap ----

def test_flash_loan_legs_are_not_also_reported_as_a_swap(client, db):
    transfer(db, "0xtx", LENDER, ATTACKER, 1000 * 10**18, DAI, symbol="DAI")
    transfer(db, "0xtx", ATTACKER, LENDER, 1005 * 10**18, DAI, symbol="DAI")

    body = client.get("/patterns", params={"address": ATTACKER}).json()

    assert len(body["flash_loans"]) == 1
    assert body["swaps"] == []


# ---- missing address / invalid network / unreadable DB ----

def test_missing_address_is_rejected(client):
    assert client.get("/patterns").status_code == 400


def test_invalid_network_is_rejected(client, db):
    response = client.get("/patterns", params={"address": CENTRAL, "network": "etth"})
    assert response.status_code == 400
    assert response.json()["detail"] == "Invalid 'network' value: use eth or bsc"


def test_unreadable_database_answers_503(client, db):
    db.write_bytes(b"not a sqlite database at all" * 100)
    response = client.get("/patterns", params={"address": CENTRAL})
    assert response.status_code == 503
    assert response.json()["detail"] == "Investigation database could not be read"


def test_swap_with_malformed_stored_input_falls_back_to_flow(client, db):
    # INFO: review-4fac755a9ce83efd R3-003: non-hex input must never answer 500
    transfer(db, "0xbadin", CENTRAL, POOL, 2500 * 10**6, USDC, symbol="USDC", decimals=6)
    transfer(db, "0xbadin", POOL, CENTRAL, 1 * 10**18, WETH, symbol="WETH", decimals=18)
    tx(db, "0xbadin", CENTRAL, POOL, input_hex="0x38ed1739zzzz")

    response = client.get("/patterns", params={"address": CENTRAL})

    assert response.status_code == 200
    swap = response.json()["swaps"][0]
    assert (swap["basis"], swap["function"]) == ("flow", None)


def test_mint_then_burn_from_the_zero_address_is_not_a_flash_loan(client, db):
    # INFO: L65: a lending/deposit token minted to the address and burned in the same tx is not a loan;
    # the zero address cannot lend, so it is never a lender (generic rule, no protocol knowledge)
    zero = "0x" + "0" * 40
    receipt = "0xd000000000000000000000000000000000000d01"
    transfer(db, "0xmint", zero, CENTRAL, 200 * 10**18, receipt, symbol="dTOK")
    transfer(db, "0xmint", CENTRAL, zero, 200 * 10**18, receipt, symbol="dTOK")

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert body["flash_loans"] == []


VAULT = "0xfa00000000000000000000000000000000000fa1"
VTOKEN = "0xfb00000000000000000000000000000000000fb1"


def test_round_trip_with_an_extreme_fee_is_not_a_flash_loan_but_a_suspect_decision(client, db):
    # INFO: L72: vault-style mint/burn through a contract looks like borrow+repay with an absurd "fee";
    # real flash loan fees are far below 1%, so such a round trip is reported as suspect, never as a loan
    transfer(db, "0xvault", VAULT, CENTRAL, 100 * 10**18, VTOKEN, symbol="vTOK", log_index=1)
    transfer(db, "0xvault", CENTRAL, VAULT, 200 * 10**18, VTOKEN, symbol="vTOK", log_index=2)

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert body["flash_loans"] == []
    assert body["swaps"] == []
    suspects = [d for d in body["decisions"] if d["code"] == "flash_loan_suspect"]
    assert len(suspects) == 1 and suspects[0]["scope"] == CENTRAL
    assert suspects[0]["details"] == {
        "count": 1, "max_fee_pct": 1.0,
        "examples": [{"hash": "0xvault", "token": VTOKEN, "lender": VAULT, "fee_pct": 100.0}]}


def test_round_trip_with_a_small_fee_is_still_a_flash_loan(client, db):
    transfer(db, "0xsmall", VAULT, CENTRAL, 1000 * 10**18, VTOKEN, symbol="vTOK", log_index=1)
    transfer(db, "0xsmall", CENTRAL, VAULT, 1005 * 10**18, VTOKEN, symbol="vTOK", log_index=2)

    body = client.get("/patterns", params={"address": CENTRAL}).json()

    assert [(f["hash"], f["fee_pct"]) for f in body["flash_loans"]] == [("0xsmall", 0.5)]
    assert "flash_loan_suspect" not in [d["code"] for d in body["decisions"]]


ZERO = "0x" + "0" * 40
RECEIPT = "0xae00000000000000000000000000000000000ae1"


@pytest.mark.parametrize("legs, expected", [
    # (from, to, value, token, symbol) relative to CENTRAL; generic shapes, no protocol knowledge
    ([(CENTRAL, POOL, 100, USDC, "USDC"), (POOL, CENTRAL, 1, WETH, "WETH")], "swap"),
    ([(CENTRAL, POOL, 100, USDC, "USDC"), (ZERO, CENTRAL, 100, RECEIPT, "aUSDC")], "deposit"),
    ([(CENTRAL, ZERO, 100, RECEIPT, "aUSDC"), (POOL, CENTRAL, 100, USDC, "USDC")], "withdraw"),
    ([(CENTRAL, ZERO, 100, RECEIPT, "aUSDC"), (ZERO, CENTRAL, 90, WETH, "vWETH")], "convert"),
])
def test_swap_kind_says_whether_a_token_was_minted_or_burned(client, db, legs, expected):
    # INFO: L78: a minted receipt token (from 0x0) is a deposit, a burned one (to 0x0) a withdrawal
    for index, (frm, to, value, token, symbol) in enumerate(legs):
        transfer(db, "0xkind", frm, to, value * 10**6, token, symbol=symbol, decimals=6, log_index=index)

    swaps = client.get("/patterns", params={"address": CENTRAL}).json()["swaps"]

    assert [(s["hash"], s["kind"]) for s in swaps] == [("0xkind", expected)]
