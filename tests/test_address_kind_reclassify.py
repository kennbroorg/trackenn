"""odd/tasks/address-kind.md, T6 S9-S12: one kind tag per address (reclassify never adds a
second wallet/contract/unknown row next to a stale one), zero-cost reclassify on the cached
read path (S10), and stats counted once from the current kind (S11). The explorer is faked
in every test (never the real Etherscan API), same pattern as test_eth_logic.py and
test_address_kind_graph.py; the root cause is L9 (odd/tasks/address-kind.md)."""
import json
import shutil
import sqlite3
from contextlib import closing

import pytest

from core import address_kind, api_client, eth
from test_eth_logic import CENTRAL, FRIEND, FUNDER, T0, TOKEN, collect, tx

SIGNER = FUNDER
PLAIN_RECIPIENT = FRIEND
TOKEN_CONTRACT = TOKEN

EXPLORER = {
    "getcontractcreation": {"status": "0", "message": "No data found", "result": None},
    "txlist": {"status": "1", "message": "OK", "result": [
        tx(1, SIGNER, CENTRAL, 2 * 10**18), tx(2, CENTRAL, PLAIN_RECIPIENT, 10**18),
        tx(3, CENTRAL, TOKEN_CONTRACT, 0, input="0xa9059cbb00")]},
    "txlistinternal": {"status": "0", "message": "No data found", "result": []},
    "tokentx": {"status": "1", "message": "OK", "result": [{
        "blockNumber": "104", "timeStamp": str(T0 + 240), "hash": "0xt4", "nonce": "4", "blockHash": "0xbh4",
        "from": PLAIN_RECIPIENT, "contractAddress": TOKEN_CONTRACT, "to": CENTRAL, "value": "2500000",
        "tokenName": "Tether", "tokenSymbol": "USDT", "tokenDecimal": "6", "transactionIndex": "0",
        "gas": "60000", "gasPrice": "1000000000", "gasUsed": "50000", "cumulativeGasUsed": "50000",
        "input": "deprecated", "confirmations": "10"}]},
    "tokennfttx": {"status": "0", "message": "No transactions found", "result": []},
    "token1155tx": {"status": "0", "message": "No transactions found", "result": []},
}


@pytest.fixture
def explorer(monkeypatch):
    calls = []

    def get(url):
        action = url.split("action=")[1].split("&")[0]
        calls.append(action)
        response = api_client.requests.Response()
        response.status_code = 200
        response._content = json.dumps(EXPLORER[action]).encode()
        return response

    monkeypatch.setattr(api_client, "api_get", get)
    return calls


def tags_for(db, address):
    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute(
            "SELECT tag FROM t_tags WHERE lower(address) = ?", (address.lower(),)).fetchall()
    return [r[0] for r in rows]


def node_tags(db, address):
    with closing(sqlite3.connect(db)) as conn:
        row = conn.execute(
            "SELECT tag FROM t_nodes_classification WHERE lower(address) = ?", (address.lower(),)).fetchone()
    return json.loads(row[0]) if row else None


def node_tags_by_id(content, address):
    for node in content["graph"]["nodes"]:
        if node["id"] == address:
            return node["tag"]
    raise AssertionError(f"{address} not drawn")


def make_old_state_db(db):
    """Builds the exact pre-S9 corruption L9 describes: t_tags carries a stale kind next to
    the current one for a re-tagged address (the INSERT-OR-IGNORE-only bug), the frozen
    t_nodes_classification JSON list still carries the stale kind too, and t_address_kind
    does not exist yet (a DB collected before the classifier)."""
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("DROP TABLE IF EXISTS t_address_kind")
        conn.execute(
            "INSERT OR IGNORE INTO t_tags (blockChain, address, tag) VALUES ('eth', ?, 'wallet')",
            (TOKEN_CONTRACT,))  # INFO: stale kind next to the current 'contract' row
        conn.execute(
            "UPDATE t_nodes_classification SET tag = ? WHERE lower(address) = ?",
            (json.dumps(["contract", "wallet"]), TOKEN_CONTRACT.lower()))
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")  # INFO: db is WAL-mode; a plain file
        # copy right after would miss committed rows still sitting in the -wal file


# ---- S9: a re-tag keeps exactly one kind row, other tags untouched ----

def test_retag_keeps_exactly_one_kind_row_other_tags_untouched(db, explorer):
    collect(eth.event_stream_ether, db, "eth", graph="Star")

    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [TOKEN_CONTRACT], blockchain="eth")

    tags = tags_for(db, TOKEN_CONTRACT)
    kind_tags = [t for t in tags if t in ("wallet", "contract", "unknown")]
    assert kind_tags == ["contract"]
    assert node_tags(db, TOKEN_CONTRACT) == ["contract"]


def test_retag_never_touches_other_tags(db, explorer):
    collect(eth.event_stream_ether, db, "eth", graph="Star")
    before = set(tags_for(db, CENTRAL))

    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [CENTRAL], blockchain="eth")

    after = set(tags_for(db, CENTRAL))
    assert after == before  # central/path/wallet unchanged, nothing removed or duplicated


# ---- explorer-sourced kind wins over a later reclassify ----

def test_explorer_sourced_kind_not_overwritten_by_reclassify(db, explorer):
    collect(eth.event_stream_ether, db, "eth", graph="Star")
    with closing(sqlite3.connect(db)) as conn:
        address_kind._ensure_table(conn)
        conn.execute(
            "INSERT OR REPLACE INTO t_address_kind (blockChain, address, kind, evidence, source, updated_at) "
            "VALUES ('eth', ?, 'wallet', '[\"explorer_getcontractcreation\"]', 'explorer', 1)",
            (TOKEN_CONTRACT.lower(),))
        conn.commit()

    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [TOKEN_CONTRACT], blockchain="eth")

    with closing(sqlite3.connect(db)) as conn:
        kind, source = conn.execute(
            "SELECT kind, source FROM t_address_kind WHERE address = ?", (TOKEN_CONTRACT.lower(),)).fetchone()
    assert (kind, source) == ("wallet", "explorer")
    assert tags_for(db, TOKEN_CONTRACT) == ["wallet"]
    assert node_tags(db, TOKEN_CONTRACT) == ["wallet"]


# ---- S10/S11/S12: a DB built in the old state reads consistently through the cached path ----

def test_old_state_db_shows_same_kind_in_star_and_complex(db, explorer):
    collect(eth.event_stream_ether, db, "eth", graph="Star")
    make_old_state_db(db)
    db_complex = str(db) + ".complex"
    shutil.copy(db, db_complex)

    explorer.clear()
    _, star = collect(eth.event_stream_ether, db, "eth", graph="Star")
    assert explorer == []  # S10: zero explorer calls on the cached read

    explorer.clear()
    _, complex_content = collect(eth.event_stream_ether, db_complex, "eth", graph="Complex")
    assert explorer == []

    for address in [SIGNER, PLAIN_RECIPIENT, TOKEN_CONTRACT]:
        star_kind = {t for t in node_tags_by_id(star, address) if t in ("wallet", "contract", "unknown")}
        complex_kind = {t for t in node_tags_by_id(complex_content, address) if t in ("wallet", "contract", "unknown")}
        assert star_kind == complex_kind, address
        assert len(star_kind) == 1, address  # never both wallet and contract on the same node


def test_old_state_db_reports_same_wallet_contract_stats_for_shared_nodes(db, explorer):
    collect(eth.event_stream_ether, db, "eth", graph="Star")
    make_old_state_db(db)
    db_complex = str(db) + ".complex2"
    shutil.copy(db, db_complex)

    _, star = collect(eth.event_stream_ether, db, "eth", graph="Star")
    _, complex_content = collect(eth.event_stream_ether, db_complex, "eth", graph="Complex")

    assert star["stat"]["stat_wal"] == complex_content["stat"]["stat_wal"]
    assert star["stat"]["stat_con"] == complex_content["stat"]["stat_con"]


def test_stats_never_count_an_address_twice(db, explorer):
    collect(eth.event_stream_ether, db, "eth", graph="Complex")
    make_old_state_db(db)

    _, content = collect(eth.event_stream_ether, db, "eth", graph="Complex")

    nodes = content["graph"]["nodes"]
    assert content["stat"]["stat_wal"] + content["stat"]["stat_con"] <= len(nodes)
    # INFO: TOKEN_CONTRACT carried ["contract", "wallet"] in the old-state fixture; after the
    # cached-path reclassify it must count once, as contract (the current evidence-based kind).
    assert node_tags_by_id(content, TOKEN_CONTRACT) == ["contract"]


def test_zero_explorer_calls_on_cached_read(db, explorer, monkeypatch):
    collect(eth.event_stream_ether, db, "eth", graph="Star")
    make_old_state_db(db)

    def fail(url):
        pytest.fail(f"unexpected explorer call: {url}")

    monkeypatch.setattr(api_client, "api_get", fail)
    messages, _ = collect(eth.event_stream_ether, db, "eth", graph="Star")
    assert messages[-1]["end"] is True and messages[-1]["error"] is False
