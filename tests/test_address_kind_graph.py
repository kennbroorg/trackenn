"""odd/tasks/address-kind.md, T2 S1/S5: Star (get_trx_from_addresses_opt) and Complex
(store_nodes_links_db/get_nodes_links_bd) must tag nodes from core.address_kind.classify_addresses,
so the same address gets the same kind in both modes, and "unknown" is never defaulted to
"contract" or "wallet" (S2/S5). Through the public stream (event_stream_ether), the only
entry point that drives both builders with real stored data.
"""
import json
import shutil
import sqlite3
from contextlib import closing

import pytest

from core import api_client, eth
from test_eth_logic import CENTRAL, FRIEND, FUNDER, T0, TOKEN, collect, tx

# INFO: SIGNER only ever appears as `from` of a plain transaction -> wallet evidence (S2).
# PLAIN_RECIPIENT only ever appears as `to` of a plain ETH transfer -> no evidence -> unknown.
# TOKEN_CONTRACT is the contractAddress of a stored ERC-20 transfer -> contract evidence.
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
    def get(url):
        action = url.split("action=")[1].split("&")[0]
        response = api_client.requests.Response()
        response.status_code = 200
        response._content = json.dumps(EXPLORER[action]).encode()
        return response

    monkeypatch.setattr(api_client, "api_get", get)


def node_tags(content):
    return {node["id"]: node["tag"] for node in content["graph"]["nodes"]}


def stored_kind(db, address):
    with closing(sqlite3.connect(db)) as conn:
        row = conn.execute("SELECT kind FROM t_address_kind WHERE address = ?", (address.lower(),)).fetchone()
    return row[0] if row else None


@pytest.mark.parametrize("graph", ["Star", "Complex"])
def test_plain_recipient_with_no_evidence_is_unknown(db, explorer, graph):
    _, content = collect(eth.event_stream_ether, db, "eth", graph=graph)

    tags = node_tags(content)
    assert "unknown" in tags[PLAIN_RECIPIENT]
    assert "wallet" not in tags[PLAIN_RECIPIENT]
    assert "contract" not in tags[PLAIN_RECIPIENT]


@pytest.mark.parametrize("graph", ["Star", "Complex"])
def test_signer_is_wallet(db, explorer, graph):
    _, content = collect(eth.event_stream_ether, db, "eth", graph=graph)

    tags = node_tags(content)
    assert "wallet" in tags[SIGNER]
    assert "unknown" not in tags[SIGNER]
    assert "contract" not in tags[SIGNER]


@pytest.mark.parametrize("graph", ["Star", "Complex"])
def test_token_contract_is_contract(db, explorer, graph):
    _, content = collect(eth.event_stream_ether, db, "eth", graph=graph)

    tags = node_tags(content)
    assert "contract" in tags[TOKEN_CONTRACT]
    assert "unknown" not in tags[TOKEN_CONTRACT]
    assert "wallet" not in tags[TOKEN_CONTRACT]


def test_same_address_same_tag_in_star_and_complex(db, tmp_path, explorer):
    db2 = tmp_path / "test2.db"
    shutil.copy(db, db2)

    _, star = collect(eth.event_stream_ether, db, "eth", graph="Star")
    _, complex_content = collect(eth.event_stream_ether, db2, "eth", graph="Complex")

    star_tags = node_tags(star)
    complex_tags = node_tags(complex_content)
    for address in [SIGNER, PLAIN_RECIPIENT, TOKEN_CONTRACT]:
        star_kind = {t for t in star_tags[address] if t in ("wallet", "contract", "unknown")}
        complex_kind = {t for t in complex_tags[address] if t in ("wallet", "contract", "unknown")}
        assert star_kind == complex_kind, address


@pytest.mark.parametrize("graph", ["Star", "Complex"])
def test_unknown_is_never_counted_as_wallet_or_contract_in_stats(db, explorer, graph):
    _, content = collect(eth.event_stream_ether, db, "eth", graph=graph)

    tags = node_tags(content)
    unknown_count = sum(1 for node_tags_ in tags.values() if "unknown" in node_tags_)
    assert unknown_count >= 1
    assert content["stat"]["stat_wal"] + content["stat"]["stat_con"] < len(tags)
