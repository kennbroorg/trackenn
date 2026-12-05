"""odd/tasks/address-kind.md, T4 S6: GET /address-kind verifies on the explorer the kind of
addresses core.address_kind.py left `unknown`, zero-cost first (no explorer call) then opt-in
verification batched 5 per getcontractcreation call. Explorer always faked (never the real
Etherscan API), same pattern as tests/test_api_v2_migration.py and tests/test_created_contracts.py."""
import json
import sqlite3
from contextlib import closing

import pytest
from fastapi.testclient import TestClient

import app as app_module
from core import address_kind, api_client

CENTRAL = "0xa0000000000000000000000000000000000000aa"
WALLET = "0xb0000000000000000000000000000000000000bb"
CONTRACT = "0xc0000000000000000000000000000000000000cc"
UNKNOWN1 = "0xd0000000000000000000000000000000000000dd"
UNKNOWN2 = "0xe0000000000000000000000000000000000000ee"

CONFIG = {"ethscan": "K1", "bscscan": "K2", "level": "INFO"}


def insert_tag(db, address, tag, blockchain="eth"):
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("INSERT OR IGNORE INTO t_tags (blockChain, address, tag) VALUES (?, ?, ?)",
                     (blockchain, address, tag))
        conn.commit()


def insert_kind(db, address, kind, source="local", blockchain="eth"):
    with closing(sqlite3.connect(db)) as conn:
        address_kind._ensure_table(conn)
        conn.execute(
            "INSERT OR REPLACE INTO t_address_kind (blockChain, address, kind, evidence, source, updated_at) "
            "VALUES (?, ?, ?, '[]', ?, 1)", (blockchain, address, kind, source))
        conn.commit()


def insert_node(db, address, tags):
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("INSERT OR REPLACE INTO t_nodes_classification (id, address, tag, label) VALUES (?, ?, ?, '[]')",
                     (address, address, json.dumps(tags)))
        conn.commit()


def node_tags(db, address):
    with closing(sqlite3.connect(db)) as conn:
        row = conn.execute("SELECT tag FROM t_nodes_classification WHERE address = ?", (address,)).fetchone()
    return json.loads(row[0]) if row else None


def stored_kind(db, address):
    with closing(sqlite3.connect(db)) as conn:
        row = conn.execute("SELECT kind, source FROM t_address_kind WHERE address = ?", (address,)).fetchone()
    return row


def tags_for(db, address):
    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute("SELECT tag FROM t_tags WHERE address = ?", (address,)).fetchall()
    return {r[0] for r in rows}


def seed_graph(db, kinds):
    """kinds: {address: kind}. Sets up t_tags and t_address_kind as the stream would."""
    for address, kind in kinds.items():
        insert_tag(db, address, kind)
        insert_kind(db, address, kind)
        insert_node(db, address, [kind])


@pytest.fixture
def client(db):
    app_module.app.state.config = {**CONFIG, "dbname": str(db)}
    with TestClient(app_module.app) as test_client:
        yield test_client


def creation_response(created):
    """Fake getcontractcreation success answer: `created` addresses were created, others absent."""
    return {"status": "1", "message": "OK",
            "result": [{"contractAddress": a, "contractCreator": "0xc", "txHash": "0xh"} for a in created]}


# ---- S6 zero-cost read: counts/unknown list, no explorer call ----

def test_zero_cost_read_reports_counts_and_unknown_list(client, db):
    seed_graph(db, {WALLET: "wallet", CONTRACT: "contract", UNKNOWN1: "unknown", UNKNOWN2: "unknown"})

    response = client.get("/address-kind", params={"address": CENTRAL})

    assert response.status_code == 200
    body = response.json()
    assert body["address"] == CENTRAL
    assert body["counts"] == {"wallet": 1, "contract": 1, "unknown": 2}
    assert sorted(body["unknown"]) == sorted([UNKNOWN1, UNKNOWN2])
    assert body["explorer_calls"] == 0
    assert body["decisions"] == []


def test_no_explorer_call_when_there_are_no_unknowns(client, db, monkeypatch):
    seed_graph(db, {WALLET: "wallet", CONTRACT: "contract"})
    monkeypatch.setattr(api_client, "api_get", lambda url: pytest.fail("no explorer call expected"))

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert response.status_code == 200
    body = response.json()
    assert body["counts"] == {"wallet": 1, "contract": 1, "unknown": 0}
    assert body["explorer_calls"] == 0


# ---- verify=true: batching and the explorer <-> contract/wallet rule ----

def test_verify_batches_5_per_call(client, db, monkeypatch):
    unknowns = [f"0xf{i:039x}" for i in range(7)]  # 7 unknowns -> 2 batches (5 + 2)
    seed_graph(db, {address: "unknown" for address in unknowns})
    calls = []

    def fake_get(url):
        addresses = url.split("contractaddresses=")[1].split("&")[0].split(",")
        calls.append(addresses)
        return fake_response(creation_response([]))

    monkeypatch.setattr(api_client, "api_get", fake_get)

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert response.status_code == 200
    assert len(calls) == 2
    assert len(calls[0]) == 5
    assert len(calls[1]) == 2
    assert response.json()["explorer_calls"] == 2


def test_verify_caps_at_max(client, db, monkeypatch):
    unknowns = [f"0xf{i:039x}" for i in range(7)]
    seed_graph(db, {address: "unknown" for address in unknowns})
    calls = []

    def fake_get(url):
        addresses = url.split("contractaddresses=")[1].split("&")[0].split(",")
        calls.append(addresses)
        return fake_response(creation_response([]))

    monkeypatch.setattr(api_client, "api_get", fake_get)

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true", "max": "3"})

    assert response.status_code == 200
    checked = sum(len(c) for c in calls)
    assert checked == 3
    body = response.json()
    assert body["counts"] == {"wallet": 3, "contract": 0, "unknown": 4}  # cap: 3 checked -> wallet, 4 left unknown


def test_explorer_returned_address_becomes_contract(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown"})
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(creation_response([UNKNOWN1])))

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert response.status_code == 200
    assert response.json()["counts"] == {"wallet": 0, "contract": 1, "unknown": 0}
    assert stored_kind(db, UNKNOWN1) == ("contract", "explorer")


def test_answered_but_missing_address_becomes_wallet(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown", UNKNOWN2: "unknown"})
    # explorer answers successfully for the batch but only returns UNKNOWN1 as created
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(creation_response([UNKNOWN1])))

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert response.status_code == 200
    body = response.json()
    assert body["counts"] == {"wallet": 1, "contract": 1, "unknown": 0}
    assert stored_kind(db, UNKNOWN2) == ("wallet", "explorer")


# ---- failed batch: stays unknown + decision, never guesses ----

def test_failed_batch_leaves_addresses_unknown_and_adds_a_decision(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown"})
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(
        {"status": "0", "message": "NOTOK", "result": "Max rate limit reached"}))

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert response.status_code == 200
    body = response.json()
    assert body["counts"] == {"wallet": 0, "contract": 0, "unknown": 1}
    assert UNKNOWN1 in body["unknown"]
    assert any(d["code"] == "upstream_error" for d in body["decisions"])
    assert stored_kind(db, UNKNOWN1) == ("unknown", "local")  # never guessed, kind untouched


# ---- persistence: source=explorer, visible in t_tags/t_nodes_classification ----

def test_verified_result_persisted_with_source_explorer_and_visible_in_tags(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown"})
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(creation_response([UNKNOWN1])))

    client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert stored_kind(db, UNKNOWN1) == ("contract", "explorer")
    assert tags_for(db, UNKNOWN1) == {"contract"}
    assert node_tags(db, UNKNOWN1) == ["contract"]


# ---- a later local classify never overwrites an explorer-sourced kind ----

def test_local_classify_never_overwrites_explorer_sourced_kind(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown"})
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(creation_response([UNKNOWN1])))
    client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})
    assert stored_kind(db, UNKNOWN1) == ("contract", "explorer")

    # A local classify later finds signer evidence for the same address (e.g. EIP-7702-style
    # new data); S4 says an explorer-sourced row is never overwritten by local evidence.
    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [UNKNOWN1], blockchain="eth")

    assert stored_kind(db, UNKNOWN1) == ("contract", "explorer")


# ---- 400 / 503 ----

def test_missing_address_is_400(client):
    response = client.get("/address-kind")
    assert response.status_code == 400


def test_bsc_network_is_400(client):
    response = client.get("/address-kind", params={"address": CENTRAL, "network": "bsc"})
    assert response.status_code == 400


def test_unreadable_database_is_503(client, db):
    db.write_bytes(b"not a sqlite database at all" * 100)
    response = client.get("/address-kind", params={"address": CENTRAL})
    assert response.status_code == 503


def fake_response(body):
    response = api_client.requests.Response()
    response.status_code = 200
    response._content = json.dumps(body).encode()
    return response


def test_no_data_found_answer_makes_every_address_in_the_batch_a_wallet(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown"})
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(
        {"status": "0", "message": "No data found", "result": None}))

    body = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"}).json()

    assert body["counts"] == {"wallet": 1, "contract": 0, "unknown": 0}
    assert body["decisions"] == []
    assert stored_kind(db, UNKNOWN1) == ("wallet", "explorer")


def test_unexpected_status_0_answer_is_a_failed_batch_not_a_wallet(client, db, monkeypatch):
    seed_graph(db, {UNKNOWN1: "unknown"})
    monkeypatch.setattr(api_client, "api_get", lambda url: fake_response(
        {"status": "0", "message": "Query Timeout occured", "result": "Query Timeout occured. Please select a smaller result dataset"}))

    response = client.get("/address-kind", params={"address": CENTRAL, "verify": "true"})

    assert response.status_code == 200
    body = response.json()
    assert body["counts"] == {"wallet": 0, "contract": 0, "unknown": 1}
    assert any(d["code"] == "upstream_error" for d in body["decisions"])
    assert stored_kind(db, UNKNOWN1) == ("unknown", "local")
