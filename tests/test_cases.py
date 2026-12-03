"""odd/tasks/backend-backlog-c.md, T17 S15 (R1 minimal): POST/GET /cases, a manual seed of
addresses and transactions for later functionality. No explorer call."""
import sqlite3
from contextlib import closing
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

import app as app_module
from core import cases

ROOT = Path(__file__).resolve().parent.parent
EULER_YAML = ROOT / "examples" / "cases" / "euler.yaml"

EXPLOITER1 = "0xb2698c2d99ad2c302a95a8db26b08d17a77cedd4"
EXPLOITER2 = "0xb66cd966670d962c227b3eaba30a872dbfb995db"
MEV_BOT = "0x5f259d0b76665c337c6104145894f4d1d2758b8c"
EXPLOITER3 = "0xc66dfa84bc1b93df194bd964a41282da65d73c9a"
ORCHESTRATOR = "0x036cec1a199234fc02f72d29e596a09440825f1c"
ATTACK_CONTRACT = "0x583c21631c48d442b5c0e605d624f54a0b366c72"

C310_HASH = "0xc310a0affe2169d1f6feec1c63dbc7f7c62a887fa48795d327d4d2da2d6b111d"
B030_HASH = "0xb0308ee113c541e7c6f4623e833417524d68fd6267d23f43d9041f583c14343f"

CONFIG = {"ethscan": "K", "bscscan": "K2", "level": "INFO"}


@pytest.fixture
def client(db):
    app_module.app.state.config = {**CONFIG, "dbname": str(db)}
    with TestClient(app_module.app) as test_client:
        yield test_client


def minimal_body(name="case-1"):
    return {
        "name": name,
        "addresses": [
            {"address": "0x" + "1" * 40, "role": "victim"},
        ],
        "transactions": [
            {"hash": "0x" + "a" * 64, "event": "seen"},
        ],
    }


def insert(path, table, **values):
    with closing(sqlite3.connect(path)) as conn:
        columns = [row[0] for row in conn.execute(f"SELECT name FROM pragma_table_info('{table}')")]
        row = {column: values.get(column, 0) for column in columns}
        row["blockChain"] = values.get("blockChain", "eth")
        pd.DataFrame([row]).to_sql(table, conn, if_exists="append", index=False)
        conn.commit()


def address_detail(path, address, blockchain="eth"):
    insert(path, "t_address_detail", address=address, blockChain=blockchain)


def tx(path, h, frm="0x0", to="0x0", table="t_transactions", blockchain="eth"):
    insert(path, table, hash=h, **{"from": frm, "to": to}, blockChain=blockchain)


def case_table_counts(path):
    with closing(sqlite3.connect(path)) as conn:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='t_cases'").fetchone()
        if not exists:
            return {"t_cases": 0, "t_case_addresses": 0, "t_case_transactions": 0}
        return {
            table: conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("t_cases", "t_case_addresses", "t_case_transactions")
        }


# ---- C1: importing euler.yaml shows the 6 addresses with roles and labels ----

def test_c1_import_euler_yaml_file(client):
    response = client.post(
        "/cases", content=EULER_YAML.read_bytes(),
        headers={"Content-Type": "application/yaml"})

    assert response.status_code == 201
    body = response.json()
    assert body["name"] == "euler-finance-2023"

    detail = client.get("/cases/euler-finance-2023").json()
    roles = {a["address"]: (a["role"], a["label"]) for a in detail["addresses"]}
    assert roles[EXPLOITER1] == ("attacker", "Exploiter 1")
    assert roles[EXPLOITER2] == ("attacker", "Exploiter 2")
    assert roles[MEV_BOT] == ("attacker", "MEV bot")
    assert roles[EXPLOITER3] == ("intermediary", "Exploiter 3")
    assert roles[ORCHESTRATOR][0] == "contract"
    assert roles[ATTACK_CONTRACT][0] == "contract"
    assert len(detail["addresses"]) == 6
    assert len(detail["transactions"]) == 4


# ---- C2: downloaded flag from t_address_detail, stored flag from tx tables ----

def test_c2_downloaded_and_stored_flags(client, db):
    address_detail(db, EXPLOITER1)
    tx(db, C310_HASH, table="t_transactions")

    client.post("/cases", content=EULER_YAML.read_bytes(),
                headers={"Content-Type": "application/yaml"})

    detail = client.get("/cases/euler-finance-2023").json()
    downloaded = {a["address"]: a["downloaded"] for a in detail["addresses"]}
    assert downloaded[EXPLOITER1] is True
    assert downloaded[EXPLOITER2] is False
    assert downloaded[MEV_BOT] is False

    stored = {t["hash"]: t["stored"] for t in detail["transactions"]}
    assert stored[C310_HASH] is True
    assert stored[B030_HASH] is False

    listing = client.get("/cases").json()
    entry = next(c for c in listing if c["name"] == "euler-finance-2023")
    assert entry["downloaded"] == 1
    assert entry["addresses"] == 6
    assert entry["transactions"] == 4


# ---- C3: one test per validation error, each 400 + exact message + unchanged counts ----

def assert_rejected(client, db, body, expected_message):
    before = case_table_counts(db)
    response = client.post("/cases", json=body)
    assert response.status_code == 400
    assert response.json()["detail"] == expected_message
    assert case_table_counts(db) == before


def assert_body_rejected(client, db, raw, expected_message, content_type):
    before = case_table_counts(db)
    response = client.post("/cases", content=raw, headers={"Content-Type": content_type})
    assert response.status_code == 400
    assert response.json()["detail"] == expected_message
    assert case_table_counts(db) == before


def test_c3_empty_name(client, db):
    body = minimal_body(name="")
    assert_rejected(client, db, body, "Case name is required")


def test_c3_missing_name(client, db):
    body = minimal_body()
    del body["name"]
    assert_rejected(client, db, body, "Case name is required")


def test_c3_invalid_address(client, db):
    body = minimal_body()
    body["addresses"][0]["address"] = "0xnothex"
    assert_rejected(client, db, body,
                     "Invalid address at addresses[0]: expected 0x followed by 40 hex characters")


def test_c3_invalid_hash(client, db):
    body = minimal_body()
    body["transactions"][0]["hash"] = "0xnothex"
    assert_rejected(client, db, body,
                     "Invalid hash at transactions[0]: expected 0x followed by 64 hex characters")


def test_c3_invalid_role(client, db):
    body = minimal_body()
    body["addresses"][0]["role"] = "wizard"
    assert_rejected(client, db, body,
                     "Invalid role at addresses[0]: use one of victim, attacker, intermediary, "
                     "mixer, refund, contract, other")


def test_c3_duplicated_address(client, db):
    body = minimal_body()
    body["addresses"].append({"address": body["addresses"][0]["address"], "role": "attacker"})
    assert_rejected(client, db, body, "Duplicated address at addresses[1]")


def test_c3_invalid_network_on_address(client, db):
    body = minimal_body()
    body["addresses"][0]["network"] = "sol"
    assert_rejected(client, db, body, "Invalid network at addresses[0]: use eth or bsc")


def test_c3_invalid_network_on_transaction(client, db):
    body = minimal_body()
    body["transactions"][0]["network"] = "sol"
    assert_rejected(client, db, body, "Invalid network at transactions[0]: use eth or bsc")


def test_c3_malformed_json_body(client, db):
    assert_body_rejected(client, db, b"{not json", "Invalid case body", "application/json")


def test_c3_malformed_yaml_body(client, db):
    assert_body_rejected(client, db, b"not: valid: : yaml: [", "Invalid case body",
                         "application/yaml")


def test_c3_roles_listed_in_error_message(client, db):
    body = minimal_body()
    body["addresses"][0]["role"] = "nope"
    response = client.post("/cases", json=body)
    for role in cases.ROLES:
        assert role in response.json()["detail"]


# ---- C4: existing name -> 409, stored case unchanged ----

def test_c4_duplicate_name_is_409_and_stored_case_unchanged(client, db):
    body = minimal_body()
    first = client.post("/cases", json=body)
    assert first.status_code == 201
    stored_before = client.get("/cases/case-1").json()
    before = case_table_counts(db)

    duplicate = {**minimal_body(), "description": "a different description"}
    response = client.post("/cases", json=duplicate)

    assert response.status_code == 409
    assert response.json()["detail"] == "Case already exists"
    assert case_table_counts(db) == before
    assert client.get("/cases/case-1").json() == stored_before


# ---- C5: JSON and YAML of the same case store the same thing ----

def test_c5_json_and_yaml_store_the_same_case(client, db):
    json_body = minimal_body(name="case-json")
    client.post("/cases", json=json_body)

    yaml_body = minimal_body(name="case-yaml")
    import yaml as pyyaml
    response = client.post("/cases", content=pyyaml.safe_dump(yaml_body),
                            headers={"Content-Type": "application/yaml"})
    assert response.status_code == 201

    json_case = client.get("/cases/case-json").json()
    yaml_case = client.get("/cases/case-yaml").json()
    assert json_case["addresses"] == yaml_case["addresses"]
    assert json_case["transactions"] == yaml_case["transactions"]


# ---- C6: DB without the tables -> GET /cases [] and GET /cases/x 404 ----

def test_c6_db_without_tables_lists_empty_and_detail_404(client, db):
    assert client.get("/cases").json() == []
    response = client.get("/cases/unknown-case")
    assert response.status_code == 404
    assert response.json()["detail"] == "Case not found"


# ---- C7: unreadable DB -> 503 ----

def test_c7_unreadable_database_answers_503_on_every_endpoint(client, db):
    db.write_bytes(b"not a sqlite database at all" * 100)

    post_response = client.post("/cases", json=minimal_body())
    assert post_response.status_code == 503
    assert post_response.json()["detail"] == "Investigation database could not be read"

    list_response = client.get("/cases")
    assert list_response.status_code == 503

    detail_response = client.get("/cases/case-1")
    assert detail_response.status_code == 503


def test_c7_corrupt_db_file_still_503_on_get_case_detail(client, tmp_path):
    fresh = tmp_path / "fresh.db"
    client.app.state.config = {**client.app.state.config, "dbname": str(fresh)}
    assert client.post("/cases", json=minimal_body()).status_code == 201
    fresh.write_bytes(b"not a sqlite database at all" * 100)

    response = client.get("/cases/case-1")

    assert response.status_code == 503
    assert response.json()["detail"] == "Investigation database could not be read"


# ---- C8: a case stored before any download, on a DB with only the case tables ----

def test_c8_fresh_db_get_cases_list_answers_200_not_downloaded(client, tmp_path):
    fresh = tmp_path / "fresh.db"
    client.app.state.config = {**client.app.state.config, "dbname": str(fresh)}
    assert client.post("/cases", json=minimal_body()).status_code == 201

    response = client.get("/cases")

    assert response.status_code == 200
    assert response.json() == [{
        "name": "case-1", "description": None, "addresses": 1, "transactions": 1,
        "downloaded": 0}]


def test_c8_fresh_db_get_case_detail_answers_200_not_downloaded_not_stored(client, tmp_path):
    fresh = tmp_path / "fresh.db"
    client.app.state.config = {**client.app.state.config, "dbname": str(fresh)}
    assert client.post("/cases", json=minimal_body()).status_code == 201

    response = client.get("/cases/case-1")

    assert response.status_code == 200
    body = response.json()
    assert body["addresses"] == [{
        "address": "0x" + "1" * 40, "role": "victim", "label": None, "network": "eth",
        "downloaded": False}]
    assert body["transactions"] == [{
        "hash": "0x" + "a" * 64, "event": "seen", "network": "eth", "stored": False}]


# ---- module-level validation unit tests ----

def test_validate_case_rejects_non_mapping_body():
    with pytest.raises(cases.CaseValidationError, match="Invalid case body"):
        cases.validate_case(["not", "a", "dict"])


def test_validate_case_defaults_network_to_eth():
    body = minimal_body()
    result = cases.validate_case(body)
    assert result["addresses"][0]["network"] == "eth"
    assert result["transactions"][0]["network"] == "eth"


@pytest.mark.parametrize("field, where, value", [
    ("description", None, ["a", "list"]),
    ("source", None, {"a": "dict"}),
    ("label", "addresses[0]", ["x"]),
    ("event", "transactions[0]", {"x": 1}),
])
def test_non_text_optional_field_is_rejected_with_400(client, db, field, where, value):
    # INFO: review-9415de2f512190c0 R3-001: a client input error must never become a 503
    body = minimal_body()
    if where is None:
        body[field] = value
        expected = f"Invalid {field}: expected text"
    elif where.startswith("addresses"):
        body["addresses"][0][field] = value
        expected = f"Invalid {field} at {where}: expected text"
    else:
        body["transactions"][0][field] = value
        expected = f"Invalid {field} at {where}: expected text"
    assert_rejected(client, db, body, expected)


def test_non_text_role_is_rejected_with_400(client, db):
    body = minimal_body()
    body["addresses"][0]["role"] = ["attacker"]
    assert_rejected(client, db, body,
                    "Invalid role at addresses[0]: use one of victim, attacker, intermediary, mixer, refund, contract, other")


def test_unique_name_race_answers_409_not_503(client, db, monkeypatch):
    # INFO: review-9415de2f512190c0 R3-002: the UNIQUE constraint is the real guard against a concurrent insert
    assert client.post("/cases", json=minimal_body("race")).status_code == 201
    monkeypatch.setattr(cases, "_name_exists", lambda connection, name: False)  # the other request won the race
    before = case_table_counts(db)
    response = client.post("/cases", json=minimal_body("race"))
    assert response.status_code == 409
    assert response.json()["detail"] == "Case already exists"
    assert case_table_counts(db) == before
