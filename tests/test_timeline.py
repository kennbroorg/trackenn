"""odd/tasks/backend-backlog-c.md, T18 S16 (R4): GET /cases/{name}/timeline, a read-only
event timeline over stored data for an investigation case (TL1-TL8)."""
import json
import sqlite3
from contextlib import closing

import pandas as pd
import pytest
from fastapi.testclient import TestClient

import app as app_module

ATTACKER = "0xa1111111111111111111111111111111111111aa"
VICTIM = "0xb2222222222222222222222222222222222222bb"
OTHER_CASE_ADDR = "0xc3333333333333333333333333333333333333cc"
MIXER = "0xd4444444444444444444444444444444444444dd"
SANCTIONED = "0xe5555555555555555555555555555555555555ee"
LENDER = "0xf6666666666666666666666666666666666666ff"
CONTRACT_CREATED = "0x0777777777777777777777777777777777777770"
TOKEN = "0x1888888888888888888888888888888888888881"
TOKEN2 = "0x2999999999999999999999999999999999999992"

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


def tx(path, h, frm, to, value=0, ts=1, is_error=0, input_hex="0x", blockchain="eth", contract=""):
    insert(path, "t_transactions", hash=h, **{"from": frm, "to": to}, value=str(value),
           timeStamp=str(ts), isError=str(is_error), input=input_hex, blockChain=blockchain,
           contractAddress=contract)


def internal(path, h, frm, to, value=0, ts=1, is_error=0, blockchain="eth"):
    insert(path, "t_internals", hash=h, **{"from": frm, "to": to}, value=str(value),
           timeStamp=str(ts), isError=str(is_error), blockChain=blockchain)


def transfer(path, h, frm, to, value, contract, symbol="TOK", decimals=18, ts=1, blockchain="eth"):
    insert(path, "t_transfers", hash=h, **{"from": frm, "to": to}, value=str(value),
           contractAddress=contract, tokenSymbol=symbol, tokenDecimal=str(decimals),
           timeStamp=str(ts), blockChain=blockchain)


def label(path, address, name, labels, chain="ethereum"):
    insert(path, "t_labels", blockChain=chain, source="etherscan_label", address=address,
           name=name, labels=json.dumps(labels))


def address_detail(path, address, blockchain="eth"):
    insert(path, "t_address_detail", address=address, blockChain=blockchain)


def post_case(client, name="case-1", addresses=None, transactions=None):
    body = {
        "name": name,
        "addresses": addresses or [{"address": ATTACKER, "role": "attacker"}],
        "transactions": transactions or [],
    }
    response = client.post("/cases", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def mark_downloaded(db, addresses):
    for address in addresses:
        address_detail(db, address)
    # INFO: downloaded is computed from t_address_detail at read time; re-importing is not
    # needed, GET /cases/{name}/timeline reads the case fresh every time


def timeline(client, name, **params):
    response = client.get(f"/cases/{name}/timeline", params=params)
    return response


def events_by_kind(body, kind):
    return [event for event in body["events"] if event["kind"] == kind]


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


# ---- TL1: one synthetic test per kind ----

def test_tl1_creation_event(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xcreate", ATTACKER, "", ts=10)

    body = timeline(client, "case-1").json()

    created = events_by_kind(body, "creation")
    assert len(created) == 1
    assert created[0]["timeStamp"] == 10
    assert created[0]["hash"] == "0xcreate"
    assert created[0]["addresses"][0]["address"] == ATTACKER


def test_tl1_mixer_out_and_mixer_in_events(client, db):
    label(db, MIXER, "Some Mixer", ["ethereum-mixer"])
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xout", ATTACKER, MIXER, value=10**18, ts=20)
    tx(db, "0xin", MIXER, ATTACKER, value=5 * 10**17, ts=30)

    body = timeline(client, "case-1").json()

    out_events = events_by_kind(body, "mixer_out")
    in_events = events_by_kind(body, "mixer_in")
    assert len(out_events) == 1 and out_events[0]["hash"] == "0xout"
    assert len(in_events) == 1 and in_events[0]["hash"] == "0xin"
    assert out_events[0]["amount"] == {"token": "eth", "symbol": "ETH", "amount": "1"}


def test_tl1_sanctioned_event(client, db):
    label(db, SANCTIONED, "Some Sanctioned Entity", ["ofac-sdn"])
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xsanc", ATTACKER, SANCTIONED, value=10**18, ts=40)

    body = timeline(client, "case-1").json()

    sanctioned = events_by_kind(body, "sanctioned")
    assert len(sanctioned) == 1
    assert sanctioned[0]["hash"] == "0xsanc"


def test_tl1_flash_loan_event(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xflash", ATTACKER, LENDER, ts=50)
    transfer(db, "0xflash", LENDER, ATTACKER, 1_000_000, TOKEN, symbol="TKN", decimals=0, ts=50)
    transfer(db, "0xflash", ATTACKER, LENDER, 1_010_000, TOKEN, symbol="TKN", decimals=0, ts=50)

    body = timeline(client, "case-1").json()

    loans = events_by_kind(body, "flash_loan")
    assert len(loans) == 1
    assert loans[0]["hash"] == "0xflash"
    assert loans[0]["amount"]["symbol"] == "TKN"


def test_tl1_message_event(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    text = "Please return the funds, we can work this out."
    tx(db, "0xmsg", OTHER_CASE_ADDR, ATTACKER, input_hex="0x" + text.encode("utf-8").hex(), ts=60)

    body = timeline(client, "case-1").json()

    messages = events_by_kind(body, "message")
    assert len(messages) == 1
    assert messages[0]["summary"] == text


def test_tl1_case_transfer_event(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    tx(db, "0xct", ATTACKER, VICTIM, value=10**18, ts=70)

    body = timeline(client, "case-1").json()

    transfers = events_by_kind(body, "case_transfer")
    assert len(transfers) == 1
    assert transfers[0]["hashes"] == ["0xct"]
    assert transfers[0]["count"] == 1
    assert transfers[0]["amount"] == {"token": "eth", "symbol": "ETH", "amount": "1"}


def test_tl1_key_event(client, db):
    key_hash = "0x" + "a" * 64
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}],
             transactions=[{"hash": key_hash, "event": "The key moment"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, key_hash, ATTACKER, OTHER_CASE_ADDR, value=10**18, ts=80)

    body = timeline(client, "case-1").json()

    keys = events_by_kind(body, "key")
    assert len(keys) == 1
    assert keys[0]["summary"] == "The key moment"
    assert "key" in keys[0]["source"]


# ---- TL2: a key tx that is also a derived event appears once with both sources ----

def test_tl2_key_tx_that_is_also_a_mixer_event_merges_sources(client, db):
    label(db, MIXER, "Some Mixer", ["ethereum-mixer"])
    key_hash = "0x" + "b" * 64
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}],
             transactions=[{"hash": key_hash, "event": "Deposit to the mixer"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, key_hash, ATTACKER, MIXER, value=10**18, ts=90)

    body = timeline(client, "case-1").json()

    matching = [event for event in body["events"] if event["hash"] == key_hash]
    assert len(matching) == 1
    event = matching[0]
    assert event["kind"] == "mixer_out"
    assert set(event["source"]) == {"derived", "key"}


# ---- TL3: consecutive case_transfer events of the same pair/token merge ----

def test_tl3_consecutive_same_pair_token_transfers_merge(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    tx(db, "0xa", ATTACKER, VICTIM, value=10**18, ts=1)
    tx(db, "0xb", ATTACKER, VICTIM, value=2 * 10**18, ts=2)
    tx(db, "0xc", ATTACKER, VICTIM, value=3 * 10**18, ts=3)

    body = timeline(client, "case-1").json()

    transfers = events_by_kind(body, "case_transfer")
    assert len(transfers) == 1
    merged = transfers[0]
    assert merged["count"] == 3
    assert merged["hashes"] == ["0xa", "0xb", "0xc"]
    assert merged["amount"]["amount"] == "6"


def test_tl3_different_token_breaks_the_merge(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    transfer(db, "0xa", ATTACKER, VICTIM, 1000, TOKEN, symbol="AAA", decimals=0, ts=1)
    transfer(db, "0xb", ATTACKER, VICTIM, 2000, TOKEN2, symbol="BBB", decimals=0, ts=2)
    transfer(db, "0xc", ATTACKER, VICTIM, 3000, TOKEN, symbol="AAA", decimals=0, ts=3)

    body = timeline(client, "case-1").json()

    transfers = events_by_kind(body, "case_transfer")
    assert len(transfers) == 3
    assert [t["count"] for t in transfers] == [1, 1, 1]


def test_tl3_other_event_in_between_breaks_the_merge(client, db):
    label(db, MIXER, "Some Mixer", ["ethereum-mixer"])
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    tx(db, "0xa", ATTACKER, VICTIM, value=10**18, ts=1)
    tx(db, "0xmix", ATTACKER, MIXER, value=10**18, ts=2)
    tx(db, "0xb", ATTACKER, VICTIM, value=10**18, ts=3)

    body = timeline(client, "case-1").json()

    transfers = events_by_kind(body, "case_transfer")
    assert len(transfers) == 2
    assert [t["count"] for t in transfers] == [1, 1]


# ---- TL4: key tx without stored data ----

def test_tl4_key_tx_without_stored_data_is_null_timestamp_and_unstored(client, db):
    key_hash = "0x" + "c" * 64
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}],
             transactions=[{"hash": key_hash, "event": "Never downloaded"}])
    mark_downloaded(db, [ATTACKER])

    body = timeline(client, "case-1").json()

    keys = events_by_kind(body, "key")
    assert len(keys) == 1
    assert keys[0]["timeStamp"] is None
    assert keys[0]["summary"] == "Never downloaded"
    unstored = [d for d in body["decisions"] if d["code"] == "key_tx_unstored"]
    assert len(unstored) == 1
    assert unstored[0]["scope"] == key_hash


# ---- TL5: undownloaded case addresses -> timeline_partial ----

def test_tl5_undownloaded_addresses_leave_timeline_partial(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER])  # VICTIM never downloaded

    body = timeline(client, "case-1").json()

    partial = [d for d in body["decisions"] if d["code"] == "timeline_partial"]
    assert len(partial) == 1
    assert partial[0]["details"] == {"addresses": [VICTIM]}


def test_tl5_every_address_downloaded_has_no_partial_decision(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])

    body = timeline(client, "case-1").json()

    assert "timeline_partial" not in [d["code"] for d in body["decisions"]]


# ---- TL6: 404, 503, kinds filter, pagination ----

def test_tl6_unknown_case_is_404(client):
    response = timeline(client, "no-such-case")
    assert response.status_code == 404
    assert response.json()["detail"] == "Case not found"


def test_tl6_unreadable_database_is_503(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("DROP TABLE t_transactions")
        conn.execute("CREATE TABLE t_transactions (bad_schema integer)")
        conn.commit()

    response = timeline(client, "case-1")

    assert response.status_code == 503


def test_tl6_fresh_db_answers_200_with_timeline_partial_and_no_events(client, tmp_path):
    fresh = tmp_path / "fresh.db"
    client.app.state.config = {**client.app.state.config, "dbname": str(fresh)}
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])

    response = timeline(client, "case-1")

    assert response.status_code == 200
    body = response.json()
    assert body["events"] == []
    partial = [d for d in body["decisions"] if d["code"] == "timeline_partial"]
    assert len(partial) == 1
    assert partial[0]["details"] == {"addresses": [ATTACKER]}


def test_tl6_kinds_filter_returns_only_requested_kinds(client, db):
    label(db, MIXER, "Some Mixer", ["ethereum-mixer"])
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    tx(db, "0xa", ATTACKER, VICTIM, value=10**18, ts=1)
    tx(db, "0xmix", ATTACKER, MIXER, value=10**18, ts=2)

    body = timeline(client, "case-1", kinds="mixer_out").json()

    assert {event["kind"] for event in body["events"]} == {"mixer_out"}


def test_tl6_invalid_kind_is_400_listing_valid_kinds(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])

    response = timeline(client, "case-1", kinds="not_a_kind")

    assert response.status_code == 400
    detail = response.json()["detail"]
    assert "not_a_kind" in detail
    for kind in ("creation", "mixer_in", "mixer_out", "sanctioned", "flash_loan", "message",
                 "case_transfer", "key"):
        assert kind in detail


def test_tl6_pagination_envelope_and_plain_list(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    for i in range(5):
        tx(db, f"0xcreate{i}", ATTACKER, "", ts=i + 1)

    plain = timeline(client, "case-1").json()
    assert isinstance(plain, dict) and "events" in plain and "total" not in plain

    paginated = timeline(client, "case-1", limit=2, offset=1).json()
    assert paginated["total"] == 5
    assert paginated["limit"] == 2
    assert paginated["offset"] == 1
    assert len(paginated["items"]) == 2


def test_tl6_missing_kinds_param_means_no_filter(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xcreate", ATTACKER, "", ts=1)

    body = timeline(client, "case-1").json()
    assert len(body["events"]) == 1


# ---- TL7: no writes to investigation tables, idempotent decisions ----

def test_tl7_no_writes_to_investigation_tables_and_idempotent(client, db):
    label(db, MIXER, "Some Mixer", ["ethereum-mixer"])
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xmix", ATTACKER, MIXER, value=10**18, ts=1)

    before = table_counts(db)
    first = timeline(client, "case-1").json()
    stored_after_first = stored_decisions(db)
    second = timeline(client, "case-1").json()

    assert first == second
    assert table_counts(db) == before
    assert stored_decisions(db) == stored_after_first


def test_tl7_key_tx_unstored_decision_is_idempotent(client, db):
    key_hash = "0x" + "d" * 64
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}],
             transactions=[{"hash": key_hash, "event": "Missing"}])
    mark_downloaded(db, [ATTACKER])

    timeline(client, "case-1")
    stored = stored_decisions(db)
    timeline(client, "case-1")

    assert stored_decisions(db) == stored
    assert len([d for d in stored if d[0] == "key_tx_unstored"]) == 1


def test_tl7_timeline_partial_decision_is_idempotent(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER])  # VICTIM never downloaded

    timeline(client, "case-1")
    stored = stored_decisions(db)
    timeline(client, "case-1")

    assert stored_decisions(db) == stored
    assert len([d for d in stored if d[0] == "timeline_partial"]) == 1


# ---- review-89b56c4cdf6a591b: missing-coverage follow-ups ----

@pytest.mark.parametrize("params", [
    {"limit": "0"},
    {"limit": "abc"},
    {"offset": "-1"},
])
def test_invalid_limit_or_offset_is_400(client, db, params):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])

    response = timeline(client, "case-1", **params)

    assert response.status_code == 400
    assert "detail" in response.json()


def test_iserror_rows_are_skipped(client, db):
    label(db, MIXER, "Some Mixer", ["ethereum-mixer"])
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    tx(db, "0xfailed_ct", ATTACKER, VICTIM, value=10**18, ts=1, is_error=1)
    tx(db, "0xfailed_mix", ATTACKER, MIXER, value=10**18, ts=1, is_error=1)

    body = timeline(client, "case-1").json()

    assert events_by_kind(body, "case_transfer") == []
    assert events_by_kind(body, "mixer_out") == []


# ---- TL9: message events grouped by (sender, recipient, text) ----

def test_tl9_repeated_text_from_one_sender_groups_into_one_event(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    text = "Please return the funds, we can work this out."
    input_hex = "0x" + text.encode("utf-8").hex()
    tx(db, "0xmsg1", OTHER_CASE_ADDR, ATTACKER, input_hex=input_hex, ts=10)
    tx(db, "0xmsg2", OTHER_CASE_ADDR, ATTACKER, input_hex=input_hex, ts=20)

    body = timeline(client, "case-1").json()

    messages = events_by_kind(body, "message")
    assert len(messages) == 1
    assert messages[0]["count"] == 2
    assert messages[0]["hashes"] == ["0xmsg1", "0xmsg2"]
    assert messages[0]["timeStamp"] == 10
    assert messages[0]["summary"] == text


def test_tl9_same_text_from_two_senders_gives_two_events(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    text = "Please return the funds, we can work this out."
    input_hex = "0x" + text.encode("utf-8").hex()
    tx(db, "0xmsg1", OTHER_CASE_ADDR, ATTACKER, input_hex=input_hex, ts=10)
    tx(db, "0xmsg2", VICTIM, ATTACKER, input_hex=input_hex, ts=20)

    body = timeline(client, "case-1").json()

    messages = events_by_kind(body, "message")
    assert len(messages) == 2


def test_tl9_key_tx_message_stays_out_of_the_group(client, db):
    key_hash = "0x" + "e" * 64
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}],
             transactions=[{"hash": key_hash, "event": "The key message"}])
    mark_downloaded(db, [ATTACKER])
    text = "Please return the funds, we can work this out."
    input_hex = "0x" + text.encode("utf-8").hex()
    tx(db, key_hash, OTHER_CASE_ADDR, ATTACKER, input_hex=input_hex, ts=10)
    tx(db, "0xmsg2", OTHER_CASE_ADDR, ATTACKER, input_hex=input_hex, ts=20)

    body = timeline(client, "case-1").json()

    messages = events_by_kind(body, "message")
    assert len(messages) == 2
    key_message = [event for event in messages if event["hash"] == key_hash]
    assert len(key_message) == 1
    assert "key" in key_message[0]["source"]
    grouped = [event for event in messages if event["hash"] != key_hash]
    assert len(grouped) == 1
    assert grouped[0]["hashes"] == ["0xmsg2"]


# ---- review-89b56c4cdf6a591b R3-001: flash_loan with no stored tx timestamp ----

def test_r3_001_flash_loan_with_unknown_timestamp_is_null_not_zero(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    # INFO: borrow/repay legs stored in t_transfers only, no owning t_transactions/t_internals
    # row carries this hash's timeStamp
    transfer(db, "0xflash", LENDER, ATTACKER, 1_000_000, TOKEN, symbol="TKN", decimals=0, ts=0)
    transfer(db, "0xflash", ATTACKER, LENDER, 1_010_000, TOKEN, symbol="TKN", decimals=0, ts=0)
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE t_transfers SET timeStamp = 'unknown' WHERE hash = '0xflash'")
        conn.commit()

    body = timeline(client, "case-1").json()

    loans = events_by_kind(body, "flash_loan")
    assert len(loans) == 1
    assert loans[0]["timeStamp"] is None
    assert body["events"][-1]["hash"] == "0xflash"


# ---- review-89b56c4cdf6a591b R3-002: unreadable value/timeStamp leaves value_unreadable ----

def test_r3_002_unreadable_value_leaves_value_unreadable_decision(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    tx(db, "0xct", ATTACKER, VICTIM, value=10**18, ts=1)
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE t_transactions SET value = 'abc' WHERE hash = '0xct'")
        conn.commit()

    body = timeline(client, "case-1").json()

    unreadable = [d for d in body["decisions"] if d["code"] == "value_unreadable"]
    assert len(unreadable) == 1
    assert unreadable[0]["details"]["fields"] == ["value"]
    assert unreadable[0]["details"]["hashes"] == ["0xct"]


def test_r3_002_unreadable_timestamp_sorts_at_the_end_not_as_zero(client, db):
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"}])
    mark_downloaded(db, [ATTACKER])
    tx(db, "0xa", ATTACKER, "", ts=50)
    tx(db, "0xb", ATTACKER, "", ts=10)
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE t_transactions SET timeStamp = 'abc' WHERE hash = '0xa'")
        conn.commit()

    body = timeline(client, "case-1").json()

    created = events_by_kind(body, "creation")
    assert len(created) == 2
    assert created[-1]["timeStamp"] is None
    assert created[-1]["hash"] == "0xa"
    unreadable = [d for d in body["decisions"] if d["code"] == "value_unreadable"]
    assert len(unreadable) == 1
    assert unreadable[0]["details"]["fields"] == ["timeStamp"]


# ---- review-89b56c4cdf6a591b R2: labels loaded once per network, kept per network ----

def test_r2_label_on_one_network_does_not_leak_to_a_different_network_key_tx(client, db):
    # INFO: same counterparty address string labelled sanctioned only on the binance label
    # source; its eth key tx does not involve a labelled address (no derived risk event, so it
    # goes through the standalone key-event path) and must not show the bsc-only label
    counterparty = "0x7000000000000000000000000000000000000f1"
    label(db, counterparty, "BSC Entity", ["ofac-sdn"], chain="binance")
    key_hash_eth = "0x" + "1" * 64
    post_case(client, addresses=[{"address": ATTACKER, "role": "attacker"},
                                 {"address": VICTIM, "role": "victim", "network": "bsc"}],
             transactions=[{"hash": key_hash_eth, "event": "eth key", "network": "eth"}])
    mark_downloaded(db, [ATTACKER, VICTIM])
    address_detail(db, VICTIM, blockchain="bsc")
    tx(db, key_hash_eth, ATTACKER, counterparty, value=10**18, ts=1, blockchain="eth")

    body = timeline(client, "case-1").json()

    eth_key = [e for e in body["events"] if e["hash"] == key_hash_eth][0]
    assert eth_key["kind"] == "key"
    assert eth_key["addresses"][1]["label"] is None


# ---- misc: DB without case tables answers 404 (R1 behaviour kept) ----

def test_db_without_case_tables_answers_404(client):
    response = timeline(client, "whatever-case")
    assert response.status_code == 404
