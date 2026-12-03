"""odd/tasks/backend-backlog-c.md, T26 S19 (R6): GET /cases/{name}/links and the timeline
case_link event, read-only links between loaded cases over stored data (CL1-CL6).
Also T27 S20: review follow-ups (public timeline helpers, value_unreadable, case_link
precedence, bsc/multi-case/self-transfer link tests)."""
import sqlite3
from contextlib import closing

import pytest
from fastapi.testclient import TestClient

import app as app_module
from core import timeline as timeline_module
from tests.test_timeline import (
    CONFIG, internal, label, mark_downloaded, stored_decisions, table_counts,
    timeline, transfer, tx,
)

A1 = "0xa1111111111111111111111111111111111111aa"
A2 = "0xa2222222222222222222222222222222222222aa"
B1 = "0xb1111111111111111111111111111111111111bb"
SHARED = "0xc3333333333333333333333333333333333333cc"
OUTSIDER = "0xd4444444444444444444444444444444444444dd"
TOKEN = "0x1888888888888888888888888888888888888881"


@pytest.fixture
def client(db):
    app_module.app.state.config = {**CONFIG, "dbname": str(db)}
    with TestClient(app_module.app) as test_client:
        yield test_client


def post(client, name, addresses, transactions=None):
    response = client.post("/cases", json={
        "name": name, "addresses": addresses, "transactions": transactions or []})
    assert response.status_code == 201, response.text


def links(client, name):
    return client.get(f"/cases/{name}/links")


def two_cases(client):
    post(client, "case-a", [{"address": A1, "role": "attacker", "label": "A one"},
                            {"address": A2, "role": "intermediary"}])
    post(client, "case-b", [{"address": B1, "role": "attacker", "label": "B one"}])


# ---- CL1: same address loaded in two cases ----

def test_cl1_shared_address_is_reported_on_both_cases(client, db):
    post(client, "case-a", [{"address": SHARED, "role": "attacker", "label": "in A"}])
    post(client, "case-b", [{"address": SHARED, "role": "mixer", "label": "in B"}])
    mark_downloaded(db, [SHARED])

    body_a = links(client, "case-a").json()
    body_b = links(client, "case-b").json()

    assert body_a["shared_addresses"] == [{
        "address": SHARED, "network": "eth", "role": "attacker", "label": "in A",
        "other_case": "case-b", "other_role": "mixer", "other_label": "in B"}]
    assert body_b["shared_addresses"][0]["other_case"] == "case-a"
    assert body_a["counterparties"] == []


def test_cl1_same_address_on_another_network_is_not_shared(client, db):
    post(client, "case-a", [{"address": SHARED, "role": "attacker"}])
    post(client, "case-b", [{"address": SHARED, "role": "attacker", "network": "bsc"}])

    assert links(client, "case-a").json()["shared_addresses"] == []


# ---- CL2: stored movement between addresses of two cases ----

def test_cl2_movement_between_cases_is_a_counterparty_link_on_both_sides(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xh1", A1, B1, value=100 * 10**18, ts=10)
    internal(db, "0xh2", A1, B1, value=10**18, ts=20)
    transfer(db, "0xh3", B1, A1, 5 * 10**6, TOKEN, symbol="USDC", decimals=6, ts=30)

    body_a = links(client, "case-a").json()
    body_b = links(client, "case-b").json()

    assert body_a["counterparties"] == [
        {"address": A1, "network": "eth", "role": "attacker", "label": "A one",
         "other_case": "case-b", "other_address": B1, "other_role": "attacker",
         "other_label": "B one", "direction": "in", "count": 1, "hashes": ["0xh3"],
         "tokens": {"USDC": "5"}},
        {"address": A1, "network": "eth", "role": "attacker", "label": "A one",
         "other_case": "case-b", "other_address": B1, "other_role": "attacker",
         "other_label": "B one", "direction": "out", "count": 2, "hashes": ["0xh1", "0xh2"],
         "tokens": {"ETH": "101"}},
    ]
    directions = sorted(link["direction"] for link in body_b["counterparties"])
    assert directions == ["in", "out"]
    assert all(link["other_case"] == "case-a" for link in body_b["counterparties"])


def test_cl2_failed_native_movement_is_not_a_link(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xfail", A1, B1, value=10**18, is_error=1)

    assert links(client, "case-a").json()["counterparties"] == []


# ---- CL3: movements inside one case or to outsiders are never links ----

def test_cl3_movement_inside_one_case_or_to_outsider_is_not_a_link(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xin", A1, A2, value=10**18)
    tx(db, "0xout", A1, OUTSIDER, value=10**18)

    body = links(client, "case-a").json()

    assert body["counterparties"] == []
    assert body["shared_addresses"] == []
    assert body["decisions"] == []


# ---- CL4: links_partial ----

def test_cl4_undownloaded_addresses_leave_links_partial(client, db):
    two_cases(client)
    mark_downloaded(db, [A1])

    body = links(client, "case-a").json()

    partial = [d for d in body["decisions"] if d["code"] == "links_partial"]
    assert len(partial) == 1
    assert partial[0]["details"] == {"addresses": [A2]}


# ---- CL5: errors, no writes except decisions, idempotent ----

def test_cl5_fresh_db_answers_200_with_empty_links_and_links_partial(client, tmp_path):
    fresh = tmp_path / "fresh.db"
    client.app.state.config = {**client.app.state.config, "dbname": str(fresh)}
    two_cases(client)

    response = links(client, "case-a")

    assert response.status_code == 200
    body = response.json()
    assert body["shared_addresses"] == []
    assert body["counterparties"] == []
    partial = [d for d in body["decisions"] if d["code"] == "links_partial"]
    assert len(partial) == 1
    assert partial[0]["details"] == {"addresses": [A1, A2]}


def test_cl5_unknown_case_is_404(client, db):
    response = links(client, "nope")
    assert response.status_code == 404
    assert response.json()["detail"] == "Case not found"


def test_cl5_unreadable_db_is_503(client, db, tmp_path):
    bad = tmp_path / "bad.db"
    bad.write_bytes(b"not a sqlite database" * 100)
    client.app.state.config = {**client.app.state.config, "dbname": str(bad)}
    response = links(client, "case-a")
    assert response.status_code == 503


def test_cl5_no_writes_except_decisions_and_idempotent(client, db):
    two_cases(client)
    mark_downloaded(db, [A1])
    tx(db, "0xh1", A1, B1, value=10**18)
    before = table_counts(db)

    first = links(client, "case-a").json()
    second = links(client, "case-a").json()

    assert first == second
    assert table_counts(db) == before
    assert [row[0] for row in stored_decisions(db)] == ["links_partial"]


# ---- CL6: timeline case_link event ----

def test_cl6_timeline_case_link_event_with_linked_cases(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xh1", A1, B1, value=100 * 10**18, ts=10)

    body = timeline(client, "case-a").json()

    events = [e for e in body["events"] if e["kind"] == "case_link"]
    assert len(events) == 1
    event = events[0]
    assert event["hash"] == "0xh1"
    assert event["linked_cases"] == [
        {"case": "case-b", "address": B1, "role": "attacker", "label": "B one"}]
    assert event["amount"] == {"token": "eth", "symbol": "ETH", "amount": "100"}
    assert event["summary"] == f"Sent 100 ETH to {B1}, an address of case case-b"
    assert "risk" not in event


def test_cl6_sanctioned_counterparty_of_another_case_keeps_its_risk(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    label(db, B1, "Some Sanctioned Entity", ["ofac-sdn"])
    tx(db, "0xh1", B1, A1, value=10**18, ts=10)

    body = timeline(client, "case-a").json()

    assert [e["kind"] for e in body["events"]] == ["case_link"]
    assert body["events"][0]["risk"] == ["sanctioned"]
    assert body["events"][0]["summary"].startswith("Received 1 ETH from")


def test_cl6_kinds_filter_accepts_case_link_and_old_events_unchanged(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xh1", A1, B1, value=10**18, ts=10)
    tx(db, "0xin", A1, A2, value=10**18, ts=20)

    body = timeline(client, "case-a", kinds="case_link").json()
    assert [e["kind"] for e in body["events"]] == ["case_link"]

    all_events = timeline(client, "case-a").json()["events"]
    transfer_event = [e for e in all_events if e["kind"] == "case_transfer"][0]
    assert "linked_cases" not in transfer_event


def test_cl6_single_case_timeline_has_no_case_link(client, db):
    post(client, "case-a", [{"address": A1, "role": "attacker"}])
    mark_downloaded(db, [A1])
    tx(db, "0xout", A1, OUTSIDER, value=10**18)

    assert timeline(client, "case-a").json()["events"] == []


# ---- S20 follow-ups (odd/tasks/backend-backlog-c.md, T27) ----

# (a) core/timeline.py helpers used by core/case_links.py are public names.

def test_s20a_timeline_exposes_public_helper_names():
    assert hasattr(timeline_module, "read_network")
    assert hasattr(timeline_module, "sides")
    assert hasattr(timeline_module, "movement_amount")
    assert hasattr(timeline_module, "timestamp_or_none")
    assert not hasattr(timeline_module, "_read_network")
    assert not hasattr(timeline_module, "_sides")
    assert not hasattr(timeline_module, "_movement_amount")
    assert not hasattr(timeline_module, "_timestamp")


def test_s20a_case_links_uses_the_public_helpers_not_private_ones(client, db):
    # INFO: behaviour-level guard for the rename: links still work end to end once the private
    # names are gone, which only holds if core/case_links.py calls the public ones.
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xh1", A1, B1, value=100 * 10**18, ts=10)

    body = links(client, "case-a").json()

    assert body["counterparties"][0]["hashes"] == ["0xh1"]


# (b) value_unreadable in /links, same shape/helper as /balances, /risk-flows, timeline.

def test_s20b_unreadable_value_leaves_value_unreadable_decision_and_counts_as_zero(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xh1", A1, B1, value=10**18, ts=10)
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE t_transactions SET value = 'abc' WHERE hash = '0xh1'")
        conn.commit()

    body = links(client, "case-a").json()

    unreadable = [d for d in body["decisions"] if d["code"] == "value_unreadable"]
    assert len(unreadable) == 1
    assert unreadable[0]["details"]["fields"] == ["value"]
    assert unreadable[0]["details"]["hashes"] == ["0xh1"]
    assert body["counterparties"][0]["tokens"] == {"ETH": "0"}


def test_s20b_unreadable_token_decimal_scopes_to_the_token_contract(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    transfer(db, "0xh2", A1, B1, 5 * 10**6, TOKEN, symbol="USDC", decimals=6, ts=10)
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("UPDATE t_transfers SET tokenDecimal = 'abc' WHERE hash = '0xh2'")
        conn.commit()

    body = links(client, "case-a").json()

    unreadable = [d for d in body["decisions"] if d["code"] == "value_unreadable"]
    assert len(unreadable) == 1
    assert unreadable[0]["scope"] == TOKEN
    assert unreadable[0]["details"]["fields"] == ["tokenDecimal"]


# (c) case_link precedence: mixer counterparty of another case in/out -> risk ["mixer"],
# no mixer_in/mixer_out event; outbound sanctioned -> risk ["sanctioned"].

def test_s20c_case_link_to_a_mixer_counterparty_keeps_mixer_risk_inbound(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    label(db, B1, "Some Mixer", ["ethereum-mixer"])
    tx(db, "0xin", B1, A1, value=10**18, ts=10)

    body = timeline(client, "case-a").json()

    assert [e["kind"] for e in body["events"]] == ["case_link"]
    assert body["events"][0]["risk"] == ["mixer"]


def test_s20c_case_link_to_a_mixer_counterparty_keeps_mixer_risk_outbound(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    label(db, B1, "Some Mixer", ["ethereum-mixer"])
    tx(db, "0xout", A1, B1, value=10**18, ts=10)

    body = timeline(client, "case-a").json()

    assert [e["kind"] for e in body["events"]] == ["case_link"]
    assert body["events"][0]["risk"] == ["mixer"]


def test_s20c_case_link_to_a_sanctioned_counterparty_keeps_sanctioned_risk_outbound(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    label(db, B1, "Some Sanctioned Entity", ["ofac-sdn"])
    tx(db, "0xout", A1, B1, value=10**18, ts=10)

    body = timeline(client, "case-a").json()

    assert [e["kind"] for e in body["events"]] == ["case_link"]
    assert body["events"][0]["risk"] == ["sanctioned"]


# (d) more links tests: bsc network, counterparty loaded in two other cases, self-transfer.

def test_s20d_bsc_counterparty_link_is_reported_with_network_bsc(client, db):
    post(client, "case-a", [{"address": A1, "role": "attacker", "network": "bsc"}])
    post(client, "case-b", [{"address": B1, "role": "attacker", "network": "bsc"}])
    mark_downloaded(db, [A1, B1])
    tx(db, "0xh1", A1, B1, value=10**18, ts=10, blockchain="bsc")

    body = links(client, "case-a").json()

    assert len(body["counterparties"]) == 1
    assert body["counterparties"][0]["network"] == "bsc"


def test_s20d_counterparty_loaded_in_two_other_cases_gives_one_link_per_case(client, db):
    post(client, "case-a", [{"address": A1, "role": "attacker"}])
    post(client, "case-b", [{"address": B1, "role": "attacker"}])
    post(client, "case-c", [{"address": B1, "role": "mixer"}])
    mark_downloaded(db, [A1, B1])
    tx(db, "0xh1", A1, B1, value=10**18, ts=10)

    body = links(client, "case-a").json()

    other_cases = sorted(link["other_case"] for link in body["counterparties"])
    assert other_cases == ["case-b", "case-c"]


def test_s20d_self_transfer_of_a_case_address_is_never_a_link(client, db):
    two_cases(client)
    mark_downloaded(db, [A1, A2, B1])
    tx(db, "0xself", A1, A1, value=10**18, ts=10)

    body = links(client, "case-a").json()

    assert body["counterparties"] == []
    assert body["shared_addresses"] == []
