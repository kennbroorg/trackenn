"""R15 cache, partial results and decision evidence for GET /created-contracts
(odd/tasks/created-contracts-cache.md, T1, S1, S2, S5). Offline: fetch_all_pages is faked."""
import sqlite3
from contextlib import closing

import pytest
from fastapi.testclient import TestClient

import app as app_module
from core import api_client, created_contracts, decisions

CENTRAL = "0xa0000000000000000000000000000000000000aa"
CHAIN_ID = api_client.ETH_CHAIN_ID
KEY = "K"


def create_row(n, frm, contract_address):
    return {"blockNumber": str(100 + n), "timeStamp": str(1_700_000_000 + n), "hash": f"0xi{n}",
            "from": frm, "to": "", "contractAddress": contract_address, "type": "create"}


def wide_tree(width):
    """Level 1: width contracts; each creates one level-2 child; children create nothing."""
    level1 = [{"hash": f"0xc{i}", "timeStamp": str(i), "contractAddress": f"0xp{i:03d}", "type": "create"}
              for i in range(width)]
    table = {f"0xp{i:03d}": [create_row(i, f"0xp{i:03d}", f"0xk{i:03d}")] for i in range(width)}
    return level1, table


class FakeFetch:
    def __init__(self, table, fail_at=None):
        self.table, self.fail_at, self.calls = table, fail_at, []

    def __call__(self, chainid, action, address, key, **kwargs):
        self.calls.append((action, address.lower(), kwargs.get("startblock", 0)))
        if self.fail_at is not None and len(self.calls) == self.fail_at:
            raise Exception("Max rate limit reached")
        return self.table.get(address.lower(), []), True


def walk(db, level1, fetch, refresh=False, max_calls=None):
    budget = created_contracts.CallBudget(max_calls) if max_calls is not None else None
    source = created_contracts.Source(str(db), "eth", CHAIN_ID, KEY, fetch, refresh=refresh, budget=budget)
    return created_contracts.find_created_contracts(CENTRAL, level1, CHAIN_ID, KEY, fetch, source=source)


def codes(result):
    return [d["code"] for d in result["decisions"]]


# ---- S2: failure at call 40 keeps what was found and says so ----

def test_failure_mid_walk_returns_partial_result_marked_incomplete(db):
    level1, table = wide_tree(24)  # 24 level-1 + 24 level-2 = 48 contracts, ~48 expansions
    fetch = FakeFetch(table, fail_at=40)

    result = walk(db, level1, fetch)

    assert result["incomplete"] is True
    found = {c["address"] for c in result["contracts"]}
    assert {f"0xp{i:03d}" for i in range(24)} <= found  # level 1 never lost
    assert len(found) > 24  # children expanded before the failure kept
    assert result["pending"], "addresses left unexpanded must be listed"
    error = next(d for d in result["decisions"] if d["code"] == "upstream_error")
    assert error["reason"] == "Max rate limit reached"
    assert set(error["details"]["pending"]) == set(result["pending"])
    assert len(fetch.calls) == 40  # stops calling after the first failure


def test_second_identical_query_repeats_no_successful_call(db):
    level1, table = wide_tree(24)
    first = FakeFetch(table, fail_at=40)
    walk(db, level1, first)
    successful = {address for action, address, _ in first.calls[:39]}

    second = FakeFetch(table)
    result = walk(db, level1, second)

    assert not successful & {address for _, address, _ in second.calls}
    assert result["incomplete"] is False
    assert len(result["contracts"]) == 48


# ---- S1: cache ----

def test_cached_query_makes_no_call_and_returns_identical_contracts(db):
    level1, table = wide_tree(5)
    first = walk(db, level1, FakeFetch(table))
    fetch = FakeFetch(table)

    second = walk(db, level1, fetch)

    assert fetch.calls == []
    assert second["contracts"] == first["contracts"]
    served = next(d for d in second["decisions"] if d["code"] == "served_from_cache")
    assert len(served["details"]["addresses"]) == 10
    assert "served_from_cache" not in codes(first)


def test_refresh_refetches_from_last_cached_block_and_merges(db):
    level1, table = wide_tree(1)
    walk(db, level1, FakeFetch(table))
    table["0xp000"] = table["0xp000"] + [create_row(50, "0xp000", "0xnew")]
    fetch = FakeFetch(table)

    result = walk(db, level1, fetch, refresh=True)

    assert ("txlistinternal", "0xp000", 100) in fetch.calls  # from the last cached block, not 0
    p000 = [c for c in result["contracts"] if c["creator"] == "0xp000"]
    assert sorted(c["address"] for c in p000) == ["0xk000", "0xnew"]


def test_failed_expansion_is_not_cached_as_empty(db):
    level1, table = wide_tree(1)
    walk(db, level1, FakeFetch(table, fail_at=1))
    fetch = FakeFetch(table)

    result = walk(db, level1, fetch)

    assert ("txlistinternal", "0xp000", 0) in fetch.calls
    assert "0xk000" in {c["address"] for c in result["contracts"]}


def test_without_cache_db_walk_still_works_and_says_cache_is_off(tmp_path):
    level1, table = wide_tree(1)
    fetch = FakeFetch(table)

    result = walk(tmp_path / "missing.db", level1, fetch)

    assert {c["address"] for c in result["contracts"]} == {"0xp000", "0xk000"}
    assert "cache_unavailable" in codes(result)
    assert not (tmp_path / "missing.db").exists()  # never creates a DB file


# ---- S5: decision shape and persistence ----

def test_every_decision_has_code_scope_rule_reason_details(db):
    level1, table = wide_tree(24)
    result = walk(db, level1, FakeFetch(table, fail_at=40))

    assert result["decisions"]
    for decision in result["decisions"]:
        assert set(decision) == {"code", "scope", "rule", "reason", "details"}
        assert decision["code"] in decisions.CODES


def test_clean_uncached_walk_has_no_decisions(db):
    level1, table = wide_tree(2)

    result = walk(db, level1, FakeFetch(table))

    assert result["decisions"] == []
    assert result["incomplete"] is False


# ---- S3: per-query call budget (R16) ----

def test_budget_exhausted_mid_walk_stops_at_exact_call_count(db):
    level1, table = wide_tree(24)  # 24 level-1, each needing one call to expand
    fetch = FakeFetch(table)

    result = walk(db, level1, fetch, max_calls=10)

    assert result["calls"] == 10
    assert len(fetch.calls) == 10
    assert result["incomplete"] is True
    assert result["pending"], "addresses left unexpanded must be listed"
    cap = next(d for d in result["decisions"] if d["code"] == "call_cap_reached")
    assert cap["rule"] == "max_calls=10"
    assert cap["details"]["calls"] == 10
    assert set(cap["details"]["pending"]) == set(result["pending"])


def test_cache_hits_do_not_consume_budget(db):
    level1, table = wide_tree(5)
    walk(db, level1, FakeFetch(table))  # populate the cache for every level-1 address

    fetch = FakeFetch(table)
    result = walk(db, level1, fetch, max_calls=1)

    assert fetch.calls == []
    assert result["calls"] == 0
    assert result["incomplete"] is False
    assert len(result["contracts"]) == 10


def test_max_calls_zero_clamps_to_one(db):
    level1, table = wide_tree(2)
    fetch = FakeFetch(table)

    result = walk(db, level1, fetch, max_calls=0)

    assert result["calls"] == 1


def test_max_calls_above_ceiling_clamps_to_two_hundred(db):
    budget = created_contracts.CallBudget(500)

    assert budget.max_calls == 200


CONFIG = {"ethscan": "K1", "bscscan": "K2", "level": "INFO"}


@pytest.fixture
def client(db):
    app_module.app.state.config = {**CONFIG, "dbname": str(db)}
    with TestClient(app_module.app) as test_client:
        yield test_client


def test_endpoint_invalid_max_calls_is_400_and_does_not_touch_decisions(client, db):
    with closing(sqlite3.connect(db)) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS t_decisions (created_at integer, endpoint text, "
            "query_address text, blockChain text, code text, scope text, rule text, "
            "reason text, details text)")
        conn.commit()

    response = client.get("/created-contracts", params={"address": CENTRAL, "max_calls": "abc"})

    assert response.status_code == 400
    with closing(sqlite3.connect(db)) as conn:
        stored = conn.execute("SELECT * FROM t_decisions").fetchall()
    assert stored == []


def test_endpoint_returns_and_persists_decisions(client, db, monkeypatch):
    def failing(*args, **kwargs):
        raise Exception("Max rate limit reached")
    monkeypatch.setattr(api_client, "fetch_all_pages", failing)

    body = client.get("/created-contracts", params={"address": CENTRAL}).json()

    assert body["incomplete"] is True
    assert body["pending"] == [CENTRAL]
    assert [d["code"] for d in body["decisions"]] == ["upstream_error"]
    with closing(sqlite3.connect(db)) as conn:
        stored = conn.execute("SELECT endpoint, query_address, code, scope FROM t_decisions").fetchall()
    assert stored == [("/created-contracts", CENTRAL, "upstream_error", CENTRAL)]


# ---- S3: depth cap makes no verification call ----

def chain_to_depth(extra_levels):
    """level1 -> level2 -> level3 (== MAX_DEPTH, the edge) -> extra_levels more, never expanded."""
    level1 = [{"hash": "0xc0", "timeStamp": "0", "contractAddress": "0xlevel1", "type": "create"}]
    table = {}
    for level in range(1, created_contracts.MAX_DEPTH + extra_levels):
        addr = f"0xlevel{level}"
        child = f"0xlevel{level + 1}"
        table[addr] = [create_row(level, addr, child)]
    return level1, table


def test_depth_cut_makes_zero_calls_and_reports_unverified(db):
    level1, table = chain_to_depth(extra_levels=2)
    edge = f"0xlevel{created_contracts.MAX_DEPTH}"
    fetch = FakeFetch(table)

    result = walk(db, level1, fetch)

    assert edge not in {address for _, address, _ in fetch.calls}
    assert result["truncated"] is False
    cut = next(d for d in result["decisions"] if d["code"] == "depth_cut_unverified")
    assert cut["details"]["addresses"] == [edge]


# ---- S6/S5 correction: level 1 of an uncollected address is cached and verified ----

class FakeFetchLevel1:
    """txlist/txlistinternal for one uncollected address, each call tracked separately so a
    cached second query can be asserted to make none at all."""

    def __init__(self, txlist_rows=None, txlistinternal_rows=None, txlist_complete=True,
                 txlistinternal_complete=True):
        self.txlist_rows = txlist_rows or []
        self.txlistinternal_rows = txlistinternal_rows or []
        self.txlist_complete = txlist_complete
        self.txlistinternal_complete = txlistinternal_complete
        self.calls = []

    def __call__(self, chainid, action, address, key, **kwargs):
        self.calls.append((action, address.lower(), kwargs.get("startblock", 0)))
        if action == "txlist":
            return self.txlist_rows, self.txlist_complete
        return self.txlistinternal_rows, self.txlistinternal_complete


def test_uncollected_address_queried_twice_second_query_makes_no_calls(db):
    level1_txlist = [create_row(0, CENTRAL, "0xp000")]
    level1_internal = [create_row(1, CENTRAL, "0xp001")]
    first = FakeFetchLevel1(level1_txlist, level1_internal)

    result_one = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=first)

    assert first.calls  # the first query did call the API

    second = FakeFetchLevel1(level1_txlist, level1_internal)
    result_two = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=second)

    assert second.calls == []
    assert result_two["calls"] == 0
    assert result_two["contracts"] == result_one["contracts"]


def test_level1_txlist_incomplete_reports_history_incomplete_decision(db):
    fetch = FakeFetchLevel1([create_row(0, CENTRAL, "0xp000")], txlist_complete=False)

    result = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=fetch)

    decision = next(d for d in result["decisions"] if d["code"] == "history_incomplete"
                    and d["details"]["action"] == "txlist")
    assert decision["scope"] == CENTRAL
    assert decision["rule"] == f"MAX_ROWS_PER_LIST={api_client.MAX_ROWS_PER_LIST}"


def test_level1_txlistinternal_incomplete_reports_history_incomplete_decision(db):
    fetch = FakeFetchLevel1(txlistinternal_rows=[create_row(0, CENTRAL, "0xp000")],
                            txlistinternal_complete=False)

    result = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=fetch)

    decision = next(d for d in result["decisions"] if d["code"] == "history_incomplete"
                    and d["details"]["action"] == "txlistinternal")
    assert decision["scope"] == CENTRAL
    assert decision["rule"] == f"MAX_ROWS_PER_LIST={api_client.MAX_ROWS_PER_LIST}"


def test_depth_cut_with_cached_non_empty_edge_reports_depth_cap_reached(db):
    level1, table = chain_to_depth(extra_levels=2)
    edge = f"0xlevel{created_contracts.MAX_DEPTH}"

    # First query caches the edge contract's (non-empty) creations as a normal level-2
    # expansion, by giving it one extra level of depth budget.
    extended_level1, extended_table = chain_to_depth(extra_levels=3)
    first_source = created_contracts.Source(str(db), "eth", CHAIN_ID, KEY, FakeFetch(extended_table))
    first_source.creations(edge)

    fetch = FakeFetch(table)
    result = walk(db, level1, fetch)

    assert edge not in {address for _, address, _ in fetch.calls}
    assert result["truncated"] is True
    assert result["limit"] == "depth"
    cap = next(d for d in result["decisions"] if d["code"] == "depth_cap_reached")
    assert cap["scope"] == edge
    assert "depth_cut_unverified" not in codes(result)


# ---- review R3-001: budget running out inside level 1 of an uncollected address ----

def test_budget_exhausted_between_level1_downloads_is_reported(db):
    """max_calls=1 on an uncollected address: txlist is fetched, txlistinternal is not. The
    skipped half of level 1 must be reported, never answered as a complete empty result."""
    calls = []

    def fetch(chainid, action, address, key, **kwargs):
        calls.append(action)
        return [], True

    result = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=fetch, max_calls=1)

    assert calls == ["txlist"]
    assert result["calls"] == 1
    assert result["incomplete"] is True
    assert result["pending"] == [CENTRAL]
    cap = next(d for d in result["decisions"] if d["code"] == "call_cap_reached")
    assert cap["scope"] == CENTRAL
    assert cap["rule"] == "max_calls=1"
    assert cap["details"] == {"pending": [CENTRAL], "calls": 1}


def test_level1_kept_when_budget_runs_out_after_txlist(db):
    created = "0xc0000000000000000000000000000000000000cc"

    def fetch(chainid, action, address, key, **kwargs):
        if action == "txlist":
            return [{"hash": "0xt1", "timeStamp": "1", "from": CENTRAL, "to": "", "contractAddress": created}], True
        return [], True

    result = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=fetch, max_calls=1)

    assert [c["address"] for c in result["contracts"]] == [created]
    assert result["incomplete"] is True
    assert CENTRAL in result["pending"]


# ---- cache_only: the workspace shows a cached walk without spending (2026-12-02) ----

def no_calls(*args, **kwargs):
    raise AssertionError("cache_only must never call the explorer")


def test_cache_only_serves_a_fully_cached_walk_with_zero_calls(db):
    level1_txlist = [create_row(0, CENTRAL, "0xp000")]
    first = FakeFetchLevel1(level1_txlist, [])
    spent = created_contracts.get_created_contracts(str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=first)

    cached = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=no_calls, cache_only=True)

    assert cached["cached"] is True
    assert cached["calls"] == 0
    assert cached["contracts"] == spent["contracts"]
    # INFO: a cached answer also says it came from the cache (served_from_cache, use refresh)
    assert codes(cached) == ["served_from_cache"] + codes(spent)


def test_cache_only_with_nothing_cached_answers_not_cached_and_empty(db):
    result = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=no_calls, cache_only=True)

    assert result == {"contracts": [], "truncated": False, "limit": None, "incomplete": False,
                      "pending": [], "decisions": [], "calls": 0, "cached": False}


def test_cache_only_with_a_partly_cached_walk_answers_not_cached(db):
    # INFO: a budget of one call caches the address's txlist only; its txlistinternal is
    #       still missing, so showing this walk would need a call
    first = FakeFetchLevel1([create_row(0, CENTRAL, "0xp000")], [])
    created_contracts.get_created_contracts(str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=first,
                                            max_calls=1)
    assert [call[0] for call in first.calls] == ["txlist"]

    result = created_contracts.get_created_contracts(
        str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=no_calls, cache_only=True)

    assert result["cached"] is False
    assert result["contracts"] == [] and result["decisions"] == [] and result["calls"] == 0


def test_a_spending_query_does_not_report_cached(db):
    first = FakeFetchLevel1([], [])

    result = created_contracts.get_created_contracts(str(db), CENTRAL, "eth", CHAIN_ID, KEY, fetch_all_pages=first)

    assert "cached" not in result


def test_endpoint_cache_only_spends_nothing_and_persists_no_decisions(client, db, monkeypatch):
    monkeypatch.setattr(api_client, "fetch_all_pages", no_calls)

    response = client.get("/created-contracts", params={"address": CENTRAL, "cache_only": "true"})

    assert response.status_code == 200
    assert response.json()["cached"] is False
    with closing(sqlite3.connect(db)) as conn:
        has_table = conn.execute("SELECT 1 FROM sqlite_master WHERE name = 't_decisions'").fetchone()
        stored = conn.execute("SELECT * FROM t_decisions").fetchall() if has_table else []
    assert stored == []


def test_endpoint_invalid_cache_only_is_400(client):
    response = client.get("/created-contracts", params={"address": CENTRAL, "cache_only": "yes"})

    assert response.status_code == 400
    assert response.json()["detail"] == "Invalid 'cache_only' value: use true or false"
