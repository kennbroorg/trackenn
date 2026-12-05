"""odd/tasks/address-kind.md, T1 S2-S4: core.address_kind.classify_addresses, from stored
data only (t_transactions, t_internals, t_transfers, t_nfts, t_multitoken, t_contract), zero
explorer calls. Fixtures are built in a temp SQLite DB with the real schemas (core/misc.py)
via the `db` fixture (tests/conftest.py)."""
import sqlite3
from contextlib import closing

import pandas as pd

from core import address_kind

SIGNER = "0xa0000000000000000000000000000000000000aa"
CONTRACT = "0xb0000000000000000000000000000000000000bb"
UNKNOWN = "0xc0000000000000000000000000000000000000cc"
CONFLICT = "0xd0000000000000000000000000000000000000dd"


def insert(path, table, **values):
    with closing(sqlite3.connect(path)) as conn:
        columns = [row[0] for row in conn.execute(f"SELECT name FROM pragma_table_info('{table}')")]
        row = {column: values.get(column, "") for column in columns}
        row["blockChain"] = values.get("blockChain", "eth")
        pd.DataFrame([row]).to_sql(table, conn, if_exists="append", index=False)
        conn.commit()


def tx(path, h, frm, to, blockchain="eth"):
    insert(path, "t_transactions", hash=h, **{"from": frm, "to": to}, contractAddress="",
           timeStamp="1", blockChain=blockchain)


def creation_tx(path, h, frm, contract_address, blockchain="eth"):
    insert(path, "t_transactions", hash=h, **{"from": frm, "to": ""}, contractAddress=contract_address,
           timeStamp="1", blockChain=blockchain)


def creation_internal(path, h, frm, contract_address, create_type="create", blockchain="eth"):
    insert(path, "t_internals", hash=h, **{"from": frm, "to": ""}, contractAddress=contract_address,
           type=create_type, timeStamp="1", blockChain=blockchain)


def transfer(path, h, contract_address, blockchain="eth"):
    insert(path, "t_transfers", hash=h, **{"from": "0x1", "to": "0x2"}, contractAddress=contract_address,
           timeStamp="1", blockChain=blockchain)


def nft_transfer(path, h, contract_address, blockchain="eth"):
    insert(path, "t_nfts", hash=h, **{"from": "0x1", "to": "0x2"}, contractAddress=contract_address,
           timeStamp="1", blockChain=blockchain)


def multitoken_transfer(path, h, contract_address, blockchain="eth"):
    insert(path, "t_multitoken", hash=h, **{"from": "0x1", "to": "0x2"}, contractAddress=contract_address,
           timeStamp="1", blockChain=blockchain)


def verified_contract(path, contract_address, abi="[]", source_code="", blockchain="eth"):
    insert(path, "t_contract", contract=contract_address, ABI=abi, SourceCode=source_code,
           blockChain=blockchain)


def stored_kind(path, blockchain, address, kind, source, evidence="[]"):
    with closing(sqlite3.connect(path)) as conn:
        address_kind._ensure_table(conn)
        conn.commit()
    insert(path, "t_address_kind", blockChain=blockchain, address=address, kind=kind,
           evidence=evidence, source=source, updated_at=1)


# ---- S2: each contract evidence source ----

def test_creation_transaction_is_contract_evidence(db):
    creation_tx(db, "0x1", SIGNER, CONTRACT)
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT])
    assert result[CONTRACT]["kind"] == "contract"
    assert "creation_transaction" in result[CONTRACT]["evidence"]
    assert result[CONTRACT]["hashes"] == ["0x1"]


def test_creation_internal_is_contract_evidence(db):
    creation_internal(db, "0x2", SIGNER, CONTRACT, create_type="create2")
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT])
    assert result[CONTRACT]["kind"] == "contract"
    assert "creation_internal" in result[CONTRACT]["evidence"]


def test_erc20_transfer_contract_address_is_contract_evidence(db):
    transfer(db, "0x3", CONTRACT)
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT])
    assert result[CONTRACT]["kind"] == "contract"
    assert "token_transfer_erc20" in result[CONTRACT]["evidence"]


def test_erc721_transfer_contract_address_is_contract_evidence(db):
    nft_transfer(db, "0x4", CONTRACT)
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT])
    assert result[CONTRACT]["kind"] == "contract"
    assert "token_transfer_erc721" in result[CONTRACT]["evidence"]


def test_erc1155_transfer_contract_address_is_contract_evidence(db):
    multitoken_transfer(db, "0x5", CONTRACT)
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT])
    assert result[CONTRACT]["kind"] == "contract"
    assert "token_transfer_erc1155" in result[CONTRACT]["evidence"]


def test_verified_abi_or_sourcecode_is_contract_evidence(db):
    verified_contract(db, CONTRACT, abi="[{}]", source_code="")
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT])
    assert result[CONTRACT]["kind"] == "contract"
    assert "verified_source" in result[CONTRACT]["evidence"]


# ---- signer -> wallet ----

def test_signer_of_normal_transaction_is_wallet(db):
    tx(db, "0x6", SIGNER, "0x2")
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [SIGNER])
    assert result[SIGNER]["kind"] == "wallet"
    assert "signer" in result[SIGNER]["evidence"]
    assert result[SIGNER]["hashes"] == ["0x6"]


# ---- no evidence -> unknown, never contract ----

def test_no_evidence_is_unknown_never_contract(db):
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [UNKNOWN])
    assert result[UNKNOWN]["kind"] == "unknown"
    assert result[UNKNOWN]["evidence"] == []


# ---- S3: conflict -> contract + kind_conflict with hashes ----

def test_signer_and_contract_evidence_is_conflict_kept_as_contract(db):
    tx(db, "0x7", CONFLICT, "0x2")
    creation_tx(db, "0x8", "0x1", CONFLICT)
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONFLICT])
    assert result[CONFLICT]["kind"] == "contract"
    conflict_decisions = [d for d in result["decisions"] if d["code"] == "kind_conflict"]
    assert len(conflict_decisions) == 1
    assert conflict_decisions[0]["scope"] == CONFLICT
    assert set(conflict_decisions[0]["details"]["hashes"]) == {"0x7", "0x8"}


# ---- S5: kind_unknown count ----

def test_kind_unknown_decision_reports_count(db):
    other_unknown = "0xe0000000000000000000000000000000000000ee"
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [UNKNOWN, other_unknown])
    unknown_decisions = [d for d in result["decisions"] if d["code"] == "kind_unknown"]
    assert len(unknown_decisions) == 1
    assert unknown_decisions[0]["details"]["count"] == 2


# ---- S4: persistence + no downgrade on a second run ----

def test_persists_kind_and_second_run_never_downgrades(db):
    creation_tx(db, "0x9", SIGNER, CONTRACT)
    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [CONTRACT])
        row = conn.execute(
            "SELECT kind, source FROM t_address_kind WHERE address = ?", (CONTRACT,)).fetchone()
    assert row == ("contract", "local")

    # Re-run with no new evidence at all (simulates a re-download that adds nothing new)
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("DELETE FROM t_transactions")
        address_kind.classify_addresses(conn, [CONTRACT])
        row = conn.execute(
            "SELECT kind FROM t_address_kind WHERE address = ?", (CONTRACT,)).fetchone()
    assert row[0] == "contract"  # never downgraded to unknown


def test_persistence_only_adds_evidence_across_runs(db):
    tx(db, "0xa1", SIGNER, "0x2")
    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [SIGNER])

    creation_tx(db, "0xa2", "0x1", SIGNER)
    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [SIGNER])
        kind, evidence = conn.execute(
            "SELECT kind, evidence FROM t_address_kind WHERE address = ?", (SIGNER,)).fetchone()
    assert kind == "contract"
    assert "signer" in evidence
    assert "creation_transaction" in evidence


# ---- explorer-sourced row is never overwritten by local evidence ----

def test_explorer_sourced_kind_is_never_overwritten(db):
    stored_kind(db, "eth", UNKNOWN, "wallet", source="explorer")
    tx(db, "0xb1", UNKNOWN, "0x2")
    creation_tx(db, "0xb2", "0x1", UNKNOWN)
    with closing(sqlite3.connect(db)) as conn:
        address_kind.classify_addresses(conn, [UNKNOWN])
        kind, source = conn.execute(
            "SELECT kind, source FROM t_address_kind WHERE address = ?", (UNKNOWN,)).fetchone()
    assert kind == "wallet"
    assert source == "explorer"


# ---- missing tables -> unknown without error ----

def test_missing_tables_give_unknown_without_error(tmp_path):
    empty_db = tmp_path / "empty.db"
    with closing(sqlite3.connect(empty_db)) as conn:
        result = address_kind.classify_addresses(conn, [UNKNOWN])
    assert result[UNKNOWN]["kind"] == "unknown"
    assert result["decisions"][0]["code"] == "kind_unknown"


# ---- other network rows are ignored ----

def test_other_network_rows_are_ignored(db):
    creation_tx(db, "0xc1", SIGNER, CONTRACT, blockchain="bsc")
    with closing(sqlite3.connect(db)) as conn:
        result = address_kind.classify_addresses(conn, [CONTRACT], blockchain="eth")
    assert result[CONTRACT]["kind"] == "unknown"
    assert result[CONTRACT]["evidence"] == []
