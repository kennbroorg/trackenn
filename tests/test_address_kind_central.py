"""odd/tasks/address-kind.md, T7 S13-S14: the central address never ends up "unknown" for lack
of local signing evidence, and the single-kind sync is case-insensitive."""
import sqlite3
from contextlib import closing

from core import address_kind
from test_address_kind import transfer

CENTRAL = "0xc0000000000000000000000000000000000000c1"
CONTRACT_CENTRAL = "0xc0000000000000000000000000000000000000c2"
RECIPIENT = "0xe0000000000000000000000000000000000000e1"


def kind_tags(db, address):
    with closing(sqlite3.connect(db)) as conn:
        return sorted(r[0] for r in conn.execute(
            "SELECT tag FROM t_tags WHERE lower(address) = ? AND tag IN ('wallet', 'contract', 'unknown')",
            (address.lower(),)))


def seed(db, rows):
    with closing(sqlite3.connect(db)) as conn:
        for address, tag in rows:
            conn.execute("INSERT OR IGNORE INTO t_tags (blockChain, address, tag) VALUES ('eth', ?, ?)", (address, tag))
        conn.commit()


def test_central_without_local_evidence_keeps_wallet_on_reclassify(db):
    # INFO: the central only received ETH in stored data (no signer row), as a fresh victim can
    seed(db, [(CENTRAL, "central"), (CENTRAL, "wallet"), (RECIPIENT, "wallet")])
    with closing(sqlite3.connect(db)) as conn:
        address_kind.reclassify_stored(conn)
        conn.commit()

    assert kind_tags(db, CENTRAL) == ["wallet"]
    assert kind_tags(db, RECIPIENT) == ["unknown"]  # INFO: a non-central address still follows S2


def test_central_tagged_contract_at_download_keeps_contract_on_reclassify(db):
    seed(db, [(CONTRACT_CENTRAL, "central"), (CONTRACT_CENTRAL, "contract")])
    with closing(sqlite3.connect(db)) as conn:
        address_kind.reclassify_stored(conn)
        conn.commit()

    assert kind_tags(db, CONTRACT_CENTRAL) == ["contract"]


def test_central_local_contract_evidence_still_wins_over_wallet(db):
    seed(db, [(CENTRAL, "central"), (CENTRAL, "wallet")])
    transfer(db, "0xh", CENTRAL)  # INFO: the central is a token contract in stored data
    with closing(sqlite3.connect(db)) as conn:
        address_kind.reclassify_stored(conn)
        conn.commit()

    assert kind_tags(db, CENTRAL) == ["contract"]


def test_sync_is_case_insensitive_and_leaves_one_kind_row(db):
    mixed = "0xAbC0000000000000000000000000000000000Ab1"
    seed(db, [(mixed.lower(), "wallet")])
    with closing(sqlite3.connect(db)) as conn:
        address_kind.sync_tag_and_classification(conn, "eth", mixed, "contract")
        conn.commit()

    assert kind_tags(db, mixed) == ["contract"]
