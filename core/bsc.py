#!/usr/bin/env python
# -*- encoding: utf-8 -*-

__author__ = "KennBro"
__copyright__ = "Copyright 2024, Personal Research"
__credits__ = ["KennBro"]
__license__ = "GPL"
__version__ = "0.0.1"
__maintainer__ = "KennBro"
__email__ = "kennbro <at> protonmail <dot> com"
__status__ = "Development"


import time
import json
import logging
import sqlite3
import traceback
import pandas as pd
# from sqlalchemy import text

import coloredlogs

from core import api_client
from core.timestamps import epoch_ms
from core.db import connect as db_connect

logger = logging.getLogger(__name__)
logger.propagate = False  # INFO: To prevent duplicates with flask


def insert_with_ignore(table, conn, keys, data_iter):
    # INFO: Etherscan API V2 responses can include fields the existing table schema does not
    # have (e.g. transactionIndex in txlistinternal). Keep only columns the table actually
    # has instead of failing the whole insert; NEVER alter the table schema here, the front
    # and existing user DBs depend on it as-is. sqlite3 ignores extra keys in a named-param
    # dict, so only the columns/placeholders built below need filtering.
    table_columns = {row[1] for row in conn.execute(f'PRAGMA table_info("{table.name}")')}
    known_keys = [k for k in keys if k in table_columns]
    dropped_keys = [k for k in keys if k not in table_columns]
    if dropped_keys:
        logger.debug(f"insert_with_ignore: dropping unknown columns for {table.name}: {dropped_keys}")

    # INFO: This escape is for reserved words
    escaped_keys = [f'"{k}"' if (k.lower() == 'from') or (k.lower() == 'to') else k for k in known_keys]

    columns = ','.join(escaped_keys)
    placeholders = ','.join([f":{k}" for k in known_keys])
    stmt = f"INSERT INTO {table.name} ({columns}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"
    data_dicts = (dict(zip(keys, data)) for data in data_iter)

    logger.debug(f"Columns: {columns}")
    logger.debug(f"Placeholders: {placeholders}")
    
    for data in data_dicts:
        conn.execute(stmt, data)



def drop_v2_method_columns(df):
    # INFO: Etherscan V2 returns methodId/functionName in transfer-like responses too
    # (tokentx/nft/1155). Merging those frames with df_trx_store[["hash","methodId",
    # "functionName"]] creates methodId_x/_y suffixes, the real columns vanish from the
    # INSERT and it fails with NOT NULL (t_transfers.methodId, live run 2026-10-22).
    # The tx-list join stays the source of truth, same as V1.
    return df.drop(columns=["methodId", "functionName"], errors="ignore")


def complete_cached_lists(connection, address, blockchain, key):
    """S7: continue a previously truncated download on the cached path (BSC has no
    token1155tx list). See core/eth.py:complete_cached_lists for the shared rationale."""
    cursor = connection.cursor()
    cursor.execute("SELECT block_to, date_to, all_data FROM t_blocks WHERE blockChain = ? AND address = ?", (blockchain, address))
    block_row = cursor.fetchone()
    if block_row is None:
        return []

    block_to, date_to, all_data = block_row
    needs_full_catchup = not bool(all_data)

    specs = [
        ("t_transactions", "txlist", "TRANSACTIONS"),
        ("t_internals", "txlistinternal", "INTERNALS"),
        ("t_transfers", "tokentx", "TRANSFERS"),
        ("t_nfts", "tokennfttx", "NFTs"),
    ]

    overall_complete = True
    checked = False
    new_last_block = int(block_to)
    new_last_date = date_to
    messages = []

    # INFO: fetch every list first and store afterwards: pandas to_sql commits by itself,
    #       so a failure on a later list must happen before any row is written
    fetched = []
    for table, action, label in specs:
        cursor.execute(
            f'SELECT count(*), max(blockNumber) FROM {table} WHERE blockChain = ? AND (`from` = ? OR `to` = ?)',
            (blockchain, address, address),
        )
        count, last_block = cursor.fetchone()
        count = count or 0
        if count == 0 or last_block is None or not (needs_full_catchup or count == 1000):
            continue

        rows, complete = api_client.fetch_all_pages(api_client.BSC_CHAIN_ID, action, address, key, startblock=int(last_block))
        overall_complete = overall_complete and complete
        checked = True
        if rows:
            fetched.append((table, label, rows))

    for table, label, rows in fetched:
        messages.append(f"{label} - Completing truncated history...{len(rows)} more rows")

        df = pd.DataFrame(rows)
        df["blockChain"] = blockchain
        if table != "t_transactions":
            df = drop_v2_method_columns(df)
            hashes = tuple(df["hash"].unique().tolist())
            placeholders = ",".join("?" for _ in hashes)
            methods = pd.read_sql_query(
                f"SELECT hash, methodId, functionName FROM t_transactions WHERE hash IN ({placeholders})",
                connection, params=hashes,
            )
            df = df.merge(methods, on="hash", how="left")
            df.fillna("", inplace=True)
        df.to_sql(table, connection, if_exists="append", index=False, method=insert_with_ignore)

        row_last_block = int(rows[-1]["blockNumber"])
        if row_last_block > new_last_block:
            new_last_block = row_last_block
            new_last_date = rows[-1]["timeStamp"]

    # INFO: write back whenever a list was checked, even with no new rows, so an
    #       incomplete wallet whose history is already whole settles to all_data true
    if checked:
        cursor.execute(
            "UPDATE t_blocks SET block_to = ?, date_to = ?, all_data = ? WHERE blockChain = ? AND address = ?",
            (new_last_block, new_last_date, overall_complete, blockchain, address),
        )
        cursor.execute(
            "UPDATE t_address_detail SET last_block = ?, last_date = ? WHERE blockChain = ? AND address = ?",
            (new_last_block, new_last_date, blockchain, address),
        )
        connection.commit()

        if not overall_complete:
            messages.append(f"TRANSACTIONS - INCOMPLETE, history too large ({api_client.MAX_ROWS_PER_LIST} rows cap reached)")

    return messages


def db_store_wallet_detail(conn, data):    

    conn.execute("""INSERT INTO t_address_detail VALUES 
                   (?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                   ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 
                ?, ?, ?)
                   """,
         ('bsc',
         data['address'],
         data['blockNumber'],
         data['last_block'],
         data['blockNumber'],
         data['timeStamp'],
         data['hash'],
         data['from'],
         data['to'],
         data['value'],
         data['input'],
         '',
         data['type'],
         '',
         '',
         '',
         '',
         '',
         '',
         '',
         '',
         data['contractAddress'],
         ''))

    conn.commit()


def db_store_address_block(conn, data):    

    conn.execute("""INSERT INTO t_blocks VALUES 
                   (?, ?, ?, ?, ?, ?, ?)
                   """,
         ('bsc',
         data['address'],
         data['blockNumber'],
         data['last_block'],
         data['timeStamp'],
         data['timeStamp_to'],
         data['all_data']))

    conn.commit()


def db_store_contracts(conn, datas):

    for data in datas:
        try: 
            conn.execute("""INSERT INTO t_contract VALUES 
                           (?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                           ?, ?, ?, ?, ?)
                           """,
                ('bsc',
                 data['contract'],
                 data['SourceCode'],
                 data['ABI'],
                 data['ContractName'],
                 data['CompilerVersion'],
                 data['OptimizationUsed'],
                 data['Runs'],
                 data['ConstructorArguments'],
                 data['EVMVersion'],
                 data['Library'],
                 data['LicenseType'],
                 data['Proxy'],
                 data['Implementation'],
                 data['SwarmSource']))
        except Exception as e:
            print(e)

    conn.commit()


def event_stream_bsc(params):

    # INFO: Config Log Level
    log_format = '%(asctime)s %(name)s %(lineno)d %(levelname)s %(message)s'
    coloredlogs.install(level=params['config']['level'], fmt=log_format, logger=logger)
    logger.propagate = False  # INFO: To prevent duplicates with flask

    logger.info("Getting information")
    data = json.dumps({"msg": "Getting information", "end": False, "error": False, "content": {}})
    yield f"data:{data}\n\n"

    message = "Blockchain - Binance Smart Chain"
    logger.info(message.replace('', '').replace('', ''))
    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
    yield f"data:{data}\n\n"

    # Checking params
    logger.info("Checking params")
    data = json.dumps({"msg": "Checking params", "end": False, "error": False, "content": {}})
    yield f"data:{data}\n\n"

    if (params.get('address', '') == ''):
        message = "Param address is mandatory"
        logger.error(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": message, "end": True, "error": True, "content": {}})
        yield f"data:{data}\n\n"
        return
    else:
        address = params.get('address').lower()

        # FIX: Eliminate chunks and block_to
        # if (params.get('chunk', '') == ''):
        #     chunk = 100000  # TODO: Control the chunk size
        # else:
        #     chunk = params.get('chunk', '')

        # if (params.get('block_from', '') == ''):
        #     block_from = 0
        # else:
        #     block_from = params.get('block_from', '')

        # if (params.get('block_to', '') == ''):
        #     block_to = block_from + chunk
        # else:
        #     block_to = params.get('block_to', '')

        # TODO: Validate if user send trx reference
        # TODO: Validate if user send configs

        # Checking wallet and first trx
        # INFO: BSC is now served by Etherscan API V2 too; bscscan is only a legacy fallback,
        # and absent only when neither key is configured (never crashes on a missing bscscan key)
        key = params['config'].get('ethscan') or params['config'].get('bscscan') or ''
        dbname = params['config']['dbname']

        connection = db_connect(dbname)
        cursor = connection.cursor()

        # INFO: Get blockchain param
        if (params.get('network', '') == '') or (params.get('network', '') == 'undefined'):
            blockchain = ''
            # INFO: ERROR
            blockchain = ''
            connection.close()
            message = "Error..."
            logger.error(f"{message}")
            data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
            yield f"data:{data}\n\n"

            message = "Blockchain must be informed"
            logger.error(f"{message}")
            data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
            yield f"data:{data}\n\n"

            message = " "
            logger.error(f"{message}")
            data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
            yield f"data:{data}\n\n"
            raise Exception("Blockchain must be informed")
        else:
            blockchain = params['network']
        logger.debug(f"Blockchain: {blockchain}")

        # INFO: Warning message about API
        if (key == '') or (key == 'XXX'):
            message = "Etherscan.io api key possibly unconfigured"
            logger.error(message.replace('', '').replace('', ''))
            data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
            yield f"data:{data}\n\n"

        # INFO: Update central address
        query = "SELECT * FROM t_tags WHERE tag = 'central'"
        cursor.execute(query)
        central = cursor.fetchall()
        logger.debug(f"Central address: {central}")
        if (central):
            update = "UPDATE t_tags SET blockChain = ?, address = ? WHERE tag = 'central'"
            connection.execute(update, (blockchain, address))
            logger.debug("UPDATE Central: %s %s", update, (blockchain, address))
            connection.commit()
        else:
            insert = "INSERT INTO t_tags (blockChain, address, tag) VALUES (?, ?, 'central')"
            connection.execute(insert, (blockchain, address))
            logger.debug("INSERT Central: %s %s", insert, (blockchain, address))
            connection.commit()
        
        # INFO: Update path address
        insert = "INSERT OR IGNORE INTO t_tags (blockChain, address, tag) VALUES (?, ?, 'path')"
        connection.execute(insert, (blockchain, address))
        logger.debug("INSERT Path: %s %s", insert, (blockchain, address))
        connection.commit()

        # INFO: Verify info of address
        query = "SELECT * FROM t_address_detail WHERE address = ? AND BlockChain = ?"
        cursor.execute(query, (address, blockchain))
        wallet_detail = cursor.fetchone()
        json_object = []
        json_internals = []
        json_transfers = []
        json_nfts = []
        json_multitokens = []

        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
        logger.debug(f" Wallet detail: {wallet_detail}")
        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")

        # INFO: Get information 
        if (wallet_detail == []) or (wallet_detail is None):
            # INFO: Verify if address is contract
            type = 'wallet'
            contract_creation = {}
            try:
                url = api_client.explorer_url(
                    api_client.BSC_CHAIN_ID, module="contract", action="getcontractcreation", contractaddresses=address, apikey=key
                )
                response = api_client.api_get(url)
                contract_creation = response.json()
                json_status = response.json()['status']
                json_message = response.json()['message']
                json_result = response.json()['result']

                if (json_message == "NOTOK"):
                    message = "Error..."
                    logger.error(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    message = f"{json_result}"
                    logger.error(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    message = " "
                    logger.error(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    raise Exception(json_result)
                elif (json_status == "1"):
                    type = 'contract'
                    message = "ADDRESS - Contract"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"
                else:
                    message = "ADDRESS - Wallet"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

            except Exception:
                traceback.print_exc()
                traceback_text = traceback.format_exc()

                connection.close()
                message = "Error..."
                logger.warning(f"{message}")
                data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                yield f"data:{data}\n\n"

                for line in traceback_text.splitlines():
                    message = f"{line}"
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                message = " "
                logger.warning(f"{message}")
                data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                yield f"data:{data}\n\n"
                return

                # HACK: Here should be a raise?

            # INFO: Bypass contract information from search
            # if (source == "search" and type == "contract"):
            if (type == "contract"):
                # TODO: 
                # - Get creator and trx (X)
                # - Store data in tagging table
                # - Store data in label table (name of contract)

                # INFO: Get contract information
                json_contract = []
                try:
                    url = api_client.explorer_url(
                        api_client.BSC_CHAIN_ID, module="contract", action="getsourcecode", address=address, apikey=key
                    )
                    response = api_client.api_get(url)
                    json_contract = response.json()['result']

                    if (len(json_contract) > 0):
                        message = "CONTRACT - Collected information"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"
                    else:
                        message = "CONTRACT - NOT FOUND"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Store data in contract table
                try:
                    message = "CONTRACT - Storing information..."
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # Store contract
                    db_store_contracts(connection, json_contract)
                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Get trx creation
                try:
                    url = api_client.explorer_url(
                        api_client.BSC_CHAIN_ID, module="account", action="txlist", address=address, startblock=0,
                        endblock=99999999, page=1, offset=1, sort="asc", apikey=key
                    )
                    response = api_client.api_get(url)
                    json_object = response.json()['result']

                    if (len(json_object) > 0):
                        message = "TRANSACTIONS - Found trx of creation contract"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"
                        # INFO: Modify the trx creation, necessary to graph
                        json_object[0]['to'] = json_object[0]['contractAddress']
                    else:
                        message = "TRANSACTIONS - Creation contract NOT FOUND"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Store wallet detail (contract)
                try:
                    message = "TRANSACTIONS - Storing details...Contract..."
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # Get first trx
                    first = json_object[0].copy()
                    logger.debug(f"First trx :\n{first}")
                    # Determine type of address   # TODO: NFT
                    first['type'] = 'contract'
                    if (first['to'] == '' and first['contractAddress'] != ''):
                        first['type'] = 'contract'
                    # Get last block collected
                    first['last_block'] = json_object[-1]['blockNumber']
                    first['timeStamp_to'] = json_object[-1]['timeStamp']
                    # TODO: Do this check more complex for large wallets and contracts, 
                    first['all_data'] = True  # INFO: Because it is a contract
                    # Set address
                    first['address'] = address

                    # PERF: Analyze if wallet_detail and block table can merge
                    
                    # Store detail
                    db_store_wallet_detail(connection, first)
                    # Store blocks
                    db_store_address_block(connection, first)
                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Store transaction of contract creation
                try:
                    message = "DATA COLLECTED - Storing..."
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    tic = time.perf_counter()
                    # db_store_transactions_optimized(connection, json_object)
                    df_trx_store = pd.DataFrame(json_object)
                    df_trx_store['blockChain'] = blockchain
                    df_trx_store.to_sql('t_transactions', connection, if_exists='append', index=False, method=insert_with_ignore)
                    toc = time.perf_counter()
                    message = f"STORE - Transactions of contract creation...{toc - tic:0.4f} seconds"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.error(message.replace('', '').replace('', ''))
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Store internal tagging and labels of contract
                try:
                    tic = time.perf_counter()

                    contract_tagging = []
                    # TODO: Remove
                    # contract_tagging.append(('blockChain': 'eth', 'address': address, 'tag': 'contract'})
                    contract_tagging.append((blockchain, address, 'contract'))
                    # TODO: Remove
                    # print(f"Contract creation: {contract_creation}")
                    # print(f"Contract creator: {contract_creation['result'][0]['contractCreator']}")
                    # contract_tagging.append({'blockChain': 'eth', 'address': contract_creation['result'][0]['contractCreator'], 'tag': 'contract creator'})
                    contract_tagging.append((blockchain, contract_creation['result'][0]['contractCreator'], 'contract creator'))
                    # TODO: Remove
                    # print(f"Contract tagging: {contract_tagging}")

                    # Insert tags in SQLite
                    cursor = connection.cursor()
                    insert_tag = 'INSERT OR IGNORE INTO t_tags (blockChain, address, tag) VALUES (?, ?, ?)'
                    cursor.executemany(insert_tag, contract_tagging)
                    # cursor.executemany(insert_tag, contract_tagging.to_records(index=False))
                    connection.commit()

                    toc = time.perf_counter()
                    message = f"STORE - Tagging...{toc - tic:0.4f} seconds"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    tic = time.perf_counter()

                    # INFO: Check if address exist in labels table
                    query = "SELECT * FROM t_labels WHERE address = ?"
                    cursor.execute(query, (address,))
                    label = cursor.fetchall()
                    if (len(label) == 0) and (len(json_contract) > 0):
                        # INFO: Store internal label
                        if (json_contract[0]['ContractName'] == ''):
                            contract_label = [('binance', 'internal_label', address, 'Contract without name', '["caution", "noName"]')]
                        else:
                            contract_label = [('binance', 'internal_label', address, 
                                               json_contract[0]['ContractName'], 
                                               '["' + json_contract[0]['ContractName'][:10] + '"]')]
                        # Insert tags in SQLite
                        cursor = connection.cursor()
                        insert_label = 'INSERT OR IGNORE INTO t_labels (blockChain, source, address, name, labels) VALUES (?, ?, ?, ?, ?)'
                        # cursor.executemany(insert_tag, contract_label.to_records(index=False))
                        cursor.executemany(insert_label, contract_label)
                        connection.commit()

                        toc = time.perf_counter()
                        message = f"STORE - Internal label...{toc - tic:0.4f} seconds"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    # INFO: Store contract creation info
                    cursor = connection.cursor()
                    insert_creator = """INSERT OR IGNORE INTO t_funders_creators 
                        (blockChain, blockNumber, type, timeStamp, hash, `from`, `to`, value, input, contractAddress, tokenDecimal, tokenSymbol, tokenName) 
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""
                    creator_row = [(blockchain,
                                    json_object[0]['blockNumber'], 
                                    "creation",
                                    json_object[0]['timeStamp'],
                                    json_object[0]['hash'],
                                    json_object[0]['from'],
                                    json_object[0]['to'],
                                    json_object[0]['value'],
                                    json_object[0]['input'],
                                    json_object[0]['contractAddress'],
                                    "",
                                    "",
                                    "")]
                    cursor.executemany(insert_creator, creator_row)
                    connection.commit()

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.error(message.replace('', '').replace('', ''))
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

            # INFO: Get wallet info
            elif (type == "wallet"):
                # INFO: Get trx
                try:
                    json_object, txlist_complete = api_client.fetch_all_pages(
                        api_client.BSC_CHAIN_ID, "txlist", address, key
                    )

                    if (len(json_object) > 0):
                        message = "TRANSACTIONS - Found first block and trx"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"
                    else:
                        message = "TRANSACTIONS - First block and trx NOT FOUND"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    if not txlist_complete:
                        message = f"TRANSACTIONS - INCOMPLETE, history too large ({api_client.MAX_ROWS_PER_LIST} rows cap reached)"
                        logger.warning(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Get internals
                try:
                    json_internals, txlistinternal_complete = api_client.fetch_all_pages(
                        api_client.BSC_CHAIN_ID, "txlistinternal", address, key
                    )

                    if (len(json_internals) > 0):
                        message = "INTERNALS - Found internals"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"
                    else:
                        message = "INTERNALS - Internals NOT FOUND"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    if not txlistinternal_complete:
                        message = f"INTERNALS - INCOMPLETE, history too large ({api_client.MAX_ROWS_PER_LIST} rows cap reached)"
                        logger.warning(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Get transfers
                try:
                    json_transfers, tokentx_complete = api_client.fetch_all_pages(
                        api_client.BSC_CHAIN_ID, "tokentx", address, key
                    )

                    if (len(json_transfers) > 0):
                        message = "TRANSFERS - Found transfers"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"
                    else:
                        message = "TRANSFERS - Transfers NOT FOUND"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    if not tokentx_complete:
                        message = f"TRANSFERS - INCOMPLETE, history too large ({api_client.MAX_ROWS_PER_LIST} rows cap reached)"
                        logger.warning(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Get NFTs (ERC-721)
                try:
                    json_nfts, tokennfttx_complete = api_client.fetch_all_pages(
                        api_client.BSC_CHAIN_ID, "tokennfttx", address, key
                    )

                    if (len(json_nfts) > 0):
                        message = "NFTs - Found NFTs"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"
                    else:
                        message = "NFTs - Transfers NOT FOUND"
                        logger.info(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    if not tokennfttx_complete:
                        message = f"NFTs - INCOMPLETE, history too large ({api_client.MAX_ROWS_PER_LIST} rows cap reached)"
                        logger.warning(message.replace('', '').replace('', ''))
                        data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Get Multitoken trx (ERC-1551) (NOT IN BSC)

                # try:
                #     url = api_client.explorer_url(api_client.BSC_CHAIN_ID, module="account", action="token1155tx", address=address, sort="asc", apikey=key)

                #     response = requests.get(url)
                #     json_multitokens = response.json()['result']

                #     if (len(json_multitokens) > 0):
                #         message = f"MULTITOKENS - Found Multi Token Standard"
                #         logger.info(message.replace('', '').replace('', ''))
                #         data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                #         yield f"data:{data}\n\n"
                #     else:
                #         message = f"MULTITOKENS - Transfers NOT FOUND"
                #         logger.info(message.replace('', '').replace('', ''))
                #         data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                #         yield f"data:{data}\n\n"

                # except Exception:
                #     traceback.print_exc()
                #     traceback_text = traceback.format_exc()

                #     connection.close()
                #     message = f"Error..."
                #     logger.warning(f"{message}")
                #     data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                #     yield f"data:{data}\n\n"

                #     for line in traceback_text.splitlines():
                #         message = f"{line}"
                #         logger.warning(f"{message}")
                #         data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                #         yield f"data:{data}\n\n"

                #     message = f" "
                #     logger.warning(f"{message}")
                #     data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                #     yield f"data:{data}\n\n"

                # TODO: If wallet is a contract, get and store contract information

                # INFO: Store wallet detail in DB
                try:
                    message = "TRANSACTIONS - Storing details..."
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # Get first trx
                    first = json_object[0].copy()
                    logger.debug(f"First trx :\n{first}")
                    # Determine type of address   # TODO: NFT
                    first['type'] = 'wallet'

                    if (first['to'] == '' and first['contractAddress'] != ''):
                        first['type'] = 'contract'
                    # Get last block collected
                    first['last_block'] = json_object[-1]['blockNumber']
                    first['timeStamp_to'] = json_object[-1]['timeStamp']
                    # INFO: all_data is true only if every account list was fully downloaded (S2)
                    first['all_data'] = all([txlist_complete, txlistinternal_complete, tokentx_complete, tokennfttx_complete])
                    # Set address
                    first['address'] = address

                    # PERF: Analyze if wallet_detail and block table can merge
                    
                    # Store detail
                    db_store_wallet_detail(connection, first)
                    # Store blocks
                    db_store_address_block(connection, first)
                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Store transaction, internals, transfers and NFTs in DB
                try:
                    message = "DATA COLLECTED - Storing..."
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # HACK: Here is the crux of it all, because I have to transfer the methodID and funcname to the rest!!!!
                    # TODO: Register in internals, transfers, nfts and multitoken the trxs neccesary to complete methodIs and functionName
                    # INFO: transactions
                    tic = time.perf_counter()
                    # db_store_transactions_optimized(connection, json_object)
                    df_trx_store = pd.DataFrame(json_object)
                    df_trx_store['blockChain'] = blockchain
                    df_trx_store.to_sql('t_transactions', connection, if_exists='append', index=False, method=insert_with_ignore)
                    toc = time.perf_counter()
                    message = f"STORE - Transactions...{toc - tic:0.4f} seconds"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # INFO: internals
                    tic = toc
                    # db_store_internals_optimized(connection, json_internals)
                    if (json_internals != []):
                        df_internals_store = pd.DataFrame(json_internals)
                        df_internals_store['blockChain'] = blockchain
                        df_internals_merged = drop_v2_method_columns(df_internals_store).merge(df_trx_store[['hash', 'methodId', 'functionName']], on='hash', how='left')
                        df_internals_merged.fillna('', inplace=True)
                        df_internals_merged.to_sql('t_internals', connection, if_exists='append', index=False, method=insert_with_ignore)
                    toc = time.perf_counter()
                    message = f"STORE - Internals...{toc - tic:0.4f} seconds"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # INFO: transfers
                    tic = toc
                    # db_store_transfers_optimized(connection, json_transfers)
                    if (json_transfers != []):
                        df_transfers_store = pd.DataFrame(json_transfers)
                        df_transfers_store['blockChain'] = blockchain
                        df_transfers_merged = drop_v2_method_columns(df_transfers_store).merge(df_trx_store[['hash', 'methodId', 'functionName']], on='hash', how='left')
                        df_transfers_merged.fillna('', inplace=True)
                        df_transfers_merged.to_sql('t_transfers', connection, if_exists='append', index=False, method=insert_with_ignore)
                    toc = time.perf_counter()
                    message = f"STORE - Transfers ERC20...{toc - tic:0.4f} seconds"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # INFO: NFTs
                    tic = toc
                    # db_store_nfts_optimized(connection, json_nfts)
                    if (json_nfts != []):
                        df_nfts_store = pd.DataFrame(json_nfts)
                        df_nfts_store['blockChain'] = blockchain
                        df_nfts_merged = drop_v2_method_columns(df_nfts_store).merge(df_trx_store[['hash', 'methodId', 'functionName']], on='hash', how='left')
                        df_nfts_merged.fillna('', inplace=True)
                        df_nfts_merged.to_sql('t_nfts', connection, if_exists='append', index=False, method=insert_with_ignore)
                    toc = time.perf_counter()
                    message = f"STORE - Transfers ERC721...{toc - tic:0.4f} seconds"
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    # INFO: Multitokens (NOT IN BSC)

                    # tic = toc
                    # # db_store_multitoken_optimized(connection, json_multitokens)
                    # if (json_multitokens != []):
                    #     df_multitoken_store = pd.DataFrame(json_multitokens)
                    #     df_multitoken_store['blockChain'] = blockchain
                    #     df_multitoken_merged = drop_v2_method_columns(df_multitoken_store).merge(df_trx_store[['hash', 'methodId', 'functionName']], on='hash', how='left')
                    #     df_multitoken_merged.fillna('', inplace=True)
                    #     df_multitoken_merged.to_sql('t_multitoken', connection, if_exists='append', index=False, method=insert_with_ignore)
                    # toc = time.perf_counter()
                    # message = f"STORE - Transfers ERC1155...{toc - tic:0.4f} seconds"
                    # logger.info(message.replace('', '').replace('', ''))
                    # data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    # yield f"data:{data}\n\n"
                except Exception:
                    traceback.print_exc()
                    traceback_text = traceback.format_exc()

                    connection.close()
                    message = "Error..."
                    logger.error(message.replace('', '').replace('', ''))
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"

                    for line in traceback_text.splitlines():
                        message = f"{line}"
                        logger.warning(f"{message}")
                        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
                        yield f"data:{data}\n\n"

                    message = " "
                    logger.warning(f"{message}")
                    data = json.dumps({"msg": f"{message}", "end": True, "error": True, "content": {}})
                    yield f"data:{data}\n\n"
                    return

                # INFO: Generating internals tags
                tic = time.perf_counter()
                # db_store_tagging(connection, address, json_object, json_transfers, json_internals)
                db_store_tagging_opt(connection, address, json_object, json_transfers, json_internals, json_nfts, json_multitokens)
                toc = time.perf_counter()
                message = f"STORE - Tagging...{toc - tic:0.4f} seconds"
                logger.info(message.replace('', '').replace('', ''))
                data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                yield f"data:{data}\n\n"

        # INFO: Exist information in db
        else:
            # HACK: This is not a good place to continue collecting information if it is not complete
            logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
            logger.debug("+ Already collected                                +")
            logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")

            # INFO: S7 - complete any truncated account list (old 1000-row signature or
            # all_data False) from its last stored block before using the cached data below.
            try:
                for message in complete_cached_lists(connection, address, blockchain, key):
                    logger.info(message.replace('', '').replace('', ''))
                    data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
                    yield f"data:{data}\n\n"
            except Exception:
                # INFO: drop rows of the failed catch-up, never commit them without their t_blocks update
                connection.rollback()
                logger.warning("Completing truncated history failed for %s", address, exc_info=True)

        # INFO: Send wallet detail information
        query = "SELECT * FROM t_address_detail WHERE address = ? and blockChain = ?"
        cursor.execute(query, (address, blockchain))
        wallet_detail = cursor.fetchall()

        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
        logger.debug(f" !!!!!! Wallet detail: {wallet_detail}")
        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")

        message = "TRANSACTIONS - Receiving wallet detail information..."
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {"wallet_detail": wallet_detail}})
        yield f"data:{data}\n\n"

        # INFO: Get address and path
        query = "SELECT * FROM t_tags WHERE tag = 'central'" # INFO: Here no need blockchain, only one central must exist
        cursor.execute(query)
        address = cursor.fetchone()
        # print(f"ADDRESS: {address}")
        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
        logger.debug(f"+ wallet detail: {wallet_detail}")
        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
        type = wallet_detail[0][12]

        # TODO: Path must support multichain in the future
        query = "SELECT address FROM t_tags WHERE tag = 'path' AND blockChain = ?"
        cursor.execute(query, (blockchain,))
        rows = cursor.fetchall()

        # Get addresses in path
        addresses = [row[0] for row in rows]

        message = "DATA - Received central and path addresses cached data..."
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {"address": address, "addresses": addresses}})
        yield f"data:{data}\n\n"

        # INFO: Get trxs, internals and transfers
        message = "DATA - Getting collected trxs, internals, transfers..."
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {}})
        yield f"data:{data}\n\n"

        tic = time.perf_counter()
        # trxs = get_trx_from_address(connection, address)
        trxs = get_trx_from_addresses_opt(connection, address)
        toc = time.perf_counter()
        message = f"DATA - Proccesed...{toc - tic:0.4f} seconds"
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, 
                           "content": {"graph": trxs['transactions'], "list": trxs['list'], "stat": trxs['stat']}})
        yield f"data:{data}\n\n"

        # INFO: Get Funders and creators
        tic = time.perf_counter()
        funders = get_funders_creators(connection, address)
        toc = time.perf_counter()
        message = f"DATA - Funders and creators...{toc - tic:0.4f} seconds"
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, "content": {"funders": funders}})
        yield f"data:{data}\n\n"

        # INFO: Get Balance and Gas
        tic = time.perf_counter()
        balance = get_balance_and_gas(connection, address, type, key)
        toc = time.perf_counter()
        if 'warning' in balance:
            message = f"BALANCE - {balance['warning']}"
            logger.warning(message.replace('', '').replace('', ''))
            data = json.dumps({"msg": message, "end": False, "error": False, "content": {}})
            yield f"data:{data}\n\n"
        message = f"DATA - Balance and Gas...{toc - tic:0.4f} seconds"
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, 
                           "content": {"balance": balance['balance'], "tokens": balance['tokens'], "gas": balance['gas']}})
        yield f"data:{data}\n\n"

        # INFO: Get tags and labels
        tic = time.perf_counter()
        tags = get_tags_labels(connection, address)
        toc = time.perf_counter()
        message = f"DATA - Tags and Labels...{toc - tic:0.4f} seconds"
        logger.info(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": False, "error": False, 
                           "content": {"tags": tags['tags'], "labels": tags['labels']}})
        yield f"data:{data}\n\n"

        message = "End collection"
        logger.error(message.replace('', '').replace('', ''))
        data = json.dumps({"msg": f"{message}", "end": True, "error": False, "content": {}})
        yield f"data:{data}\n\n"

def test_function_1(params):
    # Checking wallet and first trx
    dbname = params['config']['dbname']
    address = params.get('address')
    connection = db_connect(dbname)

    address = ('bsc', address, 'central')
    # trxs = get_trx_from_address(connection, address)

    tic = time.perf_counter()
    data = get_trx_from_addresses_opt(connection, address)
    # data = get_balance_and_gas(connection, address, 'wallet', '')
    toc = time.perf_counter()
    logger.info(f"Execute test_1 in {toc - tic:0.4f} seconds")

    return data


def test_function_2(params):
    # Checking wallet and first trx
    dbname = params['config']['dbname']
    address = params.get('address')
    connection = db_connect(dbname)

    address = ('bsc', address, 'central')

    tic = time.perf_counter()
    # data = get_trx_from_addresses_opt_bkp(connection, address)
    data = get_funders_creators(connection, address)
    # data = get_tags_labels(connection, address)
    toc = time.perf_counter()
    logger.info(f"Execute test_2 in {toc - tic:0.4f} seconds")

    return data


# TODO: Include type of address and evaluate
# HACK: Merge with labels??
# TODO: Add NFTs and Multitoken
def db_store_tagging_opt(connection, address, trxs, transfers, internals, nfts, multitoken):
    # Create dataframes
    if not trxs:
        df_t = pd.DataFrame(columns=['blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                     'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName'])
    else:
        df_t = pd.DataFrame(trxs)
    if not transfers:
        df_f = pd.DataFrame(columns=['blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                     'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName'])
    else:
        df_f = pd.DataFrame(transfers)
    if not internals:
        df_i = pd.DataFrame(columns=['blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                     'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName'])
    else:
        df_i = pd.DataFrame(internals)
    if not nfts:
        df_n = pd.DataFrame(columns=['blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                     'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName'])
    else:
        df_n = pd.DataFrame(nfts)
    # INFO: There aren't multitoken transactions
    # if not multitoken:
    #     df_m = pd.DataFrame(columns=['blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
    #                                  'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName'])
    # else:
    #     df_m = pd.DataFrame(multitoken)

    # Safe concat
    address_columns = ['from', 'to', 'contractAddress']
    addresses = pd.concat([pd.Series(df[column].dropna().unique()) for df in [df_t, df_f, df_i, df_n] for column in address_columns if column in df.columns])


    df_addresses = pd.DataFrame(addresses.unique(), columns=['address'])
    df_addresses['blockChain'] = 'bsc'
    df_addresses['tag'] = 'wallet'

    # Detect contracts
    # FIX: This should be more complex
    # - If address is contract, determine contract to contract (?)
    contracts = pd.concat([
        df_t.loc[(df_t['input'] != '0x') & (df_t['from'] != address), 'from'],
        df_t.loc[(df_t['input'] != '0x') & (df_t['to'] != address), 'to'],
        # df_t.loc[df_t['input'] != '', 'to'],
        df_f['contractAddress'].dropna(),
        df_n['contractAddress'].dropna()
    ]).unique()

    # TODO: NTFs and Multitoken should be separated and tagged like "contract nft" and "contract multitoken" respectively

    df_addresses.loc[df_addresses['address'].isin(contracts), 'tag'] = 'contract'

    # INFO: Funders or creators
    # TODO: Evaluate type to distinguish Funders and creators
    # df_all = pd.concat([df[['from', 'to', 'timeStamp']] for df in [df_t, df_f, df_i] if 'timeStamp' in df.columns], ignore_index=True).sort_values(by='timeStamp')
    df_all = pd.concat([df[['from', 'to', 'timeStamp']] for df in [df_t, df_f, df_i, df_n] if 'timeStamp' in df.columns], ignore_index=True).sort_values(by='timeStamp')
    min_timestamp = df_all.loc[df_all['from'] == address, 'timeStamp'].min()
    funders_addresses = df_all.loc[df_all['timeStamp'] < min_timestamp, 'from'].unique()

    df_funders = pd.DataFrame(funders_addresses, columns=['address'])
    df_funders['blockChain'] = 'bsc'
    df_funders['tag'] = 'funder'

    # Unifying tags
    df_addresses = pd.concat([df_addresses, df_funders]).drop_duplicates().reset_index(drop=True)

    # Insert tags in SQLite
    cursor = connection.cursor()
    insert_tag = 'INSERT OR IGNORE INTO t_tags (address, blockChain, tag) VALUES (?, ?, ?)'
    cursor.executemany(insert_tag, df_addresses.to_records(index=False))
    connection.commit()

    # Store trxs Funders
    funders = df_funders['address'].tolist()
    df_t_f = df_t.loc[(df_t['to'] == address) & 
                      (df_t['from'].isin(funders)) & 
                      (df_t['timeStamp'] < min_timestamp)].assign(
                              type='transaction').assign(blockChain='bsc').assign(tokenDecimal=18).assign(tokenSymbol='BNB').assign(tokenName='BNB')[[
                                  'blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                  'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName']]
    df_i_f = df_i.loc[(df_i['to'] == address) & 
                      (df_i['from'].isin(funders)) & 
                      (df_i['timeStamp'] < min_timestamp)].assign(
                              type='internal').assign(blockChain='bsc').assign(tokenDecimal=18).assign(tokenSymbol='BNB').assign(tokenName='BNB')[[
                                  'blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                  'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName']]
    df_f_f = df_f.loc[(df_f['to'] == address) & 
                      (df_f['from'].isin(funders)) & 
                      (df_f['timeStamp'] < min_timestamp)].assign(
                              type='transfer').assign(blockChain='bsc')[[
                                  'blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                  'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName']]
    # INFO: Neccesary rename to avoid add columns to funders
    df_n.rename(columns={"tokenID": "value"}, inplace=True)
    df_n_f = df_n.loc[(df_n['to'] == address) & 
                      (df_n['from'].isin(funders)) & 
                      (df_n['timeStamp'] < min_timestamp)].assign(
                              type='nfts').assign(blockChain='bsc')[[
                                  'blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
                                  'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName']]
    # INFO: There aren't multitoken transactions
    # df_m.rename(columns={"tokenID": "value"}, inplace=True)
    # df_m.rename(columns={"tokenValue": "tokenDecimal"}, inplace=True)
    # df_m_f = df_m.loc[(df_m['to'] == address) & 
    #                   (df_m['from'].isin(funders)) & 
    #                   (df_m['timeStamp'] < min_timestamp)].assign(
    #                           type='nfts').assign(blockChain='eth')[[
    #                               'blockChain', 'blockNumber', 'type', 'timeStamp','hash', 'from', 'to', 
    #                               'value', 'input', 'contractAddress', 'tokenDecimal', 'tokenSymbol', 'tokenName']]

    df_funders_trxs = pd.concat([df_t_f, df_i_f, df_f_f, df_n_f])

    # Insert tags in SQLite
    cursor = connection.cursor()
    insert_funders = """INSERT OR IGNORE INTO t_funders_creators 
        (blockChain, blockNumber, type, timeStamp, hash, `from`, `to`, value, input, contractAddress, tokenDecimal, tokenSymbol, tokenName) 
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""
    cursor.executemany(insert_funders, df_funders_trxs.to_records(index=False))
    connection.commit()


def get_trx_from_addresses_opt(conn, address_central):

    # INFO: address_central is
    # ('bsc', '0x7f3acf451e372f517b45f9d2ee0e42e31bc5e53e', 'central')
    # For future Multichain (?)
    
    logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
    logger.debug(f"+ Address: {address_central}")
    logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")

    address_central = address_central[1]

    nodes = []
    nodes_list = []
    links = []
    stat_tot = 0
    stat_trx = 0
    stat_int = 0
    stat_tra = 0
    stat_err = 0
    stat_con = 0
    stat_wal = 0
    # stat_coo = 0  # TODO: Contract owned
    # max_qty = 0

    # INFO: Tagging
    df_tags = pd.read_sql_query("SELECT address, tag FROM t_tags", conn)
    tags_grouped = df_tags.groupby('address')['tag'].apply(list).reset_index(name='tags')
    tags_dict = pd.Series(tags_grouped.tags.values,index=tags_grouped.address).to_dict()

    # INFO: Labels
    df_labels = pd.read_sql_query("SELECT * FROM t_labels WHERE blockChain = 'ethereum'", conn)  # TODO: Multichain
    labels_dict = df_labels.set_index('address').to_dict('index')

    # stat_coo = 
    # stat_con = len(json_tags) - stat_coo

    # TODO: 
    # - Isolate contract creation trx
    # - Join query with labels
    # - More info in links

    # INFO: Get all Trx, Transfers and internals
    query = """
        SELECT blockChain, type, hash, `from`, `to`, value, contractAddress, symbol, name, decimal, valConv, timeStamp, isError
        FROM (
            SELECT blockChain, 'transaction' as 'type', hash, `from`, `to`, value, 
                contractAddress, 'BNB' as 'symbol', 'BNB' as 'name', 18 as 'decimal', value / POWER(10, 18) as valConv, timeStamp, isError
            FROM t_transactions
            UNION ALL
            SELECT blockChain, 'internals', hash, `from`, `to`, value, 
                contractAddress, 'BNB', 'BNB', 18, value / POWER(10, 18), timeStamp, isError
            FROM t_internals
            UNION ALL
            SELECT blockChain, 'transfers', hash, `from`, `to`, value, 
                contractAddress, tokenSymbol, tokenName, tokenDecimal, value / POWER(10, tokenDecimal), timeStamp, 0
            FROM t_transfers
        ) AS combined
        ORDER BY timeStamp ASC
    """
    df_all = pd.read_sql_query(query, conn)

    # INFO: Convert to datetime
    df_all['timeStamp'] = pd.to_datetime(df_all['timeStamp'], unit='s')
    stat_err = len(df_all[df_all['isError'] != 0])
    df_all = df_all[df_all['isError'] == 0]

    nodes = {}
    links = {}

    for _, row in df_all.iterrows():
        from_address = row['from']
        to_address = row['to']
        symbol = row['symbol']
        value = float(row['valConv'])

        for address in [from_address, to_address]:
            if address not in nodes:
                tag = tags_dict.get(address, [])  # Get tag
                label = labels_dict.get(address, [])  # Get label
                nodes[address] = {
                    "id": address, 
                    "address": address,
                    # "tag": [tag] if tag else [],
                    "tag": tag,
                    "label": label,
                    "blockchain": "bsc",
                    "token": "ETH"
                    # "trx_in": {},
                    # "qty_in": 0,
                    # "trx_out": {},
                    # "qty_out": 0
                }

        # HACK: Perhaps we need trx_in, trx_out, qty_in, qty_out for bubbles in the future

        # Update trx_out and qty_out to 'from', trx_in and qty_in to 'to'
        # nodes[from_address]['trx_out'] += float(row['value'])
        # nodes[from_address]['qty_out'] += 1
        # nodes[to_address]['trx_in'] += float(row['value'])
        # nodes[to_address]['qty_in'] += 1

        # Update trx_out
        # if symbol in nodes[from_address]['trx_out']:
        #     nodes[from_address]['trx_out'][symbol] += value
        # else:
        #     nodes[from_address]['trx_out'][symbol] = value
        # nodes[from_address]['qty_out'] += 1
        # Update trx_in
        # if symbol in nodes[to_address]['trx_in']:
        #     nodes[to_address]['trx_in'][symbol] += value
        # else:
        #     nodes[to_address]['trx_in'][symbol] = value
        # nodes[to_address]['qty_in'] += 1

        # # Links
        # link_key = f"{from_address}->{to_address}"
        # if link_key in links:
        #     links[link_key]["value"] += float(row["value"])
        #     links[link_key]["qty"] += 1
        # else:
        #     links[link_key] = {"source": from_address, "target": to_address, "value": float(row["value"]), "qty": 1}

        # Links
        link_key = f"{from_address}->{to_address}"
        if link_key not in links:
            links[link_key] = {"source": from_address, "target": to_address, "detail": {}, "qty": 0}
        if symbol in links[link_key]["detail"]:
            links[link_key]["detail"][symbol]["sum"] += value
            links[link_key]["detail"][symbol]["count"] += 1
        else:
            links[link_key]["detail"][symbol] = {"sum": value, "count": 1}
        links[link_key]["qty"] += 1


    nodes_list = list(nodes.values())
    links_list = list(links.values())

    transactions = {"nodes": nodes_list, "links": links_list}

    # list_trans = df_all[(df_all['from'] == address_central) | (df_all['to'] == address_central)].to_json(orient = "records")  # FIX: Add contractAddress ??
    df_list = df_all.loc[(df_all["from"] == address_central) | (df_all["to"] == address_central)]
    list_trans = df_list.assign(timeStamp=epoch_ms(df_list["timeStamp"])).to_json(orient = "records")

    stat_trx = len(df_all[df_all['type'] == 'transaction'])
    stat_int = len(df_all[df_all['type'] == 'internals'])
    stat_tra = len(df_all[df_all['type'] == 'transfers'])
    stat_tot = len(df_all)
    stat_wal = len(df_tags[df_tags['tag'] == 'wallet'])
    stat_con = len(df_tags[df_tags['tag'] == 'contract'])
    # TODO: Stat of wallets and contracts

    stat = {"stat_trx": int(stat_trx), "stat_int": int(stat_int), 
            "stat_tra": int(stat_tra), "stat_wal": int(stat_wal),
            "stat_tot": int(stat_tot), "stat_con": int(stat_con), 
            "stat_err": int(stat_err), "stat_coo": int(stat_con)}  # FIX: repeating stat_con in stat_coo

    return {"transactions": transactions, "list": list_trans, "stat": stat}


def get_balance_and_gas(conn, address_central, type, key):
    address_central = address_central[1]

    if (type == 'wallet'):
        # INFO: Get all Trx, Transfers and internals balance
        query = """
            SELECT 
                blockChain,
                :address AS address,
                token,
                tokenName,
                SUM(
                    CASE 
                        WHEN "From" = :address THEN -value / POWER(10, SymbolDecimal)
                        WHEN "To" = :address THEN value / POWER(10, SymbolDecimal)
                        ELSE 0
                    END
                ) AS balance
            FROM 
                (
                SELECT blockChain, 'transaction', hash, `from`, `to`, value, contractAddress, 'BNB' as 'token', 'BNB' as 'tokenName', 18 as 'SymbolDecimal', timeStamp, isError
                FROM t_transactions
                UNION 
                SELECT blockChain, 'internals', hash, `from`, `to`, value, contractAddress, 'BNB',  'BNB', 18 as 'SymbolDecimal', timeStamp, isError
                FROM t_internals
                UNION 
                SELECT blockChain, 'transfers', hash, `from`, `to`, value, contractAddress, tokenSymbol, tokenName, tokenDecimal, timeStamp, 0
                FROM t_transfers
                ) AS balance_temp
            WHERE 
                "isError" = 0 AND
                "blockChain" = 'bsc' AND
                ("From" = :address OR "To" = :address)
            GROUP BY 
                token;
        """
        # df_balance = pd.read_sql_query(query, conn).to_json(orient = "records")
        df_balance = pd.read_sql_query(query, conn, params={"address": address_central})

        # INFO: Get Gas
        query = """
            SELECT 
                SUM(gasPrice * gasUsed * 1e-18) as "Gas"
            FROM t_transactions
            WHERE 
                "isError" = 0 AND
                "blockChain" = 'bsc' AND
                "From" = :address
        """
        cursor = conn.cursor()
        cursor.execute(query, {"address": address_central})
        gas = cursor.fetchone()[0]

        # Get index of ETH row
        index = df_balance.index[df_balance['token'] == 'BNB'].tolist()
        balance = df_balance[df_balance['token'] == 'BNB']

        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")
        logger.debug(f"+ Balance: {balance}")
        logger.debug("++++++++++++++++++++++++++++++++++++++++++++++++++++")

        if (balance.loc[index[0], 'balance'] - gas) >= 0:
            balance.loc[index[0], 'balance'] -= gas
        else:
            balance.loc[index[0], 'balance'] = 0

        # balance.loc[index, 'balance'] -= gas
        # if (balance.loc[index, 'balance'] < 0):
        #     balance.loc[index, 'balance'] = 0.0
        balance = json.loads(balance[balance['token'] == 'BNB'].to_json(orient = "records"))

        # Remove row from tokens
        df_balance.drop(index, inplace=True)
        tokens = json.loads(df_balance.to_json(orient = "records"))

        return {"balance": balance, "tokens": tokens, "gas": gas}

    else:
        # INFO: Get balance of contract
        url = api_client.explorer_url(
            api_client.BSC_CHAIN_ID, module="account", action="balance", address=address_central, tag="latest", apikey=key
        )
        logger.debug(f"BALANCE BSC URL: {api_client.redact(url)}")
        try:
            response = api_client.api_get(url)
            json_object = response.json()['result']
            logger.debug(f"BALANCE: {json_object}")
            # print(f"BALANCE: {json_object}")
            balance  = [{"blockChain": "bsc", "balance": int(json_object) / 1e18, "token": "BNB", "tokenName": "BNB"}]
        except (api_client.requests.RequestException, ValueError, KeyError, TypeError) as error:
            # INFO: Explorer down or answering an error (e.g. invalid key), the stream goes on without balance
            logger.warning("Balance not available: %s", api_client.redact(repr(error)))
            return {"balance": [], "tokens": [], "gas": [], "warning": "Balance not available"}
        # TODO: Use scrapping to get all of tokens balance

        return {"balance": balance, "tokens": [], "gas": []}


def get_funders_creators(conn, address_central):
    address_central = address_central[1]

    # INFO: Get Funders
    query = "SELECT * FROM t_funders_creators WHERE blockChain = 'bsc' AND `to` = ?;"
    df_funders_creators = pd.read_sql_query(query, conn, params=(address_central,)).to_json(orient = "records")

    return {"funders": df_funders_creators}


def get_tags_labels(conn, address_central):
    address_central = address_central[1]

    # PERF: I think that need to remove the blockchain condition

    # INFO: Get Tags
    query = "SELECT * FROM t_tags WHERE blockChain = 'bsc' and address = ?;"
    df_tags = json.loads(pd.read_sql_query(query, conn, params=(address_central,)).to_json(orient = "records"))

    # INFO: Get Labels
    query = "SELECT * FROM t_labels WHERE blockChain = 'binance' and address = ?;"
    df_labels = json.loads(pd.read_sql_query(query, conn, params=(address_central,)).to_json(orient = "records"))

    return {"tags": df_tags, "labels": df_labels}

