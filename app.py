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

import os
import errno
import sys
import yaml
import json

import inspect
import contextlib
import fcntl
import threading

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

import argparse
import multiprocessing
import http.server
import socketserver

from termcolor import colored
import coloredlogs, logging

from core import misc
from core import api_client
from core import eth
from core import bsc
from core import onchain_messages
from core import created_contracts
from core import decisions
from core import decision_log
from core import balances
from core import risk_flows
from core import calls
from core import patterns
from core import address_kind_verify
from core import case_links, cases
from core import timeline

DEFAULT_FRONT_ORIGINS = ["http://127.0.0.1:4200"]


def front_origins():
    # INFO: Comma separated TRACKENN_FRONT_ORIGINS (e.g. the nginx origin in Docker), default 127.0.0.1:4200
    #       "*" is dropped: Starlette would open CORS to every site. Browsers send Origin without a trailing slash
    raw = os.environ.get("TRACKENN_FRONT_ORIGINS", "")
    origins = [origin.strip().rstrip("/") for origin in raw.split(",")]
    origins = [origin for origin in origins if origin and origin != "*"]
    return origins or list(DEFAULT_FRONT_ORIGINS)


FRONT_ORIGINS = front_origins()

app = FastAPI(title="trackenn", version=__version__)
app.state.config = None
app.state.config_path = './config.yaml'
app.add_middleware(
    CORSMiddleware,
    allow_origins=FRONT_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)

log_format = '%(asctime)s %(name)-10s %(lineno)-6d %(levelname)-7s %(message)s'
logging.basicConfig(level=logging.DEBUG, format=log_format)
logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)
coloredlogs.install(level='DEBUG', fmt=log_format, logger=logger)
# logger.propagate = False  # INFO: To prevent duplicates with uvicorn

def process_context():
    # INFO: Python 3.14 defaults to forkserver on Linux, its children cannot load API_Server/httpServer
    #       from the frozen (cx_Freeze) __main__. fork keeps them; Windows keeps spawn + freeze_support
    if sys.platform.startswith('linux'):
        return multiprocessing.get_context('fork')
    return multiprocessing.get_context()


def API_Server(ip='127.0.0.1', port=5000, config=None, env="prod"):
    app.state.config = config
    logger.info(f"API ready...{env}")
    if (env == "prod"):
        level = (config or {}).get('level', 'info')
        uvicorn.run(app, host=ip, port=port, log_level=str(level).lower())
    else:
        uvicorn.run(app, host=ip, port=port, log_level="debug")


class Handler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        # INFO: front_dir() is cwd-independent (code dir in source runs, executable dir when frozen)
        super().__init__(*args, directory=misc.front_dir(), **kwargs)


def httpServer(ip='127.0.0.1'):
    PORT = 4200
    front_path = misc.front_dir()
    if not os.path.isfile(os.path.join(front_path, 'index.html')):
        # INFO: A missing front must not look like a crash or a silent 404 wall; the API
        #       process is independent and keeps running, only this static server stops
        logger.error(f"Front not found at {front_path} (missing index.html).")
        logger.error("Run 'just front' to download the web UI, or build it from the front repo. "
                      "The API keeps running without it.")
        return

    logger.info("HTTPD ready...")
    logger.info("")
    logger.info("===================================================")
    logger.info(f"  Data Visualization Web on http://{ip}:{PORT}")
    logger.info("===================================================\n")
    with socketserver.TCPServer((ip, PORT), Handler) as httpd_server:
        httpd_server.serve_forever()


def load_config(path='./config.yaml'):
    # INFO: safe_load, config must not be able to build python objects
    try:
        with open(path) as file:
            config = yaml.safe_load(file)
    except FileNotFoundError:
        sys.exit(f"Config file {path} not found, copy config.example.yaml to config.yaml and set your API keys")

    # INFO: TRACKENN_DB_DIR keeps the DB out of the code folder (the Docker volume /app/db)
    db_dir = os.environ.get("TRACKENN_DB_DIR", "").strip()
    if db_dir and not os.path.isabs(config['dbname']):
        config['dbname'] = os.path.join(db_dir, config['dbname'])
    return config


def query_params(request):
    # INFO: Keep first value of repeated keys (same as Flask request.args.to_dict())
    params = {}
    for key, value in request.query_params.multi_items():
        params.setdefault(key, value)
    return params


def get_config(request):
    # INFO: Copy per request, the shared config must not be mutated by handlers
    return dict(request.app.state.config)


def get_filters(params):
    filters_json = params.get('filters')
    if filters_json:
        try:
            return json.loads(filters_json)
        except json.JSONDecodeError:
            # INFO: client input, answer 400 instead of an unhandled 500 (T4.11)
            raise HTTPException(status_code=400, detail="Invalid 'filters' JSON")
    return {"filter": False}


def require_params(params, names):
    # INFO: missing required query params answered 500 (KeyError) before (T4.15)
    missing = [name for name in names if not params.get(name)]
    if missing:
        raise HTTPException(status_code=400,
                            detail=f"Missing required parameter(s): {', '.join(missing)}")


def dev_routes_enabled():
    # INFO: dev-only routes stay hidden (404) unless explicitly enabled (T4.12)
    return os.environ.get("TRACKENN_DEV_ROUTES", "").strip() == "1"


# INFO: Streams (init and collections) running now; /reset_db refuses while any runs,
#       deleting the DB under an open connection lost a collection on 2026-12-02. The
#       in-process counter alone misses streams from another backend process on the
#       same DB file, so every active stream also holds a POSIX advisory shared lock
#       (flock) on a lock file next to the DB; /reset_db tries a non-blocking exclusive
#       lock on the same file, which fails while any process (this one or another) holds
#       the shared lock. The lock file itself is never deleted by reset.
_streams_lock = threading.Lock()
_streams = 0


def streams_running():
    return _streams


def stream_lock_path(dbname):
    return f"{dbname}.streams"


def _open_stream_lock(dbname=None):
    """The cross-process lock is best effort: without a config or a writable DB directory
    the in-process counter still guards this backend, and the stream must not fail for it."""
    if dbname is None:
        dbname = (getattr(app.state, 'config', None) or {}).get('dbname')
    if not dbname:
        return None
    try:
        return os.open(stream_lock_path(dbname), os.O_CREAT | os.O_RDWR, 0o644)
    except OSError as error:
        logger.warning("Stream lock file unavailable, only this process is guarded: %s", error)
        return None


@contextlib.contextmanager
def active_stream():
    global _streams
    with _streams_lock:
        _streams += 1
    fd = None
    try:
        fd = _open_stream_lock()
        if fd is not None:
            fcntl.flock(fd, fcntl.LOCK_SH)
        yield
    finally:
        if fd is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
        with _streams_lock:
            _streams -= 1


def tracked(generator):
    """Turn an unhandled error into a final error event (API keys masked): a dropped
    connection makes EventSource retry silently."""
    try:
        yield from generator
    except Exception as error:
        logger.exception("Stream failed")
        message = api_client.redact(f"Error: {error}")
        data = json.dumps({"msg": message, "end": True, "error": True, "content": {}})
        yield f"data:{data}\n\n"


class TrackedStreamingResponse(StreamingResponse):
    """Counts as active for as long as the response runs. On a client disconnect Starlette
    abandons the worker thread and the generator never resumes, so the count follows the
    response task (whose finally always runs), never the generator's own cleanup."""

    async def __call__(self, scope, receive, send):
        with active_stream():
            await super().__call__(scope, receive, send)


def event_stream(generator):
    return TrackedStreamingResponse(tracked(generator), media_type='text/event-stream')


def test_response(data):
    if inspect.isgenerator(data):
        return event_stream(data)
    return JSONResponse(data)


@app.get('/recreatedb')  # NOTE: Used to test cases
def recreatedb(request: Request):
    if not dev_routes_enabled():
        raise HTTPException(status_code=404)
    params = query_params(request)
    params['config'] = get_config(request)
    data = eth.recreate_db(params)
    return test_response(data)


@app.get('/internal-test-1')  # NOTE: Used to test cases
def internal_test_1(request: Request):
    if not dev_routes_enabled():
        raise HTTPException(status_code=404)
    params = query_params(request)
    params['config'] = get_config(request)
    data = eth.test_function_1(params)
    return test_response(data)


@app.get('/internal-test-2')  # NOTE: Used to test cases
def internal_test_2(request: Request):
    if not dev_routes_enabled():
        raise HTTPException(status_code=404)
    params = query_params(request)
    params['config'] = get_config(request)
    data = eth.test_function_2(params)
    return test_response(data)


@app.get('/stream-data-checking')
def get_data_checking(request: Request):
    params = query_params(request)
    config = get_config(request)
    require_params(params, ('action',))
    if params['action'] == 'reset':
        # INFO: Deleting the DB is a side effect, GET (EventSource) must not do it
        return JSONResponse({"msg": "Unsupported action 'reset', use POST /reset_db to delete the database",
                             "end": True, "error": True, "content": {}}, status_code=400)
    config['action'] = params['action']
    config['graph'] = params.get('graph', "Star")
    config['filters'] = get_filters(params)
    logger.debug(f"PARAM: {api_client.public_params(config)}")

    return event_stream(misc.event_stream_checking(config))


@app.get('/stream-data-info')
def get_data_info(request: Request):
    params = query_params(request)
    require_params(params, ('address', 'network'))
    params['config'] = get_config(request)
    params['filters'] = get_filters(params)
    # INFO: same default as /stream-data-checking; a missing graph crashed the
    #       stream with KeyError('graph') further down (T4.15)
    params['graph'] = params.get('graph', "Star")
    logger.debug(f"PARAM: {api_client.public_params(params)}")

    if (params['network'] == 'bsc'):
        return event_stream(bsc.event_stream_bsc(params))
    else:
        return event_stream(eth.event_stream_ether(params))


MAX_MESSAGES_LIMIT = 1000


def _parse_positive_int(raw, name, *, minimum):
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail=f"Invalid '{name}' value") from None
    if value < minimum:
        raise HTTPException(status_code=400, detail=f"Invalid '{name}' value")
    return value


def parse_messages_pagination(params):
    # INFO: limit/offset only build the {total, limit, offset, items} envelope when at least
    #       one of them is given, so /messages keeps answering the plain list otherwise (C5)
    raw_limit = params.get('limit')
    raw_offset = params.get('offset')
    if raw_limit is None and raw_offset is None:
        return None, None, False
    limit = None if raw_limit is None else _parse_positive_int(raw_limit, 'limit', minimum=1)
    if limit is not None and limit > MAX_MESSAGES_LIMIT:
        raise HTTPException(status_code=400, detail=f"Invalid 'limit' value: must be <= {MAX_MESSAGES_LIMIT}")
    offset = 0 if raw_offset is None else _parse_positive_int(raw_offset, 'offset', minimum=0)
    return limit, offset, True


@app.get('/messages')
def get_messages(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = params.get('network', 'eth')
    config = get_config(request)
    group = params.get('group', 'false').lower() == 'true'
    limit, offset, paginate = parse_messages_pagination(params)
    try:
        messages, skipped = onchain_messages.get_messages_and_skipped(config['dbname'], params['address'], network)
    except decisions.DatabaseUnreadable:
        # INFO: the sqlite text is internal detail; get_messages already logged it
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    if skipped:
        decision = decisions.make(
            "non_message_skipped", params['address'],
            f"MIN_MESSAGE_LENGTH={onchain_messages.MIN_MESSAGE_LENGTH}, "
            f"MIN_PRINTABLE_RATIO={onchain_messages.MIN_PRINTABLE_RATIO}",
            f"{skipped} transactions were not shown because their input is not readable text",
            {"skipped": skipped, "shown": len(messages)})
        decisions.persist(config['dbname'], '/messages', params['address'], network, [decision])

    items = onchain_messages.group_messages(messages) if group else messages
    if not paginate:
        return JSONResponse(items)

    total = len(items)
    start = offset or 0
    page = items[start:start + limit] if limit is not None else items[start:]
    return JSONResponse({"total": total, "limit": limit, "offset": offset, "items": page})


@app.get('/decisions')
def get_decisions(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = params.get('network', 'eth')
    config = get_config(request)
    try:
        result = decision_log.get_decisions(
            config['dbname'], params['address'], network, endpoint=params.get('endpoint'))
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    return JSONResponse(result)


@app.get('/created-contracts')
def get_created_contracts(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = params.get('network', 'eth')
    config = get_config(request)
    chainid = api_client.BSC_CHAIN_ID if network == 'bsc' else api_client.ETH_CHAIN_ID
    key = config['bscscan'] if network == 'bsc' else config['ethscan']
    refresh = params.get('refresh', 'false').lower() == 'true'
    cache_only_raw = params.get('cache_only', 'false').lower()
    if cache_only_raw not in ('true', 'false'):
        raise HTTPException(status_code=400, detail="Invalid 'cache_only' value: use true or false")
    if cache_only_raw == 'true':
        # INFO: a read of a previous lookup: zero calls, and its decisions were persisted then
        result = created_contracts.get_created_contracts(
            config['dbname'], params['address'], network, chainid, key, cache_only=True)
        return JSONResponse({'address': params['address'], **result})
    max_calls = created_contracts.DEFAULT_MAX_CALLS
    if params.get('max_calls'):
        try:
            max_calls = int(params['max_calls'])
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid 'max_calls' value")
    result = created_contracts.get_created_contracts(
        config['dbname'], params['address'], network, chainid, key, refresh=refresh, max_calls=max_calls)
    decisions.persist(config['dbname'], '/created-contracts', params['address'], network, result['decisions'])
    return JSONResponse({'address': params['address'], **result})


def parse_network(params):
    network = params.get('network', 'eth')
    if network not in ('eth', 'bsc'):
        raise HTTPException(status_code=400, detail="Invalid 'network' value: use eth or bsc")
    return network


@app.get('/balances')
def get_balances(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = parse_network(params)
    config = get_config(request)
    onchain = params.get('onchain', 'false').lower() == 'true'
    max_calls = balances.DEFAULT_MAX_CALLS
    if params.get('max_calls'):
        max_calls = _parse_positive_int(params['max_calls'], 'max_calls', minimum=1)
    chainid = api_client.BSC_CHAIN_ID if network == 'bsc' else api_client.ETH_CHAIN_ID
    key = config['bscscan'] if network == 'bsc' else config['ethscan']
    try:
        result = balances.get_balances(config['dbname'], params['address'], network, onchain=onchain,
                                       chainid=chainid, key=key, max_calls=max_calls)
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    return JSONResponse(result)


@app.get('/risk-flows')
def get_risk_flows(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = parse_network(params)
    config = get_config(request)
    try:
        result = risk_flows.get_risk_flows(config['dbname'], params['address'], network)
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    return JSONResponse(result)


@app.get('/calls')
def get_calls(request: Request):
    params = query_params(request)
    address, tx_hash = params.get('address'), params.get('hash')
    if not address and not tx_hash:
        raise HTTPException(status_code=400, detail="Missing required parameter(s): address or hash")
    network = parse_network(params)
    config = get_config(request)
    max_calls = calls.DEFAULT_MAX_CALLS
    if params.get('max_calls'):
        max_calls = _parse_positive_int(params['max_calls'], 'max_calls', minimum=1)
    chainid = api_client.BSC_CHAIN_ID if network == 'bsc' else api_client.ETH_CHAIN_ID
    key = config['bscscan'] if network == 'bsc' else config['ethscan']
    try:
        result = calls.get_calls(config['dbname'], network, chainid=chainid, key=key, address=address,
                                 tx_hash=tx_hash, max_calls=max_calls)
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    scope = address or tx_hash
    decisions.persist(config['dbname'], '/calls', scope, network, result['decisions'])
    return JSONResponse({'address': address, 'hash': tx_hash, **result})


@app.get('/patterns')
def get_patterns(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = parse_network(params)
    config = get_config(request)
    order_raw = params.get('order', 'false').lower()
    if order_raw not in ('true', 'false'):
        raise HTTPException(status_code=400, detail="Invalid 'order' value: use true or false")
    order = order_raw == 'true'
    max_calls = patterns.DEFAULT_MAX_CALLS
    if params.get('max_calls'):
        max_calls = _parse_positive_int(params['max_calls'], 'max_calls', minimum=1)
    chainid = api_client.BSC_CHAIN_ID if network == 'bsc' else api_client.ETH_CHAIN_ID
    # INFO: the explorer key is only read when a call can happen (order=true)
    key = config.get('bscscan' if network == 'bsc' else 'ethscan') if order else None
    try:
        result = patterns.get_patterns(config['dbname'], params['address'], network, order=order,
                                       chainid=chainid, key=key, max_calls=max_calls)
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    return JSONResponse(result)


@app.get('/address-kind')
def get_address_kind(request: Request):
    params = query_params(request)
    require_params(params, ('address',))
    network = params.get('network', 'eth')
    if network != 'eth':
        raise HTTPException(status_code=400, detail="Invalid 'network' value: use eth")
    config = get_config(request)
    verify = params.get('verify', 'false').lower() == 'true'
    if not verify:
        try:
            result = address_kind_verify.get_report(config['dbname'], network)
        except decisions.DatabaseUnreadable:
            raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
        return JSONResponse({'address': params['address'], **result})

    max_addresses = address_kind_verify.DEFAULT_MAX_UNKNOWN
    if params.get('max'):
        max_addresses = _parse_positive_int(params['max'], 'max', minimum=1)
    chainid = api_client.ETH_CHAIN_ID
    key = config['ethscan']
    with active_stream():
        try:
            result = address_kind_verify.verify_unknown(
                config['dbname'], network, chainid, key, max_addresses=max_addresses)
        except decisions.DatabaseUnreadable:
            raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    decisions.persist(config['dbname'], address_kind_verify.ENDPOINT, params['address'], network, result['decisions'])
    return JSONResponse({'address': params['address'], **result})


@app.post('/cases')
async def post_case(request: Request):
    content_type = request.headers.get('content-type', '')
    raw = await request.body()
    try:
        if 'application/yaml' in content_type:
            body = yaml.safe_load(raw)
        else:
            body = json.loads(raw)
    except (yaml.YAMLError, json.JSONDecodeError, UnicodeDecodeError):
        raise HTTPException(status_code=400, detail="Invalid case body") from None

    try:
        case = cases.validate_case(body)
    except cases.CaseValidationError as error:
        raise HTTPException(status_code=400, detail=str(error)) from None

    config = get_config(request)
    try:
        stored = cases.store_case(config['dbname'], case)
    except cases.CaseAlreadyExists:
        raise HTTPException(status_code=409, detail="Case already exists") from None
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    return JSONResponse(stored, status_code=201)


@app.get('/cases')
def get_cases(request: Request):
    config = get_config(request)
    try:
        result = cases.list_cases(config['dbname'])
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    return JSONResponse(result)


@app.get('/cases/{name}')
def get_case(name: str, request: Request):
    config = get_config(request)
    try:
        result = cases.get_case(config['dbname'], name)
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    if result is None:
        raise HTTPException(status_code=404, detail="Case not found")
    return JSONResponse(result)


@app.get('/cases/{name}/links')
def get_case_links(name: str, request: Request):
    config = get_config(request)
    try:
        result = case_links.get_links(config['dbname'], name)
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    if result is None:
        raise HTTPException(status_code=404, detail="Case not found")
    return JSONResponse(result)


def _parse_kinds(params):
    raw = params.get('kinds')
    if raw is None:
        return None
    return [kind.strip() for kind in raw.split(',') if kind.strip()]


@app.get('/cases/{name}/timeline')
def get_case_timeline(name: str, request: Request):
    params = query_params(request)
    config = get_config(request)
    kinds = _parse_kinds(params)
    limit, offset, paginate = parse_messages_pagination(params)
    try:
        result = timeline.get_timeline(config['dbname'], name, kinds=kinds)
    except timeline.InvalidKinds as error:
        raise HTTPException(status_code=400, detail=str(error)) from None
    except decisions.DatabaseUnreadable:
        raise HTTPException(status_code=503, detail="Investigation database could not be read") from None
    if result is None:
        raise HTTPException(status_code=404, detail="Case not found")

    if not paginate:
        return JSONResponse({"case": result["case"], "events": result["events"],
                             "decisions": result["decisions"]})

    items = result["events"]
    total = len(items)
    start = offset or 0
    page = items[start:start + limit] if limit is not None else items[start:]
    return JSONResponse({"total": total, "limit": limit, "offset": offset, "items": page})


@app.get('/download_db')
def download_investigation(request: Request):
    # HACK: Multiuser?
    file_path = get_config(request)['dbname']
    return FileResponse(file_path, filename=os.path.basename(file_path))


@app.post('/reset_db')
def reset_investigation(request: Request):
    # INFO: A cross-site <form method=post> is a simple request, CORS alone does not stop its side effects
    origin = request.headers.get('origin')
    if origin is not None and origin not in FRONT_ORIGINS:
        return JSONResponse({"msg": "Origin not allowed", "deleted": False, "error": True}, status_code=403)

    # INFO: Check and delete under the same lock a stream takes to start, so none starts in between.
    # The in-process counter only sees this process' own streams; the exclusive attempt on the
    # shared stream lock file also refuses while another backend process has one running.
    dbname = get_config(request)['dbname']
    with _streams_lock:
        if _streams:
            return JSONResponse({"msg": "An investigation is loading, wait for it to finish before resetting",
                                 "deleted": False, "error": True}, status_code=409)

        fd = _open_stream_lock(dbname)
        try:
            if fd is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return JSONResponse({"msg": "An investigation is loading, wait for it to finish before resetting",
                                         "deleted": False, "error": True}, status_code=409)

            # HACK: Multiuser?
            result = misc.reset_db(dbname)
        finally:
            if fd is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
    return JSONResponse(result, status_code=500 if result['error'] else 200)


@app.get('/config/keys')
def get_explorer_keys(request: Request):
    # INFO: Never answer the key value itself, only whether one is configured
    config = get_config(request)
    return JSONResponse({
        "ethscan": bool(config.get('ethscan')),
        "bscscan": bool(config.get('bscscan')),
    })


@app.post('/config/keys')
async def set_explorer_keys(request: Request):
    body = await request.json()
    updates = {name: str(body[name]).strip() for name in ('ethscan', 'bscscan') if name in body}
    if not updates:
        raise HTTPException(status_code=400, detail="No explorer key given (ethscan, bscscan)")
    blank = [name for name, value in updates.items() if not value]
    if blank:
        raise HTTPException(status_code=400, detail=f"Key(s) must not be blank: {', '.join(blank)}")

    config_path = request.app.state.config_path
    try:
        with open(config_path) as file:
            config = yaml.safe_load(file)
    except (OSError, yaml.YAMLError) as error:
        logger.error("Could not read %s: %s", config_path, error)
        raise HTTPException(status_code=500, detail="config.yaml could not be read") from None
    if not isinstance(config, dict):
        logger.error("Could not read %s: not a mapping", config_path)
        raise HTTPException(status_code=500, detail="config.yaml could not be read")
    config.update(updates)

    # INFO: render before opening for write, so a dump error never truncates the file. The
    #       write stays in place (no temp file + rename): docker-compose bind-mounts this single
    #       file, and a rename onto a bind-mounted file fails
    content = yaml.safe_dump(config)
    try:
        with open(config_path, 'w') as file:
            file.write(content)
    except OSError as error:
        # INFO: a :ro bind mount raises EROFS (plain OSError), chmod raises EACCES/EPERM
        if isinstance(error, PermissionError) or error.errno == errno.EROFS:
            logger.error("Could not write %s: not writable", config_path)
            raise HTTPException(status_code=409, detail=(
                "config.yaml is not writable (read-only mount?); "
                "set the explorer keys in config.yaml on the host and restart")) from None
        logger.error("Could not write %s: %s", config_path, error)
        raise HTTPException(status_code=500, detail="config.yaml could not be written") from None

    # INFO: only after the file holds the new keys, so memory and disk never disagree
    request.app.state.config.update(updates)
    return JSONResponse({
        "ethscan": bool(request.app.state.config.get('ethscan')),
        "bscscan": bool(request.app.state.config.get('bscscan')),
    })


def main(argv=None):
    # INFO: Parse arguments first, --help and bad options must not need config.yaml
    parser = argparse.ArgumentParser()
    parser.add_argument('-i', '--ip', action='store', default='127.0.0.1',
                        help='IP address to bind the API and the front (default 127.0.0.1)')
    # TODO: Port
    parser.add_argument('-e', '--env', choices=["prod", "dev"], 
                        default="prod", help='Environment [dev, prod]')
    parser.add_argument('--api-only', action='store_true',
                        help='Run only the API, without the front server (Docker serves the front with nginx)')

    args = parser.parse_args(argv)
    ip = str(args.ip)
    env = str(args.env)

    # INFO: Read config and keys
    config = load_config()

    # INFO: Define loglevel
    log_format = '%(asctime)s %(name)s %(lineno)d %(levelname)s %(message)s'
    coloredlogs.install(level=config['level'], fmt=log_format, logger=logger)

    # coloredlogs.install(level='INFO')
    # try:
    #     coloredlogs.install(level=config['level'])
    # except Exception:
    #     logger.error("The level parameter is wrong, set to INFO by default")
    #     coloredlogs.install(level='INFO')

    # app.config['config'] = config
    # app.run(host='127.0.0.1', port=5000, debug=True)

    if args.api_only:
        logger.info('Starting API only')
        API_Server(ip=ip, port=5000, config=config, env=env)
    elif (env == "prod"):
        logger.info('Starting PROD servers')
        logger.info("API starting...")
        kwargs_api = {"ip": ip, "port": 5000, "config": config}
        context = process_context()
        API_proc = context.Process(name='API',
                                             target=API_Server,
                                             kwargs=kwargs_api)
        API_proc.daemon = True

        logger.info("HTTPD starting...")
        httpd_proc = context.Process(name='httpd',
                                             target=httpServer,
                                             kwargs={"ip": ip})
        httpd_proc.daemon = True

        API_proc.start()
        httpd_proc.start()
        API_proc.join()
        httpd_proc.join()
    else:
        API_Server(ip, port=5000, env='desa', config=config)


if __name__ == '__main__':

    # INFO: For Windows platform
    if sys.platform == 'win32':
        multiprocessing.freeze_support()

    main()

