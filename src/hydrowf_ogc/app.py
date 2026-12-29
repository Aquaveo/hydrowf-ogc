"""hydrowf-ogc: the OGC API - Processes as a service, pygeoapi's Processes and Jobs on Starlette.

    uvicorn --factory hydrowf_ogc.app:app_from_env --host 0.0.0.0 --port 8000 --proxy-headers

Reads PYGEOAPI_CONFIG like pygeoapi does (the OpenAPI document is generated from it at startup, so it
names the running PYGEOAPI_SERVER_URL, and the processes of that moment), and HYDROWF_OIDC_ISSUER and
HYDROWF_OIDC_AUDIENCE for bearer tokens (hydrowf_core.auth; without an issuer, only the open reads work).
The routes live under the path of server.url (http://<host>/ogc serves /ogc/processes etc.), since
pygeoapi builds every link as server.url + "/processes":

    GET    /  /conformance  /openapi  /processes  /processes/{id}   open: anyone may read the catalogue
                                                                     (/ also says "runner": argo, hpc)
    POST   /processes/{id}/execution                                 a bearer token: the job is theirs
    POST   /drafts  /drafts/execution                                a pipeline never published: described, or run
    GET    /jobs  /jobs/{id}  /jobs/{id}/results                     a bearer token: their jobs only
    GET    /jobs/{id}/credentials                                    read keys for their job's outputs (no-store)
    GET    /jobs/{id}/steps                                          each step's status in their job
    GET    /jobs/{id}/steps/{step}/log[?tail=]                       the end of a step's log in their job
    POST   /jobs/{id}/outputs/{step}/{output}/publish                a kept output as a data source of theirs
    POST   /jobs/{id}/outputs/{step}/{output}/config                 a file output saved as a config of theirs
    POST   /jobs/{id}/resume                                         their job paused at the storage quota
    GET    /datatypes  /data[?type=&owner=me]  /data/{ns}/{name}/{v}  open: public data; their own with a token
    GET    /data/{ns}/{name}/{v}/files/{path}                        a 302 to a presigned GET of that file
    GET    /data/{ns}/{name}/{v}/credentials                         read keys for its location (no-store)
    POST   /data/uploads                                             write keys for a new upload (no-store)
    POST   /data/uploads/{id}/publish                                their upload as a data source of theirs
    DELETE /jobs/{id}

API and its manager are built once, at startup (a bad manager config stops the service there). With a
storage quota, the service also runs the quota's watcher (pause.py) from startup to shutdown.
A request is authenticated before anything else is read; only a POST's body is read at all, counted as
it streams in and refused past MAX_BODY bytes (no header is trusted for its size). Every request
runs pygeoapi's handler in a worker thread, as the token's owner (hydrowf_ogc.caller): the
owner (and the verified token, which the registry is read with) is handed to the thread, not left in a
context variable, because pygeoapi's own Starlette app (loop.run_in_executor) does not carry context
variables into its threads. That is also why this is not pygeoapi.starlette_app with a middleware in
front: it builds its API at import, serves collections, tiles and STAC, and would lose the owner on the
way to the manager.
"""
from __future__ import annotations

import copy
import json
import logging
import re
from contextlib import aclosing, asynccontextmanager
from collections.abc import Callable
from http import HTTPStatus
from urllib.parse import urlparse

import pygeoapi.api as core_api
import pygeoapi.api.processes as processes_api
from pygeoapi.api import API, APIRequest, apply_gzip
from pygeoapi.config import get_config
from pygeoapi.openapi import get_oas
from pygeoapi.process.base import JobNotFoundError, JobResultNotFoundError
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import Route

from hydrowf_core.auth import BearerAuth, bearer_from_env, bearer_token, groups_from
from hydrowf_ogc import catalog
from hydrowf_ogc.caller import acting_as, drafting, owner_from
from hydrowf_ogc.caller import identity as caller_identity
from hydrowf_ogc.credentials import IssuerUnavailable
from hydrowf_ogc.deletes import Undeletable
from hydrowf_ogc import pause
from hydrowf_ogc.manager import LOG_LINES, MAX_LOG_LINES, CredentialsUnavailable, LogsUnavailable, Unpublishable
from hydrowf_ogc.data import BucketUnavailable, NeedsToken, NoData
from hydrowf_ogc.registry import RegistryError
from hydrowf_ogc.uploads import NoUploads

LOGGER = logging.getLogger(__name__)

Result = tuple[dict, int, str | bytes]                 # what pygeoapi's API functions return
ApiFunction = Callable[..., Result]                    # (api, api_request, *path params) -> Result
MAX_BODY = 1024 * 1024                                 # bytes; an execute request is a few hundred


class Unauthorized(Exception):
    """The request may not go on: a 401 with this message. `token_sent`: it carried a bearer token
    that isn't valid for us (RFC 6750's invalid_token), rather than none."""

    def __init__(self, message: str, token_sent: bool = False):
        super().__init__(message)
        self.token_sent = token_sent


def caller_for(authorization: str | None, bearer: BearerAuth | None,
               open_reads: bool) -> tuple[str, frozenset[str]] | None:
    """Who a request acts as: the owner id of its bearer token and the groups it names, or None for an
    anonymous open read.

    `authorization` is the request's Authorization header (None without one), `bearer` the token
    checker (None when bearer tokens are off), `open_reads` whether the route is a catalogue read.
    Raises Unauthorized when the request may not go on. Runs in a worker thread: bearer.claims may
    fetch the issuer's keys.
    """
    token = bearer_token(authorization)
    if token is None:                          # no bearer credential: no header, or another scheme
        if open_reads:
            return None
        raise Unauthorized("Authentication required")
    if bearer is None:                         # bearer tokens are off: no token can be valid
        raise Unauthorized("Invalid bearer token", token_sent=True)
    claims = bearer.claims(token) if token else None    # "Bearer" alone: malformed, never anonymous
    owner = owner_from(claims) if claims else None      # claims is None for any token not valid for us
    if owner is None:
        raise Unauthorized("Invalid bearer token", token_sent=True)
    return owner, groups_from(claims)


def unauthorized(err: Unauthorized) -> JSONResponse:
    challenge = 'Bearer error="invalid_token"' if err.token_sent else "Bearer"
    return JSONResponse({"error": str(err)}, status_code=401, headers={"WWW-Authenticate": challenge})


class BodyTooLarge(Exception):
    """A body past MAX_BODY bytes: a 413."""


MAX_KEEP = 64                                  # step outputs one run may keep


class BadExecution(Exception):
    """An execute body's `keep` that isn't a list of "<step>/<output>" names, or `memo` that isn't a boolean: a 400."""


def execution_object(body: bytes) -> dict:
    """The execute body as a JSON object; {} without one, or for a body that isn't one (pygeoapi answers that
    itself). json.loads takes the raw bytes, so it reads a body that starts with a UTF-8 byte-order mark, which
    pygeoapi refuses itself (it decodes first): such a request is a 400 before anything runs, so the two needn't
    agree on it."""
    try:
        data = json.loads(body) if body else {}
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def keep_from(body: bytes) -> tuple[str, ...]:
    """The execute body's `keep`: the step outputs to keep past the run ("<step>/<output>", at most
    MAX_KEEP). () without one. Whether each names a step's output is render's check (a 400 from the manager)."""
    keep = execution_object(body).get("keep", [])
    if not isinstance(keep, list) or len(keep) > MAX_KEEP or not all(
            isinstance(name, str) and 0 < len(name) <= 128 for name in keep):
        raise BadExecution(f"keep is a list of at most {MAX_KEEP} \"<step>/<output>\" names")
    return tuple(dict.fromkeys(keep))          # in order, each once


def memo_from(body: bytes) -> bool:
    """The execute body's `memo`: false runs every step, reusing no earlier output (hydrowf-core design
    user-data.md 8); true without one."""
    memo = execution_object(body).get("memo", True)
    if not isinstance(memo, bool):
        raise BadExecution("memo is true or false")
    return memo


async def read_body(request: Request) -> bytes:
    """The request's body, counted as it streams in: BodyTooLarge as soon as it passes MAX_BODY.
    Content-Length is not trusted: a chunked body has none, and h11 lets Transfer-Encoding override it."""
    chunks, size = [], 0
    async with aclosing(request.stream()) as stream:    # closed when we stop early, like Starlette's body()
        async for chunk in stream:
            size += len(chunk)
            if size > MAX_BODY:
                raise BodyTooLarge
            chunks.append(chunk)
    return b"".join(chunks)


def to_response(headers: dict, status: int, content: str | bytes | dict) -> Response:
    """pygeoapi's (headers, status, content) as a Starlette response, gzipped when it asked for it."""
    if status != HTTPStatus.NO_CONTENT:                # a 204 has no body, not even gzip's header
        content = apply_gzip(headers, content)
    if isinstance(content, dict):
        response = JSONResponse(content, status_code=status)
    elif headers.get("Content-Type") == "text/html":
        response = HTMLResponse(content, status_code=status)
    else:
        response = Response(content, status_code=status)
    response.headers.update(headers)
    return response


def endpoint(api: API, bearer: BearerAuth | None, functions: dict[str, ApiFunction], open_reads: bool,
             keeps: bool = False):
    """The Starlette endpoint that runs functions[method] for the caller its token names. `keeps`: its POST
    body is an execution's, whose `keep` and `memo` the manager reads (caller.keep, caller.memo)."""
    def call(function: ApiFunction, api_request: APIRequest, args: tuple, who: tuple[str, frozenset[str]] | None,
             token: str | None, keep: tuple[str, ...] = (), memo: bool = True) -> Result:
        if who is None:
            return function(api, api_request, *args)
        with acting_as(who[0], token, keep, who[1], memo):    # set in the worker thread that runs the call
            return function(api, api_request, *args)

    async def handle(request: Request) -> Response:
        authorization = request.headers.get("Authorization")
        try:                                           # first: nothing is read for a caller we refuse
            who = await run_in_threadpool(caller_for, authorization, bearer, open_reads)
        except Unauthorized as err:                    # (a thread: the token check may fetch the issuer's keys)
            return unauthorized(err)
        token = bearer_token(authorization) if who else None      # verified: the registry is read with it
        api_request = APIRequest(request, api.locales)  # not from_starlette: it reads any body, unbounded
        keep: tuple[str, ...] = ()
        memo = True
        if request.method == "POST":                   # execution and publish take a body
            try:
                api_request._data = await read_body(request)  # what from_starlette sets; b"" otherwise
                if keeps:
                    keep, memo = keep_from(api_request._data), memo_from(api_request._data)
            except BodyTooLarge:
                return JSONResponse({"error": f"the body is over {MAX_BODY} bytes"}, status_code=413)
            except BadExecution as err:
                return JSONResponse({"error": str(err)}, status_code=400)
        if not api_request.is_valid():                 # an unsupported ?f= or Accept
            return to_response(*api.get_format_exception(api_request))
        method = "GET" if request.method == "HEAD" else request.method
        args = tuple(request.path_params.values())     # process_id or job_id, in path order
        return to_response(*await run_in_threadpool(call, functions[method], api_request, args, who, token,
                                                    keep, memo))

    return handle


NO_STORE = {"Content-Type": "application/json", "Cache-Control": "no-store"}


def job_credentials(api: API, api_request: APIRequest, job_id: str) -> Result:
    """GET /jobs/{id}/credentials: read keys for the caller's job's outputs (hydrowf_ogc.credentials).
    Not pygeoapi's: it has no such route. The route sets no-store on every answer (no_store)."""
    try:
        return dict(NO_STORE), HTTPStatus.OK, api.manager.get_job_credentials(job_id)
    except (JobNotFoundError, JobResultNotFoundError, CredentialsUnavailable) as err:
        return dict(NO_STORE), HTTPStatus.NOT_FOUND, {"error": str(err)}
    except IssuerUnavailable as err:                   # STS unreachable or refusing
        LOGGER.warning("credentials for %s: %s", job_id, err)
        return dict(NO_STORE), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "read keys can't be issued right now"}


def landing_page(api: API, api_request: APIRequest) -> Result:
    """GET /: pygeoapi's landing page, with "runner": what runs this instance's jobs (argo, hpc), so a client
    (hydrowf-py's OgcRunner) knows which tools it can run here without being told."""
    headers, status, content = core_api.landing_page(api, api_request)
    if status == HTTPStatus.OK and "json" in str(headers.get("Content-Type", "")):     # not ?f=html
        page = json.loads(content) if isinstance(content, (str, bytes)) else dict(content)
        content = json.dumps({**page, "runner": api.manager.runner})
    return headers, status, content


def job_steps(api: API, api_request: APIRequest, job_id: str) -> Result:
    """GET /jobs/{id}/steps: each step's status in the caller's job (ArgoManager.get_job_steps). Not
    pygeoapi's: OGC API - Processes reports a job as a whole. Never cached: it holds the values the caller ran with."""
    headers = dict(NO_STORE)
    try:
        return headers, HTTPStatus.OK, api.manager.get_job_steps(job_id)
    except JobNotFoundError as err:
        return headers, HTTPStatus.NOT_FOUND, {"error": str(err)}


def job_step_log(api: API, api_request: APIRequest, job_id: str, step: str) -> Result:
    """GET /jobs/{id}/steps/{step}/log?tail=N: the end of a step's log in the caller's job
    (ArgoManager.get_step_log), N lines (200; at most 1000). Read again to follow a running step."""
    headers = {"Content-Type": "application/json"}
    try:
        tail = min(max(int(api_request.params.get("tail", LOG_LINES)), 1), MAX_LOG_LINES)
    except ValueError:
        return headers, HTTPStatus.BAD_REQUEST, {"error": "tail is a number of lines"}
    try:
        return dict(NO_STORE), HTTPStatus.OK, api.manager.get_step_log(job_id, step, tail)   # it may hold secrets
    except JobNotFoundError as err:
        return headers, HTTPStatus.NOT_FOUND, {"error": str(err)}
    except LogsUnavailable as err:
        return headers, HTTPStatus.SERVICE_UNAVAILABLE, {"error": str(err)}


def job_publish(api: API, api_request: APIRequest, job_id: str, step: str, output: str) -> Result:
    """POST /jobs/{id}/outputs/{step}/{output}/publish: the caller's kept step output as a data source of theirs
    in hydrowf-registry (ArgoManager.publish_output). Not pygeoapi's. The body names it: {id, version, title,
    description?, visibility?, extent?, tags?}; 201 and the stored entry, or the refusal's status and why."""
    headers = {"Content-Type": "application/json"}
    try:
        request = json.loads(api_request._data or b"{}")
    except ValueError:
        return headers, HTTPStatus.BAD_REQUEST, {"error": "the body is a JSON object"}
    try:
        return headers, HTTPStatus.CREATED, api.manager.publish_output(job_id, step, output, request)
    except JobNotFoundError as err:
        return headers, HTTPStatus.NOT_FOUND, {"error": str(err)}
    except Unpublishable as err:
        message = err.message if isinstance(err.message, dict) else {"error": err.message}
        return headers, err.status, message


def job_save_config(api: API, api_request: APIRequest, job_id: str, step: str, output: str) -> Result:
    """POST /jobs/{id}/outputs/{step}/{output}/config: the caller's file step output saved as a config of theirs
    in hydrowf-registry (ArgoManager.save_output_as_config). Not pygeoapi's. The body names it and its schema:
    {id, version, title, schema: "<id>@<version>", description?, visibility?, tags?}; 201 and the stored entry, or the
    refusal's status and why."""
    headers = {"Content-Type": "application/json"}
    try:
        request = json.loads(api_request._data or b"{}")
    except ValueError:
        return headers, HTTPStatus.BAD_REQUEST, {"error": "the body is a JSON object"}
    try:
        return headers, HTTPStatus.CREATED, api.manager.save_output_as_config(job_id, step, output, request)
    except JobNotFoundError as err:
        return headers, HTTPStatus.NOT_FOUND, {"error": str(err)}
    except Unpublishable as err:
        return headers, err.status, err.message if isinstance(err.message, dict) else {"error": err.message}


def job_resume(api: API, api_request: APIRequest, job_id: str) -> Result:
    """POST /jobs/{id}/resume: the caller's job paused at the storage quota carries on (ArgoManager.resume_job).
    Not pygeoapi's. 200, or 404, 409 (not paused), 413 (still at the quota, with the usage) or 503."""
    headers = {"Content-Type": "application/json"}
    try:
        return headers, HTTPStatus.OK, api.manager.resume_job(job_id)
    except JobNotFoundError as err:
        return headers, HTTPStatus.NOT_FOUND, {"error": str(err)}
    except Unpublishable as err:
        return headers, err.status, err.message if isinstance(err.message, dict) else {"error": err.message}


def draft_processor(api: API, api_request: APIRequest) -> tuple[object, Result | None]:
    """The checked draft the body's `pipeline` is (ArgoManager.draft_processor), or None and the refusal."""
    headers = {"Content-Type": "application/json"}
    try:
        body = json.loads(api_request._data or b"null")
    except ValueError:
        body = None
    if not isinstance(body, dict):
        return None, (headers, HTTPStatus.BAD_REQUEST, {"error": "the body is a JSON object with a pipeline"})
    try:
        return api.manager.draft_processor(body.get("pipeline")), None
    except Unpublishable as err:
        return None, (headers, err.status, err.message if isinstance(err.message, dict) else {"error": err.message})


def draft_describe(api: API, api_request: APIRequest) -> Result:
    """POST /drafts {"pipeline": {...}}: the process description of a pipeline never published, as the caller could
    run it (a Run dialog's fields). Not pygeoapi's. 200, or 422 with why it can't run (404 without a registry)."""
    processor, refused = draft_processor(api, api_request)
    return refused or ({"Content-Type": "application/json"}, HTTPStatus.OK, processor.metadata)


def draft_execute(api: API, api_request: APIRequest) -> Result:
    """POST /drafts/execution {"pipeline": {...}, "inputs", "keep"?, "memo"?}: the pipeline run as the caller's job,
    through pygeoapi's own execute (the same answers as /processes/{id}/execution), as process <ns>:<name>@draft for
    this request alone (caller.drafting). A refused pipeline is answered as POST /drafts answers it."""
    processor, refused = draft_processor(api, api_request)
    if refused:
        return refused
    with drafting(processor):
        return processes_api.execute_process(api, api_request, processor.metadata["id"])


def upload_start(api: API, api_request: APIRequest) -> Result:
    """POST /data/uploads: a new upload of the caller's and keys that may write only it (hydrowf_ogc.uploads).
    Not pygeoapi's. The keys are secrets: no-store on every answer."""
    try:
        return dict(NO_STORE), HTTPStatus.CREATED, api.manager.start_upload()
    except NoUploads as err:
        return dict(NO_STORE), HTTPStatus.NOT_FOUND, {"error": str(err)}
    except Unpublishable as err:                       # an owner the writer can't write for, or over quota
        return dict(NO_STORE), err.status, err.message if isinstance(err.message, dict) else {"error": err.message}
    except IssuerUnavailable as err:                   # STS unreachable or refusing
        LOGGER.warning("upload keys: %s", err)
        return dict(NO_STORE), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "upload keys can't be issued right now"}


def upload_publish(api: API, api_request: APIRequest, upload_id: str) -> Result:
    """POST /data/uploads/{id}/publish: the caller's upload as a data source of theirs (Uploads.publish). The body
    names it: {id, version, title, type, description?, visibility?, extent?, file?, for?, tags?}; 201 and the
    stored entry, or the refusal's status and why."""
    headers = {"Content-Type": "application/json"}
    try:
        request = json.loads(api_request._data or b"{}")
    except ValueError:
        return headers, HTTPStatus.BAD_REQUEST, {"error": "the body is a JSON object"}
    try:
        return headers, HTTPStatus.CREATED, api.manager.publish_upload(upload_id, request)
    except NoUploads as err:
        return headers, HTTPStatus.NOT_FOUND, {"error": str(err)}
    except Unpublishable as err:
        message = err.message if isinstance(err.message, dict) else {"error": err.message}
        return headers, err.status, message


JSON = {"Content-Type": "application/json"}


def data_answer(read: Callable[[], object]) -> Result:
    """`read()`'s answer as JSON, or the refusal: 404 for data the caller may not use, 401 for owner=me
    without a token, 503 when the registry or the bucket can't be read."""
    try:
        return dict(JSON), HTTPStatus.OK, read()
    except NoData as err:
        return dict(JSON), HTTPStatus.NOT_FOUND, {"error": str(err)}
    except NeedsToken as err:
        return {**JSON, "WWW-Authenticate": "Bearer"}, HTTPStatus.UNAUTHORIZED, {"error": str(err)}
    except RegistryError as err:
        LOGGER.warning("data: the registry can't be read: %s", err)
        return dict(JSON), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "the registry can't be read right now"}
    except BucketUnavailable as err:
        LOGGER.warning("data: the bucket can't be read: %s", err)
        return dict(JSON), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "the data can't be read right now"}


def data_usage(api: API, api_request: APIRequest) -> Result:
    """GET /data/usage: the caller's storage by part (runs, data, uploads, other), the total and their quota,
    in bytes (quota.py)."""
    headers, status, answer = data_answer(api.manager.get_usage)
    return {**headers, "Cache-Control": "private, no-store"}, status, answer     # the caller's own, changing


def data_types(api: API, api_request: APIRequest) -> Result:
    """GET /datatypes: the datatypes the caller may use (public, and their own with a token)."""
    return data_answer(lambda: {"datatypes": api.manager.list_datatypes()})


def data_list(api: API, api_request: APIRequest) -> Result:
    """GET /data[?type=<datatype id>&owner=me]: the data sources the caller may use."""
    params = api_request.params
    if params.get("owner") not in (None, "me"):
        return dict(JSON), HTTPStatus.BAD_REQUEST, {"error": "owner is me, or left out"}
    return data_answer(lambda: {"data": api.manager.list_data(api.base_url, params.get("type") or None,
                                                              params.get("owner") == "me")})


def data_get(api: API, api_request: APIRequest, ns: str, name: str, version: str) -> Result:
    """GET /data/{ns}/{name}/{version}: one data source, its links and files."""
    return data_answer(lambda: api.manager.get_data(f"{ns}/{name}", version, api.base_url))


def data_file(api: API, api_request: APIRequest, ns: str, name: str, version: str, path: str) -> Result:
    """GET /data/{ns}/{name}/{version}/files/{path}: a 302 to a presigned GET of that file. The address is
    stable (catalog links don't expire); the signed one isn't, so the redirect is no-store."""
    headers, status, answer = data_answer(lambda: api.manager.data_file_url(f"{ns}/{name}", version, path))
    if status != HTTPStatus.OK:
        return headers, status, answer
    return {"Location": str(answer), "Cache-Control": "no-store"}, HTTPStatus.FOUND, b""


def data_credentials(api: API, api_request: APIRequest, ns: str, name: str, version: str) -> Result:
    """GET /data/{ns}/{name}/{version}/credentials: read keys for its location (no-store, a token needed)."""
    try:
        return dict(NO_STORE), HTTPStatus.OK, api.manager.data_credentials(f"{ns}/{name}", version)
    except (NoData, CredentialsUnavailable) as err:
        return dict(NO_STORE), HTTPStatus.NOT_FOUND, {"error": str(err)}
    except (RegistryError, BucketUnavailable) as err:
        LOGGER.warning("data credentials: the registry or the bucket can't be read: %s", err)
        return dict(NO_STORE), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "read keys can't be issued right now"}
    except IssuerUnavailable as err:
        LOGGER.warning("data credentials for %s/%s@%s: %s", ns, name, version, err)
        return dict(NO_STORE), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "read keys can't be issued right now"}


def deleted(delete: Callable[[], dict]) -> Result:
    """`delete()`'s answer (200), or why not: Undeletable's status and message (the registry's JSON as it said
    it), 404 for someone else's job, 503 when the registry can't be read."""
    try:
        return dict(JSON), HTTPStatus.OK, delete()
    except JobNotFoundError as err:
        return dict(JSON), HTTPStatus.NOT_FOUND, {"error": str(err)}
    except Undeletable as err:
        return dict(JSON), err.status, err.message if isinstance(err.message, dict) else {"error": err.message}
    except RegistryError as err:
        LOGGER.warning("deleting: the registry can't be read: %s", err)
        return dict(JSON), HTTPStatus.SERVICE_UNAVAILABLE, {"error": "the registry can't be read right now"}


def data_delete(api: API, api_request: APIRequest, ns: str, name: str, version: str) -> Result:
    """DELETE /data/{ns}/{name}/{version}: withdraw the caller's data source and delete its bytes (deletes.py)."""
    return deleted(lambda: api.manager.delete_data(f"{ns}/{name}", version))


def job_output_delete(api: API, api_request: APIRequest, job_id: str, step: str, output: str) -> Result:
    """DELETE /jobs/{id}/outputs/{step}/{output}: the caller's kept output, never published (deletes.py)."""
    return deleted(lambda: api.manager.delete_output(job_id, step, output))


CORS = {"Access-Control-Allow-Origin": "*"}        # the catalog is read by STAC Browser from another origin


def stac_answer(api: API, read: Callable[[list[dict], list[dict]], object]) -> Result:
    """`read(items, collections)`'s answer, or why not: 400 for a search it can't read, 404 for what isn't
    there, 503 when the registry can't be read. With a token it is the caller's own view, never kept by a
    shared cache (stac_route adds the CORS headers to every answer)."""
    headers = {**JSON, "Vary": "Authorization"}
    try:
        items, found = api.manager.stac_catalog(api.base_url)
        answer = read(items, found)
    except catalog.BadSearch as err:
        return headers, HTTPStatus.BAD_REQUEST, {"code": "InvalidParameterValue", "description": str(err)}
    except (NoData, catalog.NotFound) as err:
        return headers, HTTPStatus.NOT_FOUND, {"code": "NotFound", "description": str(err)}
    except RegistryError as err:
        LOGGER.warning("stac: the registry can't be read: %s", err)
        return headers, HTTPStatus.SERVICE_UNAVAILABLE, {"code": "ServiceUnavailable",
                                                         "description": "the registry can't be read right now"}
    if caller_identity()[0] is not None:
        headers["Cache-Control"] = "private, no-store"
    return headers, HTTPStatus.OK, answer


def geojson(result: Result) -> Result:
    headers, status, answer = result
    return ({**headers, "Content-Type": catalog.GEOJSON} if status == HTTPStatus.OK else headers), status, answer


def stac_landing(api: API, api_request: APIRequest) -> Result:
    """GET /stac: the catalog, its conformance and a child per Collection."""
    return stac_answer(api, lambda items, found: catalog.landing(found, api.base_url))


def stac_conformance(api: API, api_request: APIRequest) -> Result:
    return stac_answer(api, lambda items, found: {"conformsTo": catalog.CONFORMANCE})


def stac_collections(api: API, api_request: APIRequest) -> Result:
    """GET /stac/collections: one per datatype with Items the caller may see."""
    root = f"{api.base_url}/stac"
    return stac_answer(api, lambda items, found: {
        "collections": found,
        "links": [{"rel": "self", "type": catalog.JSON, "href": f"{root}/collections"},
                  {"rel": "root", "type": catalog.JSON, "href": root}]})


def stac_collection(api: API, api_request: APIRequest, collection_id: str) -> Result:
    return stac_answer(api, lambda items, found: catalog.one(
        [c for c in found if c["id"] == collection_id], f"collection {collection_id}"))


def stac_items(api: API, api_request: APIRequest, collection_id: str) -> Result:
    """GET /stac/collections/{id}/items[?bbox&intersects&datetime&limit&token]: its Items, a page at a time."""
    params = {k: v for k, v in api_request.params.items() if k != "f"}
    url = f"{api.base_url}/stac/collections/{collection_id}/items"

    def read(items, found):
        if not any(c["id"] == collection_id for c in found):
            raise catalog.NotFound(f"no collection {collection_id}")
        if refused := {"collections", "ids"} & set(params):
            raise catalog.BadSearch(f"{', '.join(sorted(refused))}: search across collections at /stac/search")
        return catalog.page(items, catalog.in_collection(catalog.search_from(params), collection_id), url, "GET",
                            params)
    return geojson(stac_answer(api, read))


def stac_item(api: API, api_request: APIRequest, collection_id: str, item_id: str) -> Result:
    return geojson(stac_answer(api, lambda items, found: catalog.one(
        [i for i in items if i["collection"] == collection_id and i["id"] == item_id],
        f"item {item_id} in {collection_id}")))


def stac_search(api: API, api_request: APIRequest) -> Result:
    """GET or POST /stac/search: Items across Collections by bbox or intersects, datetime, collections, ids."""
    url = f"{api.base_url}/stac/search"
    if api_request._data:                           # POST: a JSON body (the endpoint reads POST bodies only)
        try:
            body = json.loads(api_request._data)
        except (ValueError, RecursionError):        # not JSON, or nested past the parser's depth
            body = None
        if not isinstance(body, dict):
            return (dict(JSON), HTTPStatus.BAD_REQUEST,
                    {"code": "InvalidParameterValue", "description": "the body is a JSON object"})
        method, params = "POST", body
    else:
        method, params = "GET", {k: v for k, v in api_request.params.items() if k != "f"}
    return geojson(stac_answer(
        api, lambda items, found: catalog.page(items, catalog.search_from(params), url, method, params)))


HEADER_NAMES = re.compile(r"[A-Za-z0-9-]+(\s*,\s*[A-Za-z0-9-]+)*")


def allowed_headers(requested: str | None) -> str:
    """The headers a preflight allows: those the browser asks for (STAC Browser sends Accept-Language, other
    clients their own), when they are a short list of plain header names; else Authorization, Content-Type.
    Safe for a catalog that allows no credentials: the only header with authority is a bearer token the page
    already holds."""
    if requested and len(requested) <= 1024 and HEADER_NAMES.fullmatch(requested.strip()):
        return requested.strip()
    return "Authorization, Content-Type"


def stac_route(handle, methods: list[str]):
    """`handle` for a /stac path (or a file its assets link to), readable from any origin: OPTIONS (a
    browser's preflight, which any request with a token gets) is answered here, and every answer, 401s, 413s
    and errors too, carries the CORS headers."""
    preflight = {**CORS, "Access-Control-Allow-Methods": ", ".join([*methods, "OPTIONS"]),
                 "Access-Control-Max-Age": "600", "Vary": "Access-Control-Request-Headers"}

    async def wrapped(request: Request) -> Response:
        if request.method == "OPTIONS":
            return Response(status_code=204, headers={**preflight, "Access-Control-Allow-Headers": allowed_headers(
                request.headers.get("Access-Control-Request-Headers"))})
        try:
            response = await handle(request)
        except Exception:                          # a 500 a browser can read, not an opaque CORS failure
            LOGGER.exception("stac route")
            response = JSONResponse({"code": "InternalError", "description": "internal error"}, status_code=500)
        response.headers.update(CORS)
        return response
    return wrapped


def no_store(handle):
    """`handle` with Cache-Control: no-store on every answer (401s, format errors, server errors too), and
    GET only: HEAD would issue keys only to drop them, and other methods get this 405 rather than Starlette's."""
    async def wrapped(request: Request) -> Response:
        if request.method != "GET":
            return JSONResponse({"error": "use GET"}, status_code=405, headers={**NO_STORE, "Allow": "GET"})
        try:
            response = await handle(request)
        except Exception:
            LOGGER.exception("credentials route")
            response = JSONResponse({"error": "internal error"}, status_code=500)
        response.headers["Cache-Control"] = "no-store"
        return response
    return wrapped


def create_app(config: dict, openapi: dict, bearer: BearerAuth | None) -> Starlette:
    """The service for a pygeoapi config (its manager is built here, once) and token checker."""
    api = API(config, openapi)
    prefix = urlparse(config["server"]["url"]).path.rstrip("/")

    def route(path: str, functions: dict[str, ApiFunction], open_reads: bool = False, keeps: bool = False) -> Route:
        return Route(prefix + path or "/", endpoint(api, bearer, functions, open_reads, keeps),
                     methods=list(functions))

    def stac(path: str, functions: dict[str, ApiFunction]) -> Route:
        """A /stac route: open reads (public data; a token adds the caller's own), CORS for any origin."""
        methods = list(functions)
        return Route(f"{prefix}/stac{path}", stac_route(endpoint(api, bearer, functions, True), methods),
                     methods=[*methods, "OPTIONS"])

    @asynccontextmanager
    async def lifespan(app: Starlette):
        pauser = api.manager.pauser()
        done = pause.start(pauser, api.manager.check_seconds) if pauser else None
        try:
            yield
        finally:
            if done:
                done.set()

    app = Starlette(lifespan=lifespan, routes=[
        route("", {"GET": landing_page}, open_reads=True),
        route("/conformance", {"GET": core_api.conformance}, open_reads=True),
        route("/openapi", {"GET": core_api.openapi_}, open_reads=True),
        route("/processes", {"GET": processes_api.describe_processes}, open_reads=True),
        route("/processes/{process_id}", {"GET": processes_api.describe_processes}, open_reads=True),
        # Jobs and their results (presigned download links) belong to a caller: no open reads
        route("/processes/{process_id}/execution", {"POST": processes_api.execute_process}, keeps=True),
        route("/drafts", {"POST": draft_describe}),
        route("/drafts/execution", {"POST": draft_execute}, keeps=True),
        route("/jobs", {"GET": processes_api.get_jobs}),
        route("/jobs/{job_id}", {"GET": processes_api.get_jobs, "DELETE": processes_api.delete_job}),
        route("/jobs/{job_id}/results", {"GET": processes_api.get_job_result}),
        Route(prefix + "/jobs/{job_id}/credentials", no_store(endpoint(api, bearer, {"GET": job_credentials}, False)),
              methods=["GET", "POST", "PUT", "PATCH", "DELETE"]),      # all answered (and no-store) by no_store
        route("/jobs/{job_id}/steps", {"GET": job_steps}),
        route("/jobs/{job_id}/steps/{step}/log", {"GET": job_step_log}),
        route("/jobs/{job_id}/outputs/{step}/{output}", {"DELETE": job_output_delete}),
        route("/jobs/{job_id}/outputs/{step}/{output}/publish", {"POST": job_publish}),
        route("/jobs/{job_id}/outputs/{step}/{output}/config", {"POST": job_save_config}),
        route("/jobs/{job_id}/resume", {"POST": job_resume}),
        # Data sources: public ones open to anyone, a caller's own with their token (data.py)
        route("/datatypes", {"GET": data_types}, open_reads=True),
        route("/data", {"GET": data_list}, open_reads=True),
        route("/data/usage", {"GET": data_usage}),                             # the caller's own: a token
        route("/data/{ns}/{name}/{version}", {"GET": data_get}, open_reads=True),
        route("/data/{ns}/{name}/{version}", {"DELETE": data_delete}),         # the caller's own: a token
        # the files a catalog asset links to: readable from any origin, as the catalog is (STAC Browser draws COGs)
        Route(prefix + "/data/{ns}/{name}/{version}/files/{path:path}",
              stac_route(endpoint(api, bearer, {"GET": data_file}, True), ["GET"]), methods=["GET", "OPTIONS"]),
        Route(prefix + "/data/{ns}/{name}/{version}/credentials",
              no_store(endpoint(api, bearer, {"GET": data_credentials}, False)),
              methods=["GET", "POST", "PUT", "PATCH", "DELETE"]),      # all answered (and no-store) by no_store
        # The STAC catalog (catalog.py): public data for anyone, a caller's own with their token
        stac("", {"GET": stac_landing}),
        stac("/conformance", {"GET": stac_conformance}),
        stac("/collections", {"GET": stac_collections}),
        stac("/collections/{collection_id}", {"GET": stac_collection}),
        stac("/collections/{collection_id}/items", {"GET": stac_items}),
        stac("/collections/{collection_id}/items/{item_id}", {"GET": stac_item}),
        stac("/search", {"GET": stac_search, "POST": stac_search}),
        route("/data/uploads", {"POST": upload_start}),
        route("/data/uploads/{upload_id}/publish", {"POST": upload_publish}),
    ])
    app.state.api = api
    return app


def app_from_env() -> Starlette:
    """uvicorn's factory: the config PYGEOAPI_CONFIG names, and its OpenAPI document generated now,
    so the document's server URL and processes are the running service's, not the image build's."""
    config = get_config()
    return create_app(config, get_oas(copy.deepcopy(config)), bearer_from_env())
