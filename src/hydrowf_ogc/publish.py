"""Publishing a job's kept output as a data source in hydrowf-registry, for the job's owner.

The registry takes `produced_by` (the job step that wrote the bytes, which memoization will trust) only from
this service: next to the user's token it sends its own, a Keycloak client-credentials token of its service
account (realm role produced-by-writer), in X-Hydrowf-Service-Token (hydrowf-registry README). The user's
token still decides whose the entry is: its namespace and its location under users/<sub>/.

pygeoapi config, under server.manager.connection (with `registry`, whose URL it posts to):

    publish:
      client_id: hydrowf-ogc                   # this service's Keycloak client (its service account)
      token_url: https://<keycloak>/realms/hydrowf/protocol/openid-connect/token   # or HYDROWF_OIDC_ISSUER's

The client's secret comes from HYDROWF_OGC_CLIENT_SECRET, never from the config file. Without the section,
the publish route answers 404.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections.abc import Callable
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import urlencode, urlsplit

# TIMEOUT (5 s per wait) as for registry reads: the registry answers a POST once its row is stored, and
# DEADLINE bounds the whole exchange either way. A shared public module for both clients is a follow-up.
from hydrowf_ogc.registry import DEADLINE, TIMEOUT, _Watchdog

LOGGER = logging.getLogger(__name__)
MAX_ANSWER = 1024 * 1024                   # bytes: a stored entry, or a registry's problems
EARLY = 30                                 # seconds before a service token expires that a new one is fetched


# Registry refusals, mostly of the user's entry (logged too: a 403 can also be this service's role or azp).
PASSED_THROUGH = {403, 409, 422}


class PublishUnavailable(Exception):
    """The registry or Keycloak can't be reached, or refuses this service: nothing can be published now."""


class Unpublishable(Exception):
    """An entry can't be published as asked: `status` (404 nothing to publish, 400 a bad request, 403 not
    theirs to publish, 422 an entry core refuses; the registry's 403, 409 or 422 as it said them; 503 the
    registry, Keycloak or the bucket can't be reached or refuse this service; 502 any other registry answer)
    and what to say."""

    def __init__(self, status: int, message: object):
        super().__init__(str(message))
        self.status, self.message = status, message


def post(url: str, body: bytes, headers: dict[str, str]) -> tuple[int, object]:
    """One POST to `url` (request)."""
    return request("POST", url, body, headers)


def request(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> tuple[int, object]:
    """(status, JSON answer or text) of one `method` request to `url`: http(s) only, no redirect followed, no proxy,
    bounded by MAX_ANSWER bytes, and in time as fetch_entries is: connecting (DNS, TCP, TLS) by the system
    resolver and TIMEOUT per address and for the handshake; from then on, sending the request and reading
    the answer is cut at DEADLINE seconds by the registry module's watchdog (a server sending a byte at a
    time can't hold a request, nor the service token's lock, for longer), and a connect that ends past the
    deadline is refused. PublishUnavailable when it can't be sent or read."""
    parts = urlsplit(url)
    try:
        port = parts.port
    except ValueError as err:
        raise PublishUnavailable(f"{url!r} has no valid port") from err
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise PublishUnavailable(f"{url!r} is not an http(s) URL")
    too_slow = f"{parts.hostname} took over {DEADLINE} s to answer"
    connection = (HTTPSConnection if parts.scheme == "https" else HTTPConnection)(
        parts.hostname, port, timeout=TIMEOUT)
    watchdog = _Watchdog(DEADLINE)
    watchdog.start()
    response = None
    try:
        connection.connect()
        watchdog.watch(connection.sock)    # for https, the wrapped socket the answer is read from
        if watchdog.expired.is_set():      # the deadline passed while connecting: the cut missed this socket
            raise PublishUnavailable(too_slow)
        connection.request(method, parts.path or "/", body=body, headers=headers)
        response = connection.getresponse()
        raw = response.read(MAX_ANSWER + 1)
    except Exception as err:               # OSError, HTTPException, and SSL's ValueError/AttributeError on a cut
        if watchdog.expired.is_set():
            raise PublishUnavailable(too_slow) from err
        if isinstance(err, (OSError, HTTPException)):
            raise PublishUnavailable(f"{parts.hostname} can't be reached: {err}") from err
        raise
    finally:
        watchdog.finish()                  # first: no cut can touch the sockets closed below
        if response is not None:
            response.close()
        connection.close()
    if watchdog.expired.is_set():          # cut mid-answer: what arrived is a fragment
        raise PublishUnavailable(too_slow)
    if len(raw) > MAX_ANSWER:
        raise PublishUnavailable(f"{parts.hostname} answered over {MAX_ANSWER} bytes")
    try:
        return response.status, json.loads(raw) if raw else {}
    except ValueError:
        return response.status, raw.decode("utf-8", "replace")[:500]


class ServiceToken:
    """This service's own access token (Keycloak client credentials), kept until EARLY seconds before it
    expires. One fetch at a time; the secret and the token are never logged."""

    def __init__(self, token_url: str, client_id: str, secret: str, send: Callable[..., tuple] = post,
                 clock: Callable[[], float] = time.monotonic):
        self.token_url, self.client_id, self._secret, self._send, self._clock = (
            token_url, client_id, secret, send, clock)
        self._token: str | None = None
        self._until = 0.0
        self._lock = threading.Lock()

    def get(self) -> str:
        with self._lock:
            if self._token is None or self._clock() >= self._until:
                body = urlencode({"grant_type": "client_credentials", "client_id": self.client_id,
                                  "client_secret": self._secret}).encode()
                status, answer = self._send(self.token_url, body,
                                            {"Content-Type": "application/x-www-form-urlencoded"})
                token = answer.get("access_token") if isinstance(answer, dict) else None
                if status != 200 or not isinstance(token, str):
                    raise PublishUnavailable(f"Keycloak refused this service's client credentials ({status})")
                expires_in = answer.get("expires_in")
                life = expires_in if isinstance(expires_in, (int, float)) and expires_in > 0 else 60
                self._token, self._until = token, self._clock() + max(life - EARLY, 1)
            return self._token

    def clear(self) -> None:
        """Forget the token (the registry refused it): the next get() fetches a new one."""
        with self._lock:
            self._token, self._until = None, 0.0


class Publisher:
    """Posts a data source to the registry for a user: their token and this service's (`service`)."""

    def __init__(self, registry_url: str, service: ServiceToken, send: Callable[..., tuple] = post):
        self.registry_url, self.service, self._send = registry_url.rstrip("/"), service, send

    def publish(self, entry: dict, user_token: str) -> tuple[int, object]:
        """The registry's (status, answer) for POST /entries: 201 and the stored entry, or its refusal as is
        (what reaches the client is the manager's choice). A 401 stores nothing: the service token is
        dropped (revoked, or Keycloak's keys rotated) and the POST sent once more with a new one."""
        body = json.dumps(entry).encode()
        for attempt in (1, 2):
            headers = {"Content-Type": "application/json", "Accept": "application/json",
                       "Authorization": f"Bearer {user_token}", "X-Hydrowf-Service-Token": self.service.get()}
            status, answer = self._send(f"{self.registry_url}/entries", body, headers)
            if status != 401 or attempt == 2:
                return status, answer
            self.service.clear()
        raise AssertionError("unreachable")


def stored(publisher: Publisher, entry: dict, user_token: str | None, what: str) -> dict:
    """The entry the registry stored for the user (201), or Unpublishable: only its refusals of the entry
    (PASSED_THROUGH, its JSON) reach the client as it said them; anything else is generic, and logged with
    `what` (e.g. "publishing run/out of job j")."""
    try:
        status, answer = publisher.publish(entry, user_token or "")
    except PublishUnavailable as err:
        LOGGER.warning("%s: %s", what, err)
        raise Unpublishable(503, "the registry can't take it right now") from err
    if status == 201:
        return answer
    if status in PASSED_THROUGH and isinstance(answer, dict):    # the registry's own JSON problem
        LOGGER.info("%s: the registry refused (%s): %.500s", what, status, answer)
        raise Unpublishable(status, answer)
    LOGGER.warning("%s: the registry answered %s: %.500s", what, status, answer)
    if status in PASSED_THROUGH:               # not the registry's JSON: a proxy's page, say; not theirs
        raise Unpublishable(status, "the registry refused it")
    if status == 401:                          # after a retry with a new service token (Publisher.publish)
        raise Unpublishable(503, "the registry can't take it right now")
    raise Unpublishable(502, "the registry couldn't store it")


def publisher_from(section: object, registry_url: str | None, environ: dict | None = None) -> Publisher | None:
    """The Publisher the manager config asks for; None without a `publish` section. ValueError at startup for
    one that can't work: no registry to post to, no client id, no secret, no http(s) token URL."""
    if section is None:
        return None
    environ = os.environ if environ is None else environ
    if not isinstance(section, dict) or not set(section) <= {"client_id", "token_url"}:
        raise ValueError(f"publish: {section!r} is not {{client_id, token_url}}")
    if not registry_url:
        raise ValueError("publish: kept outputs are published to hydrowf-registry: set `registry` too")
    client_id = section.get("client_id")
    if not isinstance(client_id, str) or not client_id:
        raise ValueError("publish: client_id is this service's Keycloak client")
    secret = environ.get("HYDROWF_OGC_CLIENT_SECRET")
    if not secret:
        raise ValueError("publish: HYDROWF_OGC_CLIENT_SECRET holds the client's secret")
    issuer = environ.get("HYDROWF_OIDC_ISSUER", "").rstrip("/")
    token_url = section.get("token_url") or (f"{issuer}/protocol/openid-connect/token" if issuer else None)
    if not isinstance(token_url, str) or not token_url:
        raise ValueError("publish: token_url, or HYDROWF_OIDC_ISSUER to find Keycloak's token endpoint")
    parts = urlsplit(token_url)
    try:
        parts.port
    except ValueError as err:
        raise ValueError(f"publish: token_url {token_url!r} has no valid port") from err
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"publish: token_url {token_url!r} is not an http(s) URL")
    return Publisher(registry_url, ServiceToken(token_url, client_id, secret))
