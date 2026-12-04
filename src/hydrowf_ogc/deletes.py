"""Deleting data (hydrowf-core design user-data.md 6.4): a data source version its owner withdraws, and a kept job
output of theirs that was never published.

DELETE /data/{ns}/{name}/{version}:
1. the entry as stored, read from the registry now with the caller's token (a withdrawn one answers too, so a
   retry finds its location), never from the snapshot, which may be up to `ttl` old;
2. the registry withdraws it, with the caller's token: it alone decides who may (the namespace's owners who
   may publish where its bytes are). Withdrawing it again changes nothing;
3. its bytes are deleted (erased): for uploaded or platform data its version's folder, which is that version's
   alone (a version is immutable; copies kept after a lost registry answer go too); for a kept output the
   output, unless another live entry of the caller's covers it, which keeps it.
A failure after the withdraw is a 503: calling again repeats every step.

DELETE /jobs/{id}/outputs/{step}/{output}: the caller's kept output of a finished job, unless a live data source
of theirs covers it (409: withdraw that instead).

Keys are listed with the presigner's lister (the reader, which may list the whole bucket) and deleted with the
writer (uploads' S3 client: Delete on uploads/<UUID>/*, users/<UUID>/{data,runs}/* and platform/*, hydrowf-deploy), a
page at a time.
"""
from __future__ import annotations

import logging
from collections.abc import Callable
from urllib.parse import quote

from botocore.exceptions import ClientError

from hydrowf_ogc.data import S3_ERRORS
from hydrowf_ogc.publish import PublishUnavailable, request

LOGGER = logging.getLogger(__name__)
PASSED_THROUGH = {403, 404, 409, 422}      # the registry's refusals of a withdraw, as it said them


class Undeletable(Exception):
    """Data can't be deleted as asked: `status` (404 nothing to delete or no such service, 409 still in use,
    the registry's 403/404/409/422 as it said them, 502 an answer this service can't use, 503 the registry
    or the bucket can't be reached) and what to say (text, or the registry's JSON)."""

    def __init__(self, status: int, message: object):
        super().__init__(str(message))
        self.status, self.message = status, message


def erased(location: str) -> str:
    """What goes with a withdrawn entry at `location`: its version's folder for uploaded or platform data
    (platform/<ns>/<name>/<version>/, users/<sub>/data/<ns>/<name>/<version>/: hydrowf-core's _check_location
    puts the entry's own id and version there), else (a job's output) the location itself."""
    parts = location.split("/")
    if parts[0] == "platform":
        return "/".join(parts[:4]) + "/"
    if parts[0] == "users" and parts[2] == "data":
        return "/".join(parts[:6]) + "/"
    return location


def overlaps(a: str, b: str) -> bool:
    """Whether locations `a` and `b` share a key: the same one (with or without "/"), or one under the other."""
    a, b = a.rstrip("/"), b.rstrip("/")
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


class Eraser:
    """The registry's entry and its withdraw, for a user (their token); and the bucket's keys, listed by
    `lister` and deleted by `writer`."""

    def __init__(self, registry_url: str, writer, lister, bucket: str,
                 send: Callable[..., tuple[int, object]] = request):
        self.registry_url, self.writer, self.lister, self.bucket, self._send = (
            registry_url.rstrip("/"), writer, lister, bucket, send)

    def _registry(self, method: str, entry_id: str, version: str, token: str) -> tuple[int, object]:
        url = f"{self.registry_url}/entries/{quote(entry_id)}/{quote(version)}"
        try:
            return self._send(method, url, None, {"Accept": "application/json", "Authorization": f"Bearer {token}"})
        except PublishUnavailable as err:
            LOGGER.warning("%s %s@%s: %s", method, entry_id, version, err)
            raise Undeletable(503, "the registry can't be reached right now") from err

    def stored(self, entry_id: str, version: str, token: str) -> dict:
        """The entry as the registry stored it, withdrawn or not, if the caller may see it."""
        status, answer = self._registry("GET", entry_id, version, token)
        if status == 200 and isinstance(answer, dict):
            return answer
        if status == 404:
            raise Undeletable(404, f"no data {entry_id}@{version}")
        return self._unusable("reading", entry_id, version, status, answer)

    def withdraw(self, entry_id: str, version: str, token: str) -> None:
        status, answer = self._registry("DELETE", entry_id, version, token)
        if status == 204:
            return
        if status in PASSED_THROUGH and isinstance(answer, dict):   # its own JSON problem
            LOGGER.info("withdrawing %s@%s: the registry refused (%s): %.500s", entry_id, version, status, answer)
            raise Undeletable(status, answer)
        self._unusable("withdrawing", entry_id, version, status, answer)

    @staticmethod
    def _unusable(what: str, entry_id: str, version: str, status: int, answer: object):
        LOGGER.warning("%s %s@%s: the registry answered %s: %.500s", what, entry_id, version, status, answer)
        if status == 401:                  # our token check passed it: the registry and Keycloak disagree
            raise Undeletable(503, "the registry can't take it right now")
        raise Undeletable(502, "the registry's answer can't be used")

    def erase(self, location: str) -> int:
        """Delete `location`: its exact key (without a trailing "/") and every key under `location/`. The
        number of keys deleted; Undeletable (503) when the bucket can't list or delete them all (some may be
        gone: calling again finishes it)."""
        key = location.rstrip("/")
        folder = key + "/"
        deleted = 0
        try:
            if self._exists(key):
                deleted += self._delete([key])
            pages = self.lister.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=folder)
            for page in pages:
                keys = [item["Key"] for item in page.get("Contents", [])]
                if keys:
                    deleted += self._delete(keys)
        except S3_ERRORS as err:
            LOGGER.error("deleting %s: %s (%d keys deleted)", location, err, deleted)
            raise Undeletable(503, "the bucket can't delete it right now; ask again") from err
        LOGGER.info("deleted %s: %d keys", location, deleted)
        return deleted

    def _exists(self, key: str) -> bool:
        try:
            self.lister.head_object(Bucket=self.bucket, Key=key)
        except ClientError as err:
            if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise
        return True

    def _delete(self, keys: list[str]) -> int:
        """Delete up to 1000 keys (one page); Undeletable (503) when any is left."""
        answer = self.writer.delete_objects(Bucket=self.bucket,
                                            Delete={"Objects": [{"Key": k} for k in keys], "Quiet": True})
        if answer.get("Errors"):
            LOGGER.error("deleting %d keys: %d left, e.g. %s", len(keys), len(answer["Errors"]), answer["Errors"][0])
            raise Undeletable(503, "the bucket can't delete it right now; ask again")
        return len(keys)
