"""Uploads: a user writes data into their own space with short-lived keys, then publishes it as a data source
(hydrowf-core design user-data.md 5).

1. start: a new upload id and STS write keys for uploads/<sub>/<upload id>/ only (credentials.upload_policy):
   put (multipart too), get and list there; nothing else, no delete.
2. The client writes with any S3 client: one file, or many objects (a Zarr store, a folder of Parquet files).
3. publish: the client names the entry ({id, version, title, type, ...}); the service sets its location,
   users/<sub>/data/<ns>/<name>/<version>/<copy id>/[file] (platform/<ns>/<name>/<version>/<copy id>/[file] for
   {"for": "platform"}, tool-authors only), checks it with hydrowf-core, copies the upload there server-side,
   publishes it to hydrowf-registry with the caller's token, and deletes the upload. A refusal (4xx) after the
   copy deletes the copy and leaves the upload, so the client can publish again; after a 502/503 or an unexpected
   error the copy is kept and logged (the registry may have stored the entry with its answer lost).

Uploads are copied, not published in place, because their keys can't be revoked: keys issued before the
publish could still write for up to 15 minutes. No key covers data/ or platform/. Both the keys and the copies
come from the writer identity (hydrowf-deploy local/s3-writer.sh; a role on EKS), never the bucket's admin.
Nothing is stored here: an upload is its prefix, whose <sub> is the caller's own, so someone else's upload
id is just an empty upload (404).

pygeoapi config, under server.manager.connection (with `registry` and `publish`, which it publishes with):

    uploads:
      role_arn: arn:aws:iam::123456789012:role/hydrowf-writer    # RustFS takes any ARN
      sts_endpoint: http://minio:9000      # or HYDROWF_STS_ENDPOINT; omitted on AWS (the regional STS)
      s3_endpoint: http://minio:9000       # or HYDROWF_S3_INTERNAL_ENDPOINT: where this service lists and copies
      endpoint: https://s3.example.org     # the S3 address clients write to (default: downloads' endpoint)
      duration: 900                        # seconds the write keys last (900 to 3600)
      region: us-east-1

The writer's keys come from HYDROWF_S3_WRITER_ACCESS_KEY / _SECRET_KEY (kind), or the pod's role (EKS).
Without the section, the upload routes answer 404.
"""
from __future__ import annotations

import logging
import os
import re
import uuid
from collections.abc import Callable

import boto3
from boto3.exceptions import Boto3Error
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from hydrowf_core.models.entries import UPLOADS_PREFIX   # uploads/<sub>/<upload id>/: uploads in progress
from pydantic import ValidationError

from hydrowf_ogc.credentials import Vendor, keys_from, upload_policy, vendor_of
from hydrowf_ogc.downloads import S3_TIMEOUTS, clean_key
from hydrowf_ogc.publish import Publisher, Unpublishable, stored
from hydrowf_ogc.registry import ENTRY
from hydrowf_ogc.stac import NO_PERIOD, NotAManifest, needs_period, read_manifest, with_period

LOGGER = logging.getLogger(__name__)
UPLOAD_ID = re.compile(r"[0-9a-f]{32}")
# Keycloak's user ids. The writer's policy pins this segment's length (users/????????-????-…/data/*), since
# IAM's * spans /: a sub of any other shape can't be written for, so it is refused here, clearly.
UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
UPLOAD_FIELDS = {"id", "version", "title", "description", "type", "visibility", "extent", "file", "for", "tags"}
MAX_OBJECTS = 10_000                       # objects one publish copies (a Zarr store of more: a follow-up)
TOOL_AUTHORS = "tool-authors"              # the Keycloak group that publishes platform data
# UPLOADS_PREFIX (hydrowf-core) is outside users/ so one prefix rule expires uploads never published
# (hydrowf-deploy s3-writer.sh: at least a day after they were written, abandoned multipart uploads included).
S3_ERRORS = (BotoCoreError, ClientError, Boto3Error)


class NoUploads(Exception):
    """This service takes no uploads (no `uploads` section): a 404."""


class Uploads:
    def __init__(self, vendor: Vendor, s3, bucket: str, publisher: Publisher, endpoint: str | None = None,
                 new_id: Callable[[], str] = lambda: uuid.uuid4().hex):
        self.vendor, self.s3, self.bucket, self.publisher, self.endpoint, self._new_id = (
            vendor, s3, bucket, publisher, endpoint, new_id)

    @staticmethod
    def prefix(owner: str, upload_id: str) -> str:
        return f"{UPLOADS_PREFIX}{owner}/{upload_id}/"

    @staticmethod
    def check_owner(owner: str) -> None:
        # Unpublishable at start too: it is the status-carrying refusal both upload routes already answer with
        if not UUID.fullmatch(owner):
            raise Unpublishable(403, "uploads need a Keycloak user id (a UUID) as the token's sub")

    def start(self, owner: str) -> dict:
        """A new upload of `owner`'s and keys that may write only it. Unpublishable (403) for an owner that
        isn't a UUID; IssuerUnavailable when STS can't be reached or refuses."""
        self.check_owner(owner)
        upload_id = self._new_id()
        prefix = self.prefix(owner, upload_id)
        issued = self.vendor.issue_policy(upload_policy(self.bucket, prefix), session=f"upload-{upload_id}")
        return {"upload_id": upload_id, "bucket": self.bucket, "prefix": prefix, "endpoint": self.endpoint,
                "region": self.vendor.region, **issued}

    def publish(self, owner: str, groups: frozenset[str], token: str | None, upload_id: str, request: object,
                item_from: str | None = None) -> dict:
        """`owner`'s upload `upload_id` published as the data source `request` names (UPLOAD_FIELDS): the
        registry's stored entry, or Unpublishable (404 no such upload of theirs, or empty; 400 a bad
        request; 403 platform data from outside tool-authors; 422 an entry core refuses; 503 the bucket or
        registry can't take it; the registry's refusals as stored() maps them).

        The copy is removed only when the registry certainly stored nothing (a 4xx). After a 502 or 503, or
        an error nobody expected, the registry may have stored the entry with its answer lost: removing the
        copy would leave an immutable id@version naming nothing, so the copy is kept and its keys logged.

        Public data says when it is (hydrowf-registry's catalog_problem): without a period in the request,
        `item_from` (the datatype's manifest name, a checked relative key) is read from the copy, when the entry
        is the whole upload, and its period becomes the entry's extent; 422 when there is none, the copy deleted
        before the registry is asked."""
        self.check_owner(owner)
        if not UPLOAD_ID.fullmatch(upload_id):
            raise Unpublishable(404, f"no upload {upload_id}")
        entry, file = self._entry_for(owner, groups, request)
        what = f"publishing upload {upload_id}"
        source = self.prefix(owner, upload_id)
        names = self._names(source, what)
        if not names:
            raise Unpublishable(404, f"no upload {upload_id}, or nothing was written to it")
        if file is not None and file not in names:
            raise Unpublishable(400, f"file {file!r} isn't in upload {upload_id}")
        manifest = item_from if file is None and item_from in names else None
        if needs_period(entry) and manifest is None:    # nothing could say when: refused before any copy
            raise Unpublishable(422, NO_PERIOD)
        dest = entry["location"].removesuffix(file or "")
        copied = self._copy(source, dest, names, what)
        if needs_period(entry):                     # read from the copy: no upload key reaches it
            try:
                entry = self._with_period(entry, dest, manifest, what)
            except BaseException:                  # the registry isn't asked yet: the copy is nobody's
                self._delete(copied, f"{what} (no period: removing the copy)")
                raise
        try:
            answer = stored(self.publisher, entry, token, what)
        except Unpublishable as err:
            if err.status < 500:                   # refused: nothing was stored
                self._delete(copied, f"{what} (refused: removing the copy)")
            else:
                LOGGER.error("%s: the registry's answer is unknown (%s); keeping the copy %s (%d objects)",
                             what, err.status, dest, len(copied))
            raise
        except BaseException:
            LOGGER.error("%s: publishing failed unexpectedly; keeping the copy %s (%d objects)", what, dest,
                         len(copied))
            raise
        self._delete([source + name for name in names], f"{what} (published: removing the upload)")
        return answer

    def _with_period(self, entry: dict, dest: str, item_from: str | None, what: str) -> dict:
        """`entry` with the period of the published copy's manifest (`item_from`, None for none): 422 when there
        is none, 503 when the bucket can't be read."""
        manifest = None
        if item_from is not None:
            try:
                manifest = read_manifest(self.s3, self.bucket, dest + item_from)
            except NotAManifest as err:
                raise Unpublishable(422, str(err)) from err
            except S3_ERRORS as err:
                LOGGER.warning("%s: reading its manifest: %s", what, err)
                raise Unpublishable(503, "the bucket can't be read right now") from err
        try:
            return with_period(entry, manifest)
        except ValueError as err:
            raise Unpublishable(422, str(err)) from err

    def _entry_for(self, owner: str, groups: frozenset[str], request: object) -> tuple[dict, str | None]:
        """The data source a publish request names, with the location this service sets, checked by hydrowf-core,
        and the request's `file`: before anything is read, so a bad id never names a key. Unpublishable
        (400, 403, 422) otherwise."""
        if not isinstance(request, dict) or not set(request) <= UPLOAD_FIELDS:
            raise Unpublishable(400, f"the body is a JSON object of {', '.join(sorted(UPLOAD_FIELDS))}")
        where, file = request.get("for", "user"), request.get("file")
        if where not in ("user", "platform"):
            raise Unpublishable(400, 'for is "user" (the default) or "platform"')
        if where == "platform" and TOOL_AUTHORS not in groups:
            raise Unpublishable(403, f"platform data is published by the {TOOL_AUTHORS} group only")
        if file is not None and not (isinstance(file, str) and file and clean_key(file) and not file.endswith("/")):
            raise Unpublishable(400, "file is the path of one uploaded object, relative to the upload")
        entry_id, version = request.get("id"), request.get("version")
        if not (isinstance(entry_id, str) and isinstance(version, str)):
            raise Unpublishable(422, "id and version are text")
        home = f"users/{owner}/data" if where == "user" else "platform"
        dest = f"{home}/{entry_id}/{version}/{self._new_id()}/"
        entry = {**{k: v for k, v in request.items() if k not in ("file", "for")}, "kind": "data",
                 "location": dest + (file or "")}
        try:
            ENTRY.validate_python(entry)
        except ValidationError as err:
            first = err.errors()[0]
            raise Unpublishable(422, f"{'.'.join(str(p) for p in first['loc']) or 'entry'}: {first['msg']}") from err
        return entry, file

    def _names(self, source: str, what: str) -> list[str]:
        """The upload's objects, relative to it. The client chose every key under its prefix, and each name
        becomes part of a key the writer writes: a name that isn't a plain key (empty, `.` or `..` parts,
        `{{ }}`, wildcards) is a 400, as is an upload past MAX_OBJECTS; 503 when the bucket can't be listed."""
        names: list[str] = []
        try:
            for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=source):
                for item in page.get("Contents", []):
                    name = item["Key"][len(source):]
                    if not name or not clean_key(name):
                        raise Unpublishable(400, f"{name!r} isn't a plain object name (letters, digits, - _ . /)")
                    names.append(name)
                    if len(names) > MAX_OBJECTS:
                        raise Unpublishable(400, f"an upload holds at most {MAX_OBJECTS} objects")
        except S3_ERRORS as err:
            LOGGER.warning("%s: listing it: %s", what, err)
            raise Unpublishable(503, "the bucket can't be read right now") from err
        return names

    def _copy(self, source: str, dest: str, names: list[str], what: str) -> list[str]:
        """Copy each object (multipart above boto3's threshold); the keys written. On a failure, what was
        copied is deleted and the publish is a 503."""
        copied: list[str] = []
        try:
            for name in names:
                self.s3.copy({"Bucket": self.bucket, "Key": source + name}, self.bucket, dest + name)
                copied.append(dest + name)
        except S3_ERRORS as err:
            LOGGER.warning("%s: copying it: %s", what, err)
            self._delete(copied, f"{what} (copy failed: removing what was copied)")
            raise Unpublishable(503, "the bucket can't take it right now") from err
        return copied

    def _delete(self, keys: list[str], what: str) -> None:
        """Delete `keys`, 1000 at a time. A failure is logged, not raised: the publish's answer stands. What is
        left is unreferenced bytes: an upload's go with the uploads expiry rule; a copy's stay until removed."""
        for start in range(0, len(keys), 1000):
            batch = keys[start:start + 1000]
            try:
                answer = self.s3.delete_objects(Bucket=self.bucket,
                                                Delete={"Objects": [{"Key": k} for k in batch], "Quiet": True})
            except S3_ERRORS as err:
                LOGGER.error("%s: %d keys not deleted: %s", what, len(batch), err)
                continue
            if answer.get("Errors"):
                LOGGER.error("%s: %d keys not deleted, e.g. %s", what, len(answer["Errors"]), answer["Errors"][0])


def uploads_from(section: object, bucket: str, publisher: Publisher | None,
                 endpoint: str | None = None) -> Uploads | None:
    """The Uploads the manager config asks for; None without an `uploads` section. ValueError at startup for
    one that can't work. `endpoint`: the S3 address clients write to when the section names none."""
    if section is None:
        return None
    fields = {"role_arn", "sts_endpoint", "s3_endpoint", "endpoint", "duration", "region"}
    if not isinstance(section, dict) or not set(section) <= fields:
        raise ValueError(f"uploads: {section!r} is not {{{', '.join(sorted(fields))}}}")
    if publisher is None:
        raise ValueError("uploads: uploads are published to hydrowf-registry: set `registry` and `publish` too")
    if section.get("s3_endpoint") is not None and not isinstance(section["s3_endpoint"], str):
        raise ValueError(f"uploads: s3_endpoint {section['s3_endpoint']!r} is not text")
    vendor = vendor_of("uploads", {k: v for k, v in section.items() if k != "s3_endpoint"}, fields - {"s3_endpoint"},
                       "HYDROWF_S3_WRITER")
    s3 = boto3.session.Session().client(            # its own session: boto3's default isn't thread-safe
        "s3", endpoint_url=os.environ.get("HYDROWF_S3_INTERNAL_ENDPOINT") or section.get("s3_endpoint"),
        region_name=vendor.region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}, **S3_TIMEOUTS),
        **keys_from("HYDROWF_S3_WRITER", "uploads"))
    return Uploads(vendor, s3, bucket, publisher, vendor.endpoint or endpoint)
