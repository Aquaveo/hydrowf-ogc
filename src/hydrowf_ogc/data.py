"""Reading data sources: the datatypes and data a caller may use, one data source's files, a stable link to each
file, and read keys for its location (hydrowf-core design user-data.md 6.5, 7.1).

Everything comes from the registry snapshot hydrowf-ogc already holds for the caller (RemoteRegistry.snapshot):
the public entries, and with a token the caller's own. Someone else's private data, or a withdrawn version, is
never in it, so it is a 404 here, as a missing one is. Nothing is read from the bucket but an entry's own location.

A hosted entry's `location` is a key in the bucket: a folder when it ends in "/" (an upload published without
`file`); otherwise the object of that exact key when there is one (an upload published with `file`, a kept file
output), else the folder under it (a kept directory output). The answer is asked of the bucket once per
id@version (a version never changes) and kept. External data (`url`) and Iceberg tables have no files here.
"""
from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Callable
from urllib.parse import quote

from boto3.exceptions import Boto3Error
from botocore.exceptions import BotoCoreError, ClientError

from hydrowf_core.models.entries import DataSource, DataType, Entry, Visibility, ogc_id
from hydrowf_ogc.downloads import Presigner
from hydrowf_ogc.registry import version_key

MAX_FILES = 1000                           # files one answer lists (`truncated` past that)
MAX_SHAPES = 4096                          # id@version -> folder answers kept
S3_ERRORS = (BotoCoreError, ClientError, Boto3Error)


class NeedsToken(Exception):
    """A read that names the caller (owner=me) without a token: a 401."""


class NoData(Exception):
    """No such data source for this caller (missing, someone else's private one, withdrawn), no such file in
    it, or nothing this service can serve for it: a 404."""


class BucketUnavailable(Exception):
    """The bucket can't be read right now: a 503."""


def find(entries: list[Entry], entry_id: str, version: str) -> DataSource:
    for entry in entries:
        if isinstance(entry, DataSource) and entry.id == entry_id and entry.version == version:
            return entry
    raise NoData(f"no data {entry_id}@{version}")


def path_of(entry: DataSource) -> str:
    """The entry's address under /data: data/<ns>/<name>/<version>."""
    return f"data/{entry.id}/{entry.version}"


def item_id(entry: DataSource) -> str:
    """The entry's STAC Item id (catalog.py): hydrowf:conus-region@1.0.0."""
    return f"{ogc_id(entry.id)}@{entry.version}"


def item_path(entry: DataSource) -> str:
    """The entry's STAC Item under /ogc: stac/collections/<its datatype>/items/<item_id>."""
    return f"stac/collections/{ogc_id(entry.type.id)}/items/{item_id(entry)}"


def summary(entry: DataSource, base: str, bucket: str | None = None) -> dict:
    """What /data says of an entry, with links to itself and, when it is public (so it has a period: the registry
    refuses public data without one, and the catalog lists it), to its STAC Item. Hosted data in `bucket` has
    `s3`, its s3://<bucket>/<location>: what a run's file or directory input takes (a client can offer it)."""
    visibility = entry.visibility.value if isinstance(entry.visibility, Visibility) else entry.visibility
    links = [{"rel": "self", "type": "application/json", "href": f"{base}/{path_of(entry)}"}]
    if visibility == Visibility.PUBLIC.value:
        links.append({"rel": "item", "type": "application/geo+json", "href": f"{base}/{item_path(entry)}"})
    return {"id": entry.id, "version": entry.version, "title": entry.title, "description": entry.description,
            "type": {"id": entry.type.id, "version": entry.type.version}, "owner": entry.owner,
            "visibility": visibility, "hosted": entry.location is not None, "links": links,
            **({"s3": f"s3://{bucket}/{entry.location}"} if bucket and entry.location is not None else {})}


def ordered(entries: list) -> list:
    return sorted(entries, key=lambda entry: (entry.id, version_key(entry.version)))


def datatypes(entries: list[Entry]) -> list[dict]:
    """The datatypes among `entries`, by id, then version."""
    found = [entry for entry in entries if isinstance(entry, DataType)]
    return [{"id": d.id, "version": d.version, "title": d.title, "description": d.description,
             "storage": d.storage.model_dump(mode="json")} for d in ordered(found)]


def data(entries: list[Entry], base: str, type_id: str | None = None, owner: str | None = None,
         bucket: str | None = None) -> list[dict]:
    """The data sources among `entries`, of datatype `type_id` and owned by `owner` when given (summary)."""
    found = [entry for entry in entries if isinstance(entry, DataSource)
             and (type_id is None or entry.type.id == type_id) and (owner is None or entry.owner == owner)]
    return [summary(entry, base, bucket) for entry in ordered(found)]


def hosted(entry: DataSource) -> DataSource:
    """`entry` when its bytes are in this bucket; NoData for external data and Iceberg tables."""
    if entry.location is None:
        raise NoData(f"{entry.id}@{entry.version} isn't kept here ({'a URL' if entry.url else 'Iceberg tables'})")
    return entry


def holding(entries: list[Entry], key: str, folder: Callable[[DataSource], str | None]) -> list[DataSource]:
    """The hosted data sources among `entries` whose location covers `key` (a run's s3:// input). A location
    ending in "/" covers itself and every key under it. Any other covers its exact key; a key under it (or
    it with a "/", which Argo and read keys take as a prefix) only when `folder` (Files.folder: the bucket)
    says it is a folder: an upload of `f` and `f/x` published as `f` is `f` alone. A location under
    users/<sub>/ that isn't its owner's covers nothing (the registry refuses one: never trusted alone)."""
    found = []
    for entry in entries:
        if not isinstance(entry, DataSource) or not entry.location:
            continue
        location = entry.location
        if location.startswith("users/") and location.split("/")[1] != entry.owner:
            continue
        if location.endswith("/"):
            covered = (key.rstrip("/") + "/").startswith(location)
        else:
            covered = key == location or (key.startswith(location + "/") and folder(entry) == location + "/")
        if covered:
            found.append(entry)
    return found


def plain_path(path: str) -> bool:
    """A file path below a folder: no empty, "." or ".." part, no trailing "/". Any other character is
    the tool's (a presigned GET of a key under the entry's folder takes it); it is escaped in links."""
    return bool(path) and not path.endswith("/") and all(part not in ("", ".", "..") for part in path.split("/"))


class Shapes:
    """id@version -> the entry's folder key (ending in "/"), or "" for one object: asked of the bucket once."""

    def __init__(self, limit: int = MAX_SHAPES):
        self._known: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._lock, self._limit = threading.Lock(), limit

    def get(self, key: tuple[str, str]) -> str | None:
        with self._lock:
            return self._known.get(key)

    def put(self, key: tuple[str, str], folder: str) -> None:
        with self._lock:
            self._known[key] = folder
            while len(self._known) > self._limit:
                self._known.popitem(last=False)


class Files:
    """A hosted entry's files, read with the presigner's lister and linked through its own address.
    BucketUnavailable when the bucket can't be read."""

    def __init__(self, bucket: str, presigner: Presigner, shapes: Shapes):
        self.bucket, self.presigner, self.shapes = bucket, presigner, shapes

    def folder(self, entry: DataSource) -> str | None:
        """The entry's folder key (ending in "/"), or None when its location is one object."""
        location = hosted(entry).location or ""
        if location.endswith("/"):
            return location
        known = self.shapes.get((entry.id, entry.version))
        if known is None:
            try:                                   # the exact object first: an upload may hold f and f/x
                if self.presigner.exists(f"s3://{self.bucket}/{location}"):
                    known = ""
                else:
                    found, _ = self.presigner.list(f"s3://{self.bucket}/{location}/", limit=1)
                    if not found:              # neither, yet (a copy still landing): one object, not kept
                        return None
                    known = location + "/"
            except S3_ERRORS as err:
                raise BucketUnavailable(str(err)) from err
            self.shapes.put((entry.id, entry.version), known)   # confirmed by the bucket: a version never changes
        return known or None

    def listing(self, entry: DataSource, base: str) -> tuple[list[dict], bool]:
        """(files as {path, size, href}, whether there are more than MAX_FILES)."""
        folder = self.folder(entry)
        link = f"{base}/{path_of(entry)}/files/"
        if folder is None:
            name = (entry.location or "").rsplit("/", 1)[-1]
            return [{"path": name, "size": None, "href": link + quote(name)}], False
        try:
            found, truncated = self.presigner.list(f"s3://{self.bucket}/{folder}", limit=MAX_FILES)
        except S3_ERRORS as err:
            raise BucketUnavailable(str(err)) from err
        return [{"path": path, "size": size, "href": link + quote(path)} for path, size in found], truncated

    def key_of(self, entry: DataSource, path: str) -> str:
        """The key of file `path` of the entry; NoData for a path that isn't one of its files."""
        if not plain_path(path):
            raise NoData(f"no file {path!r} in {entry.id}@{entry.version}")
        folder = self.folder(entry)
        if folder is not None:
            return folder + path
        if path != (entry.location or "").rsplit("/", 1)[-1]:
            raise NoData(f"no file {path!r} in {entry.id}@{entry.version}")
        return entry.location or ""

    def url(self, entry: DataSource, path: str) -> str:
        return self.presigner.url(f"s3://{self.bucket}/{self.key_of(entry, path)}")
