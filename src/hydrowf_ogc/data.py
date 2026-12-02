"""Reading data legos: the datatypes and data a caller may use, one data lego's files, a stable link to each
file, and read keys for its location (hydrowf-core design user-data.md 6.5, 7.1).

Everything comes from the registry snapshot hydrowf-ogc already holds for the caller (RemoteRegistry.snapshot):
the public legos, and with a token the caller's own. Someone else's private data, or a withdrawn version, is
never in it, so it is a 404 here, as a missing one is. Nothing is read from the bucket but a lego's own location.

A hosted lego's `location` is a key in the bucket: a folder when it ends in "/" (an upload published without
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

from hydrowf_core.models.lego import DataLego, DatatypeLego, Lego, Visibility, ogc_id
from hydrowf_ogc.downloads import Presigner
from hydrowf_ogc.registry import version_key

MAX_FILES = 1000                           # files one answer lists (`truncated` past that)
MAX_SHAPES = 4096                          # id@version -> folder answers kept
S3_ERRORS = (BotoCoreError, ClientError, Boto3Error)


class NeedsToken(Exception):
    """A read that names the caller (owner=me) without a token: a 401."""


class NoData(Exception):
    """No such data lego for this caller (missing, someone else's private one, withdrawn), no such file in
    it, or nothing this service can serve for it: a 404."""


class BucketUnavailable(Exception):
    """The bucket can't be read right now: a 503."""


def find(legos: list[Lego], lego_id: str, version: str) -> DataLego:
    for lego in legos:
        if isinstance(lego, DataLego) and lego.id == lego_id and lego.version == version:
            return lego
    raise NoData(f"no data {lego_id}@{version}")


def path_of(lego: DataLego) -> str:
    """The lego's address under /data: data/<ns>/<name>/<version>."""
    return f"data/{lego.id}/{lego.version}"


def item_id(lego: DataLego) -> str:
    """The lego's STAC Item id (catalog.py): hydrowf:conus-region@1.0.0."""
    return f"{ogc_id(lego.id)}@{lego.version}"


def item_path(lego: DataLego) -> str:
    """The lego's STAC Item under /ogc: stac/collections/<its datatype>/items/<item_id>."""
    return f"stac/collections/{ogc_id(lego.type.id)}/items/{item_id(lego)}"


def summary(lego: DataLego, base: str) -> dict:
    """What /data says of a lego, with links to itself and, when it is public (so it has a period: the registry
    refuses public data without one, and the catalog lists it), to its STAC Item."""
    visibility = lego.visibility.value if isinstance(lego.visibility, Visibility) else lego.visibility
    links = [{"rel": "self", "type": "application/json", "href": f"{base}/{path_of(lego)}"}]
    if visibility == Visibility.PUBLIC.value:
        links.append({"rel": "item", "type": "application/geo+json", "href": f"{base}/{item_path(lego)}"})
    return {"id": lego.id, "version": lego.version, "title": lego.title, "description": lego.description,
            "type": {"id": lego.type.id, "version": lego.type.version}, "owner": lego.owner,
            "visibility": visibility, "hosted": lego.location is not None, "links": links}


def ordered(legos: list) -> list:
    return sorted(legos, key=lambda lego: (lego.id, version_key(lego.version)))


def datatypes(legos: list[Lego]) -> list[dict]:
    """The datatypes among `legos`, by id, then version."""
    found = [lego for lego in legos if isinstance(lego, DatatypeLego)]
    return [{"id": d.id, "version": d.version, "title": d.title, "description": d.description,
             "storage": d.storage.model_dump(mode="json")} for d in ordered(found)]


def data(legos: list[Lego], base: str, type_id: str | None = None, owner: str | None = None) -> list[dict]:
    """The data legos among `legos`, of datatype `type_id` and owned by `owner` when given."""
    found = [lego for lego in legos if isinstance(lego, DataLego)
             and (type_id is None or lego.type.id == type_id) and (owner is None or lego.owner == owner)]
    return [summary(lego, base) for lego in ordered(found)]


def hosted(lego: DataLego) -> DataLego:
    """`lego` when its bytes are in this bucket; NoData for external data and Iceberg tables."""
    if lego.location is None:
        raise NoData(f"{lego.id}@{lego.version} isn't kept here ({'a URL' if lego.url else 'Iceberg tables'})")
    return lego


def holding(legos: list[Lego], key: str, folder: Callable[[DataLego], str | None]) -> list[DataLego]:
    """The hosted data legos among `legos` whose location covers `key` (a run's s3:// input). A location
    ending in "/" covers itself and every key under it. Any other covers its exact key; a key under it (or
    it with a "/", which Argo and read keys take as a prefix) only when `folder` (Files.folder: the bucket)
    says it is a folder: an upload of `f` and `f/x` published as `f` is `f` alone. A location under
    users/<sub>/ that isn't its owner's covers nothing (the registry refuses one: never trusted alone)."""
    found = []
    for lego in legos:
        if not isinstance(lego, DataLego) or not lego.location:
            continue
        location = lego.location
        if location.startswith("users/") and location.split("/")[1] != lego.owner:
            continue
        if location.endswith("/"):
            covered = (key.rstrip("/") + "/").startswith(location)
        else:
            covered = key == location or (key.startswith(location + "/") and folder(lego) == location + "/")
        if covered:
            found.append(lego)
    return found


def plain_path(path: str) -> bool:
    """A file path below a folder: no empty, "." or ".." part, no trailing "/". Any other character is
    the tool's (a presigned GET of a key under the lego's folder takes it); it is escaped in links."""
    return bool(path) and not path.endswith("/") and all(part not in ("", ".", "..") for part in path.split("/"))


class Shapes:
    """id@version -> the lego's folder key (ending in "/"), or "" for one object: asked of the bucket once."""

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
    """A hosted lego's files, read with the presigner's lister and linked through its own address.
    BucketUnavailable when the bucket can't be read."""

    def __init__(self, bucket: str, presigner: Presigner, shapes: Shapes):
        self.bucket, self.presigner, self.shapes = bucket, presigner, shapes

    def folder(self, lego: DataLego) -> str | None:
        """The lego's folder key (ending in "/"), or None when its location is one object."""
        location = hosted(lego).location or ""
        if location.endswith("/"):
            return location
        known = self.shapes.get((lego.id, lego.version))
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
            self.shapes.put((lego.id, lego.version), known)   # confirmed by the bucket: a version never changes
        return known or None

    def listing(self, lego: DataLego, base: str) -> tuple[list[dict], bool]:
        """(files as {path, size, href}, whether there are more than MAX_FILES)."""
        folder = self.folder(lego)
        link = f"{base}/{path_of(lego)}/files/"
        if folder is None:
            name = (lego.location or "").rsplit("/", 1)[-1]
            return [{"path": name, "size": None, "href": link + quote(name)}], False
        try:
            found, truncated = self.presigner.list(f"s3://{self.bucket}/{folder}", limit=MAX_FILES)
        except S3_ERRORS as err:
            raise BucketUnavailable(str(err)) from err
        return [{"path": path, "size": size, "href": link + quote(path)} for path, size in found], truncated

    def key_of(self, lego: DataLego, path: str) -> str:
        """The key of file `path` of the lego; NoData for a path that isn't one of its files."""
        if not plain_path(path):
            raise NoData(f"no file {path!r} in {lego.id}@{lego.version}")
        folder = self.folder(lego)
        if folder is not None:
            return folder + path
        if path != (lego.location or "").rsplit("/", 1)[-1]:
            raise NoData(f"no file {path!r} in {lego.id}@{lego.version}")
        return lego.location or ""

    def url(self, lego: DataLego, path: str) -> str:
        return self.presigner.url(f"s3://{self.bucket}/{self.key_of(lego, path)}")
