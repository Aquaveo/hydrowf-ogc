"""The STAC catalog under /stac (hydrowf-core design user-data.md 7.2): the data sources the caller may use,
as STAC 1.1 Items in one Collection per datatype, and item search by bbox, intersects, datetime, collections
and ids.

Everything comes from the registry snapshot /ogc already holds for the caller: public data for anyone, and with
a token the caller's own. An Item needs a time: its manifest's period, else its `extent` period (public data
always has one: hydrowf-registry refuses it otherwise, and hydrowf-ogc fills `extent` from the manifest when it
publishes). Data without one, and Iceberg tables (no files or URL to be an asset), are not Items; they stay in
/data. Search runs in memory over those Items.

| STAC       | hydrowf                                                                        |
|------------|--------------------------------------------------------------------------------|
| Catalog    | the platform                                                                   |
| Collection | a datatype with Items; id `<ns>:<name>` (ogc_id), its extent their union        |
| Item       | a data source; id `<ns>:<name>@<version>`                                         |
| Assets     | hosted: its manifest's outputs, else its files (first MAX_ITEM_FILES), linked   |
|            | through /data/{id}/{version}/files/{path}; external: its URL, never fetched     |

What a hosted entry holds comes from the bucket (Contents, kept in ContentsCache by the manager); the functions
here only shape answers.
"""
from __future__ import annotations

import json
import mimetypes
import threading
from collections import OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any
from urllib.parse import quote, urlencode

from hydrowf_core.models.entries import DataSource, DataType, ogc_id
from hydrowf_ogc.data import item_id, path_of
from hydrowf_ogc.registry import version_key
from hydrowf_ogc.stac import DIRECTORY_FORMATS, MEDIA_TYPES, STAC_VERSION, Manifest, utc_text

MAX_ITEM_FILES = 100                       # files (or manifest outputs) listed as an Item's assets
MAX_CONTENTS = 4096                        # hosted versions whose contents are kept (least recently used go)
DEFAULT_LIMIT, MAX_LIMIT = 10, 1000        # Items per page; a larger limit is capped
CONFORMANCE = [
    "https://api.stacspec.org/v1.0.0/core",
    "https://api.stacspec.org/v1.0.0/collections",
    "https://api.stacspec.org/v1.0.0/ogcapi-features",
    "https://api.stacspec.org/v1.0.0/item-search",
    "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/core",
    "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/geojson",
]
DOCS = "https://github.com/Aquaveo/hydrowf-ogc/blob/main/docs/ogc.md#the-stac-catalog"
GEOJSON, JSON = "application/geo+json", "application/json"
WORLD = [-180.0, -90.0, 180.0, 90.0]
GEOMETRIES = {"Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon", "GeometryCollection"}


class BadSearch(ValueError):
    """A search parameter this catalog can't read: a 400."""


class NotFound(LookupError):
    """No such Collection or Item for this caller: a 404."""


@dataclass(frozen=True)
class Contents:
    """What a hosted entry holds, as far as Items say: from its manifest, its period, place and outputs (path,
    format, schema, asset role; at most MAX_ITEM_FILES); else its files (as many); or the one object it is
    (`single`). The folder (ending in "/") its paths are under, "" for one object or none known. Only this is
    kept, never the whole manifest."""
    start: datetime | None = None
    end: datetime | None = None
    bbox: tuple[float, float, float, float] | None = None
    outputs: tuple[tuple[str, str, str | None, str], ...] = ()      # path, format, schema, asset role
    properties: tuple[tuple[str, Any], ...] = ()      # the tool's own (stac.Manifest.properties), a list as a tuple
    manifest_path: str | None = None
    files: tuple[str, ...] = ()
    truncated: bool = False
    single: str | None = None
    folder: str = ""


NOTHING = Contents()


def from_manifest(manifest: Manifest, manifest_path: str, folder: str) -> Contents:
    outputs = tuple((o.path, o.format, o.schema_, o.asset_role) for o in manifest.outputs)
    return Contents(start=manifest.start_datetime, end=manifest.end_datetime, bbox=manifest.bbox,
                    outputs=outputs[:MAX_ITEM_FILES], truncated=len(outputs) > MAX_ITEM_FILES,
                    properties=tuple((key, tuple(v) if isinstance(v, list) else v)
                                     for key, v in manifest.properties.items()),
                    manifest_path=manifest_path, folder=folder)


class ContentsCache:
    """(id, version, location) -> Contents, the least recently used dropped past `limit`. A version never
    changes, and the location in the key keeps a re-published one apart."""

    def __init__(self, limit: int = MAX_CONTENTS):
        self._known: OrderedDict[tuple[str, str, str], Contents] = OrderedDict()
        self._lock, self._limit = threading.Lock(), limit

    def get(self, key: tuple[str, str, str]) -> Contents | None:
        with self._lock:
            found = self._known.get(key)
            if found is not None:
                self._known.move_to_end(key)
            return found

    def put(self, key: tuple[str, str, str], contents: Contents) -> None:
        with self._lock:
            self._known[key] = contents
            self._known.move_to_end(key)
            while len(self._known) > self._limit:
                self._known.popitem(last=False)


# ---- Items


def period(entry: DataSource, contents: Contents) -> tuple[datetime, datetime] | None:
    """The time an Item is about: its manifest's period, else its extent's; None without either."""
    if contents.start is not None:
        return contents.start, contents.end
    if entry.extent is not None and entry.extent.start_datetime is not None:
        return entry.extent.start_datetime, entry.extent.end_datetime
    return None


def place(entry: DataSource, contents: Contents) -> list[float] | None:
    if contents.bbox is not None:
        return list(contents.bbox)
    if entry.extent is not None and entry.extent.bbox is not None:
        return list(entry.extent.bbox)
    return None


def media_type(path: str, fmt: str | None = None) -> str:
    return MEDIA_TYPES.get(fmt or "") or mimetypes.guess_type(path)[0] or "application/octet-stream"


def assets(entry: DataSource, contents: Contents, base: str, bucket: str) -> dict[str, dict]:
    """The Item's assets: hosted data's files linked through /data/.../files/ (stable: the link redirects to a
    signed one), a store of many objects (Zarr) by its s3 address; external data's URL as given."""
    if entry.url is not None:
        found: dict[str, Any] = {"href": entry.url, "roles": ["data"], "title": entry.title}
        if entry.url.startswith("s3://"):
            found["hydrowf:storage"] = "s3"            # no guessed https link: endpoints differ
        return {"data": found}
    link = f"{base}/{path_of(entry)}/files/"
    if contents.single is not None:
        return {contents.single: {"href": link + quote(contents.single), "type": media_type(contents.single),
                                  "roles": ["data"]}}
    if contents.manifest_path is not None:
        out = {}
        for path, fmt, schema, role in contents.outputs:
            store = fmt in DIRECTORY_FORMATS               # many objects: its s3 address, no single download
            found = {"type": media_type(path, fmt), "roles": [role], "hydrowf:format": fmt,
                     "href": f"s3://{bucket}/{contents.folder}{path}" if store else link + quote(path)}
            if schema:
                found["hydrowf:schema"] = schema
            out[path] = found
        out.setdefault(contents.manifest_path, {"href": link + quote(contents.manifest_path), "type": JSON,
                                                "roles": ["metadata"]})
        return out
    return {path: {"href": link + quote(path), "type": media_type(path), "roles": ["data"]}
            for path in contents.files}


def item(entry: DataSource, contents: Contents, base: str, bucket: str) -> dict | None:
    """The STAC Item of a data source, or None when it has no time (or is Iceberg tables). ValueError or
    OverflowError for a time UTC can't say (the caller skips that one entry)."""
    if entry.tables is not None or (when := period(entry, contents)) is None:
        return None
    start, end = when
    root, collection = f"{base}/stac", ogc_id(entry.type.id)
    properties: dict[str, Any] = {k: list(v) if isinstance(v, tuple) else v for k, v in contents.properties}
    properties.update({                                 # the tool's first: the platform's always win
        "title": entry.title, "datetime": utc_text(start) if start == end else None,
        "start_datetime": utc_text(start), "end_datetime": utc_text(end),
        "hydrowf:owner": entry.owner, "hydrowf:type": f"{entry.type.id}@{entry.type.version}",
        "hydrowf:hosted": entry.location is not None,
    })
    if entry.description:
        properties["description"] = entry.description
    if entry.produced_by is not None:
        properties["hydrowf:produced_by"] = entry.produced_by.model_dump(mode="json", exclude_none=True,
                                                                         exclude={"configs"})
        if entry.produced_by.configs:                   # flat (once), to find what was made with a config
            properties["hydrowf:configs"] = [f"{c.id}@{c.version}" for c in entry.produced_by.configs]
    if contents.truncated:
        properties["hydrowf:files_truncated"] = True
    found: dict[str, Any] = {
        "type": "Feature", "stac_version": STAC_VERSION, "id": item_id(entry), "collection": collection,
        "geometry": None, "properties": properties,
        "links": [
            {"rel": "self", "type": GEOJSON, "href": f"{root}/collections/{collection}/items/{item_id(entry)}"},
            {"rel": "parent", "type": JSON, "href": f"{root}/collections/{collection}"},
            {"rel": "collection", "type": JSON, "href": f"{root}/collections/{collection}"},
            {"rel": "root", "type": JSON, "href": root},
            # describedby, not alternate: the entry isn't another STAC form of the Item, and STAC Browser loads
            # an alternate JSON link as STAC; this one it lists, and opens in a new tab
            {"rel": "describedby", "type": JSON, "href": f"{base}/{path_of(entry)}", "title": "the data source"},
        ],
        "assets": assets(entry, contents, base, bucket),
    }
    if (bbox := place(entry, contents)) is not None:
        west, south, east, north = bbox
        found["bbox"] = bbox
        found["geometry"] = {"type": "Polygon", "coordinates": [
            [[west, south], [east, south], [east, north], [west, north], [west, south]]]}
    return found


# ---- Collections and the landing page


def collections(items: list[dict], datatypes: list[DataType], base: str) -> list[dict]:
    """One Collection per datatype with Items, by id: titled by its newest datatype version the caller may use."""
    by_type: dict[str, list[dict]] = {}
    for found in items:
        by_type.setdefault(found["collection"], []).append(found)
    named: dict[str, list[DataType]] = {}
    for datatype in datatypes:
        named.setdefault(ogc_id(datatype.id), []).append(datatype)
    return [collection(cid, by_type[cid], named.get(cid, []), base) for cid in sorted(by_type)]


def collection(cid: str, items: list[dict], datatypes: list[DataType], base: str) -> dict:
    newest = max(datatypes, key=lambda d: version_key(d.version)) if datatypes else None
    boxes = [found["bbox"] for found in items if "bbox" in found]
    bbox = ([min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)]
            if boxes else WORLD)
    start = min(datetime.fromisoformat(found["properties"]["start_datetime"]) for found in items)
    end = max(datetime.fromisoformat(found["properties"]["end_datetime"]) for found in items)
    root = f"{base}/stac"
    return {
        "type": "Collection", "stac_version": STAC_VERSION, "id": cid,
        "title": newest.title if newest else cid,
        "description": (newest.description or newest.title) if newest else cid,
        "license": "other",
        "extent": {"spatial": {"bbox": [bbox]}, "temporal": {"interval": [[utc_text(start), utc_text(end)]]}},
        "links": [
            {"rel": "self", "type": JSON, "href": f"{root}/collections/{cid}"},
            {"rel": "parent", "type": JSON, "href": root},
            {"rel": "root", "type": JSON, "href": root},
            {"rel": "items", "type": GEOJSON, "href": f"{root}/collections/{cid}/items"},
        ],
    }


def landing(found: list[dict], base: str) -> dict:
    root = f"{base}/stac"
    return {
        "type": "Catalog", "stac_version": STAC_VERSION, "id": "hydrowf", "title": "hydrowf data",
        "description": "Data on the hydrowf platform: public data, and with a token your own.",
        "conformsTo": CONFORMANCE,
        "links": [
            {"rel": "self", "type": JSON, "href": root},
            {"rel": "root", "type": JSON, "href": root},
            {"rel": "conformance", "type": JSON, "href": f"{root}/conformance"},
            {"rel": "data", "type": JSON, "href": f"{root}/collections"},
            {"rel": "service-doc", "type": "text/html", "href": DOCS, "title": "The STAC catalog (docs/ogc.md)"},
            {"rel": "search", "type": GEOJSON, "href": f"{root}/search", "method": "GET"},
            {"rel": "search", "type": GEOJSON, "href": f"{root}/search", "method": "POST"},
            *({"rel": "child", "type": JSON, "href": f"{root}/collections/{c['id']}", "title": c["title"]}
              for c in found),
        ],
    }


def one(found: list[dict], what: str) -> dict:
    if not found:
        raise NotFound(f"no {what}")
    return found[0]


# ---- search


@dataclass(frozen=True)
class Search:
    boxes: tuple[tuple[float, float, float, float], ...] | None = None   # bbox or intersects; antimeridian: two
    start: datetime | None = None              # None: open
    end: datetime | None = None
    collections: frozenset[str] | None = None
    ids: frozenset[str] | None = None
    limit: int = DEFAULT_LIMIT
    offset: int = 0


def instant(text: str) -> datetime | None:
    if text in ("", ".."):
        return None
    try:
        value = datetime.fromisoformat(text)
    except ValueError as err:
        raise BadSearch(f"datetime: {text!r} is not an RFC 3339 date-time") from err
    if value.tzinfo is None:
        raise BadSearch(f"datetime: {text!r} has no time zone (end it with Z)")
    return value


def names(value: object, what: str) -> frozenset[str] | None:
    """A list of names: a JSON list, or comma-separated text (GET)."""
    if value is None:
        return None
    if isinstance(value, str):
        value = [part for part in value.split(",") if part]
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise BadSearch(f"{what} is a list of names")
    return frozenset(value)


def number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def bbox_boxes(value: object) -> tuple[tuple[float, float, float, float], ...]:
    """The boxes a bbox covers: [w, s, e, n] or 3D [w, s, low, e, n, high] (height is ignored); west > east
    crosses the antimeridian, which is two boxes."""
    if isinstance(value, str):
        try:
            value = [float(part) for part in value.split(",")]
        except ValueError as err:
            raise BadSearch("bbox is west,south,east,north") from err
    if not isinstance(value, list) or len(value) not in (4, 6) or not all(number(v) for v in value):
        raise BadSearch("bbox is [west, south, east, north], or 3D [west, south, low, east, north, high]")
    west, south, east, north = (value if len(value) == 4 else [value[0], value[1], value[3], value[4]])
    if not (-180 <= west <= 180 and -180 <= east <= 180 and -90 <= south <= north <= 90):
        raise BadSearch("bbox is WGS84 degrees, south <= north")
    if west <= east:
        return ((float(west), float(south), float(east), float(north)),)
    return ((float(west), float(south), 180.0, float(north)), (-180.0, float(south), float(east), float(north)))


def envelope(geometry: object) -> tuple[float, float, float, float]:
    """The box around a GeoJSON geometry (intersects is matched by it: approximate for shapes that aren't
    boxes)."""
    if not isinstance(geometry, dict) or geometry.get("type") not in GEOMETRIES:
        raise BadSearch(f"intersects is a GeoJSON geometry ({', '.join(sorted(GEOMETRIES))})")
    points: list[tuple[float, float]] = []

    def walk(node: object, depth: int) -> None:          # GeoJSON nests coordinates 4 deep at most
        if isinstance(node, list) and len(node) >= 2 and all(number(v) for v in node):
            points.append((float(node[0]), float(node[1])))
        elif isinstance(node, list) and depth < 4:
            for child in node:
                walk(child, depth + 1)
        else:
            raise BadSearch("intersects: coordinates are numbers, nested as GeoJSON nests them")
    if geometry["type"] == "GeometryCollection":
        parts = geometry.get("geometries")
        if not isinstance(parts, list) or not parts:
            raise BadSearch("intersects: a GeometryCollection has geometries")
        if any(isinstance(part, dict) and part.get("type") == "GeometryCollection" for part in parts):
            raise BadSearch("intersects: a GeometryCollection isn't nested")
        boxes = [envelope(part) for part in parts]
        return min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)
    walk(geometry.get("coordinates"), 0)
    if not points or not all(-180 <= x <= 180 and -90 <= y <= 90 for x, y in points):
        raise BadSearch("intersects: coordinates are WGS84 lon, lat")
    xs, ys = [x for x, _ in points], [y for _, y in points]
    return min(xs), min(ys), max(xs), max(ys)


def whole(value: object, what: str, default: int) -> int:
    """A whole number from a query (text) or a JSON body (an int, never a bool or a fraction)."""
    if value is None:
        return default
    if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 9:
        return int(value)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise BadSearch(f"{what} is a whole number")


def search_from(params: dict) -> Search:
    """The search a GET's query or a POST's body asks for. BadSearch for one it can't read."""
    params = {k: v for k, v in params.items() if k != "f"}           # pygeoapi's format parameter
    unknown = set(params) - {"bbox", "intersects", "datetime", "collections", "ids", "limit", "token"}
    if unknown:
        raise BadSearch(f"unknown search parameters: {', '.join(sorted(unknown))}")
    if "bbox" in params and "intersects" in params:
        raise BadSearch("bbox and intersects: one or the other")
    boxes = None
    if params.get("bbox") is not None:
        boxes = bbox_boxes(params["bbox"])
    elif params.get("intersects") is not None:
        intersects = params["intersects"]
        if isinstance(intersects, str):
            try:
                intersects = json.loads(intersects)
            except (ValueError, RecursionError) as err:
                raise BadSearch("intersects is a GeoJSON geometry") from err
        boxes = (envelope(intersects),)
    start = end = None
    if (when := params.get("datetime")) is not None:
        if not isinstance(when, str):
            raise BadSearch("datetime is text: an instant, or start/end (.. for open)")
        first, slash, last = when.partition("/")
        start, end = instant(first), instant(last) if slash else instant(first)
        if not slash and start is None:
            raise BadSearch("datetime: an instant can't be open")
        if start is not None and end is not None and start > end:
            raise BadSearch("datetime: its start is after its end")
    limit, offset = whole(params.get("limit"), "limit", DEFAULT_LIMIT), whole(params.get("token"), "token", 0)
    if limit < 1:
        raise BadSearch("limit is at least 1")
    return Search(boxes, start, end, names(params.get("collections"), "collections"), names(params.get("ids"), "ids"),
                  min(limit, MAX_LIMIT), offset)


def matches(found: dict, search: Search) -> bool:
    if search.collections is not None and found["collection"] not in search.collections:
        return False
    if search.ids is not None and found["id"] not in search.ids:
        return False
    if search.boxes is not None:
        box = found.get("bbox")
        if box is None or not any(box[0] <= b[2] and b[0] <= box[2] and box[1] <= b[3] and b[1] <= box[3]
                                  for b in search.boxes):
            return False
    properties = found["properties"]
    start, end = (datetime.fromisoformat(properties["start_datetime"]),
                  datetime.fromisoformat(properties["end_datetime"]))
    if search.end is not None and start > search.end:
        return False
    if search.start is not None and end < search.start:
        return False
    return True


def page(items: list[dict], search: Search, url: str, method: str, body: dict | None = None) -> dict:
    """A FeatureCollection of the Items that match, one page of them: a `self` link to this page and a `next`
    link while there are more (GET repeats `url` with the next token; POST names the body to send again)."""
    hits = [found for found in items if matches(found, search)]
    shown = hits[search.offset:search.offset + search.limit]
    body = dict(body or {})

    def link(rel: str, params: dict) -> dict:
        if method == "POST":
            return {"rel": rel, "type": GEOJSON, "href": url, "method": "POST", "body": params}
        query = urlencode(params)
        return {"rel": rel, "type": GEOJSON, "href": f"{url}?{query}" if query else url}
    links = [link("self", body)]
    if search.offset + search.limit < len(hits):
        links.append(link("next", {**body, "token": str(search.offset + search.limit)}))
    return {"type": "FeatureCollection", "features": shown, "links": links,
            "numberMatched": len(hits), "numberReturned": len(shown)}


def in_collection(search: Search, collection_id: str) -> Search:
    return replace(search, collections=frozenset({collection_id}))


def ordered(items: list[dict]) -> list[dict]:
    """A stable order for paging: by collection, then id."""
    return sorted(items, key=lambda found: (found["collection"], found["id"]))
