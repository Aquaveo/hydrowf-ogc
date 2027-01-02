"""STAC Items for job outputs, from the manifest the producing tool writes.

A tool whose output is a directory of cloud-native files (its datatype: `driver: stac`, `item_from`,
by default manifest.json) writes a manifest at the top of that directory. A job's results then carry one
STAC 1.1 Item per such output (hydrowf_ogc.manager), built here from the manifest alone: nothing here
knows a tool, a model or a domain, so any tool that writes the manifest gets Items.

The manifest, as far as Items read it (anything else in it is the tool's own and kept out of the Item):

    {
      "manifest_version": "0.2",
      "tool": {"name": "to-parquet", "version": "0.2.0"},            # optional
      "run_id": "...", "created_at": "2026-11-20T16:00:00+00:00",   # optional
      "bbox": [-71.3, 44.9, -70.9, 45.2],                           # optional: WGS84 lon/lat, west <= east
      "start_datetime": "...", "end_datetime": "...",               # optional, both or neither
      "inputs": [{"path": "config/settings.json", "sha256": "..."}],
      "properties": {"model:components": ["snow", "soil", "routing"]},          # optional, manifest 0.6
      "outputs": [{"path": "timeseries/catchment.parquet", "format": "parquet",
                   "schema": "example.timeseries@1.0.0"}, ...]
    }

Each output is an asset, keyed by its path below the directory. A path is a plain relative key (the
characters an input key may use, no empty, `.` or `..` part), so an asset stays inside the directory
and its s3 address can be another pipeline's input. A manifest that breaks any of this gives no Item.

`properties` are the tool's own Item properties, copied as they are: each key namespaced (`prefix:name`,
never `hydrowf:`, which is the platform's), each value a string, number, boolean or list of strings.

Without bbox the Item's geometry is null (valid STAC, but it can't be found by area); without a period
its datetime is the job's finish time.
"""
from __future__ import annotations

import mimetypes
from datetime import datetime, timezone
from typing import Annotated, Any, Optional, Union

from botocore.exceptions import ClientError
from pydantic import (AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field, FiniteFloat, ValidationError,
                      model_validator)

from hydrowf_ogc.downloads import Presigner, clean_key

MAX_MANIFEST = 1024 * 1024           # bytes read from a manifest, at most
MAX_ASSETS = 1000                    # outputs a manifest may list (MAX_LISTED files are listed per directory)
STAC_VERSION = "1.1.0"
ALTERNATE = "https://stac-extensions.github.io/alternate-assets/v1.2.0/schema.json"

# The manifest's format -> the asset's media type (STAC best practices); others are typed by file name.
MEDIA_TYPES = {
    "cog": "image/tiff; application=geotiff; profile=cloud-optimized",
    "zarr": "application/vnd+zarr",
    "parquet": "application/vnd.apache.parquet",
    "geoparquet": "application/vnd.apache.parquet",
    "netcdf": "application/netcdf",
    "pmtiles": "application/vnd.pmtiles",
    "flatgeobuf": "application/vnd.flatgeobuf",   # not in STAC's list: the one STAC Browser opens
    "gpkg": "application/geopackage+sqlite3",
    "csv": "text/csv",
    "json": "application/json",
}
# Files typed by name only (uploads, job results) get them too: Python's table lacks .pmtiles and .fgb, and has
# .gpkg only where the system's does.
mimetypes.add_type(MEDIA_TYPES["pmtiles"], ".pmtiles")
mimetypes.add_type(MEDIA_TYPES["flatgeobuf"], ".fgb")
mimetypes.add_type(MEDIA_TYPES["gpkg"], ".gpkg")
DIRECTORY_FORMATS = {"zarr"}         # stored as many objects: no single download link, the s3 address only


def relative_key(path: str) -> str:
    if path.startswith("/") or path.endswith("/") or not clean_key(path):
        raise ValueError("a path below the output directory: A-Z a-z 0-9 . _ / - only, "
                         "with no empty, . or .. part")
    return path


RelativeKey = Annotated[str, Field(max_length=1024), AfterValidator(relative_key)]


class Lenient(BaseModel):
    model_config = ConfigDict(extra="ignore")          # the tool's own fields stay in the manifest


class Tool(Lenient):
    name: Annotated[str, Field(max_length=200)]
    version: Annotated[str, Field(max_length=32)]


class Input(Lenient):
    path: Annotated[str, Field(max_length=1024)]
    sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


ASSET_ROLES = {"data", "overview", "visual", "thumbnail"}     # the STAC roles a tool's output may take


class Output(Lenient):
    path: RelativeKey
    format: Annotated[str, Field(max_length=32)]
    schema_: Annotated[Optional[str], Field(alias="schema", max_length=200)] = None
    role: Annotated[Optional[str], Field(max_length=32)] = None     # manifest 0.5: "overview" for a map preview

    @property
    def asset_role(self) -> str:
        """Its STAC asset role: the manifest's, when it is one of ASSET_ROLES, else data."""
        return self.role if self.role in ASSET_ROLES else "data"


PROPERTY_KEY = r"^[a-z][a-z0-9_-]{0,31}:[A-Za-z][A-Za-z0-9_-]{0,63}$"
MAX_PROPERTIES = 16
PropertyText = Annotated[str, Field(max_length=200)]
# FiniteFloat: JSON's NaN and Infinity parse, but no JSON response can send them (nor an int too long to be one)
PropertyValue = Union[bool, int, FiniteFloat, PropertyText, Annotated[list[PropertyText], Field(max_length=32)]]


class Manifest(Lenient):
    manifest_version: Annotated[str, Field(max_length=16)]
    tool: Optional[Tool] = None
    run_id: Annotated[Optional[str], Field(max_length=253)] = None
    created_at: Optional[AwareDatetime] = None
    bbox: Optional[tuple[float, float, float, float]] = None
    start_datetime: Optional[AwareDatetime] = None
    end_datetime: Optional[AwareDatetime] = None
    inputs: Annotated[list[Input], Field(max_length=MAX_ASSETS)] = []
    outputs: Annotated[list[Output], Field(max_length=MAX_ASSETS)]
    properties: Annotated[dict[Annotated[str, Field(pattern=PROPERTY_KEY)], PropertyValue],
                          Field(max_length=MAX_PROPERTIES)] = {}

    @model_validator(mode="after")
    def check_space_and_time(self) -> Manifest:
        if self.bbox is not None:
            west, south, east, north = self.bbox
            if not (-180 <= west <= east <= 180 and -90 <= south <= north <= 90):
                raise ValueError("bbox is [west, south, east, north] in WGS84 degrees, west <= east")
        if (self.start_datetime is None) != (self.end_datetime is None):
            raise ValueError("start_datetime and end_datetime come together")
        if self.start_datetime and self.end_datetime and self.start_datetime > self.end_datetime:
            raise ValueError("start_datetime is after end_datetime")
        if any(key.startswith("hydrowf:") for key in self.properties):    # who owns or made it is the platform's
            raise ValueError("a tool's own properties can't be hydrowf: ones")
        paths = [o.path for o in self.outputs]
        if len(set(paths)) != len(paths):
            raise ValueError("an output path is listed twice")
        return self


def utc_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


NO_PERIOD = ("public data says when it is, so the catalog can find it: give extent.start_datetime and "
             "extent.end_datetime (the period it covers; a static dataset: its release, as both), or publish "
             "data whose manifest has a period")


def needs_period(entry: dict) -> bool:
    """Whether a data source about to be published is public and doesn't say when it is (hydrowf-registry's
    catalog_problem refuses it then)."""
    extent = entry.get("extent")
    return entry.get("visibility") == "public" and not (isinstance(extent, dict) and extent.get("start_datetime"))


class NotAManifest(ValueError):
    """The object read as a manifest isn't one (empty, too large, or not the shape above). Its message names
    the file, never its key."""


NOT_FOUND = ("404", "NoSuchKey", "NotFound")


def read_manifest(client, bucket: str, key: str) -> Manifest | None:
    """The manifest at `key`, read with `client` (an S3 client) at most MAX_MANIFEST bytes; None when there is
    no object there. NotAManifest when it is empty, too large or not a manifest; any other S3 error is raised
    as it is (the bucket can't be read)."""
    name = key.rsplit("/", 1)[-1]
    try:
        body = client.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{MAX_MANIFEST}")["Body"]
        try:
            raw = body.read(MAX_MANIFEST + 1)
        finally:
            body.close()
    except ClientError as err:
        code = err.response.get("Error", {}).get("Code")
        if code in NOT_FOUND:
            return None
        if code == "InvalidRange":                 # bytes=0-N of an empty object
            raise NotAManifest(f"{name} is not a manifest: it is empty") from err
        raise
    if len(raw) > MAX_MANIFEST:
        raise NotAManifest(f"{name} is over {MAX_MANIFEST} bytes")
    try:
        return Manifest.model_validate_json(raw)
    except ValidationError as err:
        first = err.errors()[0]
        where = ".".join(str(part) for part in first["loc"]) or "manifest"
        raise NotAManifest(f"{name} is not a manifest: {where}: {first['msg']}") from err


def with_period(entry: dict, manifest: Manifest | None) -> dict:
    """`entry` with the manifest's period (and bbox, unless the entry gives one) as its extent. ValueError
    (NO_PERIOD) when there is no manifest, or it has no period (or one past what UTC can say)."""
    if manifest is None or manifest.start_datetime is None:
        raise ValueError(NO_PERIOD)
    extent = dict(entry.get("extent") or {})
    try:
        start, end = utc_text(manifest.start_datetime), utc_text(manifest.end_datetime)
    except OverflowError as err:                   # e.g. 0001-01-01T00:00:00+01:00
        raise ValueError("the manifest's period is past what UTC can say") from err
    extent.update(start_datetime=start, end_datetime=end)
    if manifest.bbox is not None and extent.get("bbox") is None:
        extent["bbox"] = list(manifest.bbox)
    return {**entry, "extent": extent}


def asset(output: Output, s3_url: str, presigner: Presigner) -> dict[str, Any]:
    """One output as a STAC asset. href downloads it (presigned: it expires) when it is a single object;
    a store of many objects (Zarr) has its s3 address only. The s3 address, which lasts, is the
    `s3` alternate either way."""
    s3 = s3_url + output.path
    kind = MEDIA_TYPES.get(output.format) or mimetypes.guess_type(output.path)[0] or "application/octet-stream"
    found: dict[str, Any] = {"type": kind, "roles": [output.asset_role], "hydrowf:format": output.format}
    if output.schema_:
        found["hydrowf:schema"] = output.schema_
    if output.format in DIRECTORY_FORMATS:
        return {"href": s3, **found}
    return {"href": presigner.url(s3), **found, "alternate": {"s3": {"href": s3}}}


def item(*, job_id: str, output: str, s3_url: str, data: str, manifest: Manifest, manifest_path: str,
         finished_at: datetime | None, presigner: Presigner) -> dict[str, Any]:
    """The STAC Item of one job output: the directory s3_url (ending in "/"), described by `manifest`
    (read from s3_url + manifest_path). `data` is the output's datatype, id@version."""
    properties: dict[str, Any] = {}
    if manifest.start_datetime and manifest.end_datetime:
        properties.update(datetime=None, start_datetime=utc_text(manifest.start_datetime),
                          end_datetime=utc_text(manifest.end_datetime))
    else:
        when = finished_at or manifest.created_at
        if when is None:
            raise ValueError("no datetime: the manifest has no period and the job no finish time")
        properties["datetime"] = utc_text(when)
    if manifest.created_at:
        properties["created"] = utc_text(manifest.created_at)
    properties.update(manifest.properties)
    properties.update({"hydrowf:job": job_id, "hydrowf:output": output, "hydrowf:data": data})
    if manifest.tool:
        properties["hydrowf:tool"] = f"{manifest.tool.name}@{manifest.tool.version}"
    if manifest.run_id:
        properties["hydrowf:run_id"] = manifest.run_id
    if manifest.inputs:
        properties["hydrowf:inputs"] = [{"path": i.path, "sha256": i.sha256} for i in manifest.inputs]

    found: dict[str, Any] = {
        "type": "Feature",
        "stac_version": STAC_VERSION,
        "stac_extensions": [ALTERNATE],
        "id": f"{job_id}-{output}",
        "geometry": None,
        "properties": properties,
        "links": [],
        "assets": {o.path: asset(o, s3_url, presigner) for o in manifest.outputs},
    }
    if manifest.bbox:
        west, south, east, north = manifest.bbox
        found["bbox"] = list(manifest.bbox)
        found["geometry"] = {"type": "Polygon", "coordinates": [
            [[west, south], [east, south], [east, north], [west, north], [west, south]]]}
    manifest_s3 = s3_url + manifest_path
    found["assets"].setdefault(manifest_path, {
        "href": presigner.url(manifest_s3), "type": "application/json", "roles": ["metadata"],
        "alternate": {"s3": {"href": manifest_s3}}})
    return found
