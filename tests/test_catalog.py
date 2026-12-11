"""The STAC catalog under /ogc/stac (hydrowf-core design user-data.md 7.2; catalog.py).

Every Catalog, Collection and Item answer is validated against the STAC 1.1.0 JSON schemas, vendored in
tests/fixtures/stac-schemas (no network)."""
import copy
import io
import json
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from jsonschema import Draft7Validator
from jsonschema_specifications import REGISTRY as META
from pygeoapi.config import get_config
from pygeoapi.openapi import get_oas
from referencing import Registry, Resource
from starlette.testclient import TestClient
from test_app import AUDIENCE, ISSUER, URL, StubKeys, token
from test_caller_pipelines import TokenRegistry
from test_data import FakePresigner
from test_manager import ME, SOMEONE, FakeRuntime
from test_registry_processes import CONFIG, REPO

from hydrowf_core.auth import BearerAuth
from hydrowf_ogc import app as service

SCHEMAS = Path(__file__).parent / "fixtures" / "stac-schemas"


def schemas() -> Registry:
    """Each vendored schema under the URL its $refs resolve to (common.json's own $id is misspelled upstream)."""
    resources = []
    for path in SCHEMAS.rglob("*.json"):
        relative = path.relative_to(SCHEMAS).as_posix()
        url = (f"https://geojson.org/schema/{path.name}" if relative.startswith("geojson/")
               else f"https://schemas.stacspec.org/v1.1.0/{relative}")
        resources.append((url, Resource.from_contents(json.loads(path.read_text()))))
    return META.with_resources(resources)


REGISTRY = schemas()


def valid(document: dict, kind: str) -> dict:
    """`document` after checking it against the STAC schema of `kind` (item, collection, catalog)."""
    spec = {"item": "item-spec/json-schema/item.json", "collection": "collection-spec/json-schema/collection.json",
            "catalog": "catalog-spec/json-schema/catalog.json"}[kind]
    schema = REGISTRY.contents(f"https://schemas.stacspec.org/v1.1.0/{spec}")
    errors = sorted(Draft7Validator(schema, registry=REGISTRY).iter_errors(document), key=str)
    assert not errors, [f"{list(e.absolute_path)}: {e.message}" for e in errors[:3]]
    return document


# ---- the data: a public upload with a manifest, a one-file entry, external data, a private folder

GPKG = {"id": "hydrowf/hydrofabric-gpkg", "version": "1.0.0"}
UPLOAD_DIR = f"users/{ME}/data/alice/basin/1.0.0/c1/"
UPLOAD = {"kind": "data", "id": "alice/basin", "version": "1.0.0", "title": "My basin", "type": GPKG,
          "visibility": "public", "owner": ME, "location": UPLOAD_DIR,
          "extent": {"start_datetime": "2021-01-01T00:00:00Z", "end_datetime": "2021-06-30T00:00:00Z"}}
MANIFEST = {"manifest_version": "0.2", "bbox": [-71.3, 44.9, -70.9, 45.2],
            "start_datetime": "2021-01-01T00:00:00Z", "end_datetime": "2021-06-30T00:00:00Z",
            "outputs": [{"path": "basin.gpkg", "format": "other"}, {"path": "flows.zarr", "format": "zarr"},
                        {"path": "preview/basin.tif", "format": "cog", "role": "overview"}],
            "properties": {"ngen:models": ["SLOTH", "NoahOWP", "CFE"]}}
REGION = {"kind": "data", "id": "hydrowf/conus-region", "version": "1.0.0", "title": "CONUS region", "type": GPKG,
          "visibility": "public", "owner": "tool-authors",
          "location": "platform/hydrowf/conus-region/1.0.0/c1/region.gpkg",
          "extent": {"bbox": [-125, 24, -66, 50], "start_datetime": "2022-03-01T00:00:00Z",
                     "end_datetime": "2022-03-01T00:00:00Z"}}
FORCING_TYPE = {"id": "hydrowf/nwm-retrospective-forcing", "version": "1.0.0"}
REMOTE = {"kind": "data", "id": "bob/era5", "version": "1.0.0", "title": "ERA5 subset", "type": FORCING_TYPE,
          "visibility": "public", "owner": SOMEONE, "url": "s3://era5-pds/subset/",
          "extent": {"bbox": [-80, 40, -70, 45], "start_datetime": "1990-01-01T00:00:00Z",
                     "end_datetime": "1999-12-31T00:00:00Z"}}
PRIVATE_DIR = f"users/{ME}/data/alice/draft/1.0.0/c2/"
PRIVATE = {"kind": "data", "id": "alice/draft", "version": "1.0.0", "title": "Draft", "type": GPKG,
           "visibility": "owner", "owner": ME, "location": PRIVATE_DIR,
           "extent": {"start_datetime": "2023-01-01T00:00:00Z", "end_datetime": "2023-01-31T00:00:00Z"}}
TIMELESS = {"kind": "data", "id": "bob/old", "version": "1.0.0", "title": "Published before the rule",
            "type": FORCING_TYPE, "visibility": "public", "owner": SOMEONE, "url": "https://example.org/old.nc"}
OURS = {"alice:basin@1.0.0", "hydrowf:conus-region@1.0.0", "bob:era5@1.0.0", "alice:draft@1.0.0", "bob:old@1.0.0"}

OBJECTS = {UPLOAD_DIR + "basin.gpkg": 10, UPLOAD_DIR + "flows.zarr/.zgroup": 2, UPLOAD_DIR + "manifest.json": 1,
           REGION["location"]: 7, PRIVATE_DIR + "a.gpkg": 3, PRIVATE_DIR + "b.gpkg": 4}


class ManifestPresigner(FakePresigner):
    """FakePresigner whose lister also reads objects (get_object): the manifest; counts the reads."""

    def __init__(self, objects, contents):
        super().__init__(objects)
        self.contents, self.reads = contents, 0

    refused: set = set()                                   # keys answered 403 (one entry's, not the bucket's)

    def get_object(self, Bucket, Key, Range=None):
        self._call("get")
        self.reads += 1
        if Key in self.refused:
            raise ClientError({"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
                              "GetObject")
        if Key not in self.contents:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.contents[Key])}


@pytest.fixture
def registry():
    fake = TokenRegistry(own={ME: [PRIVATE]})
    fake.public += [UPLOAD, REGION, REMOTE, TIMELESS]
    return fake


@pytest.fixture
def presigner():
    return ManifestPresigner(OBJECTS, {UPLOAD_DIR + "manifest.json": json.dumps(MANIFEST).encode()})


@pytest.fixture
def client(registry, presigner, monkeypatch):
    monkeypatch.setenv("PYGEOAPI_CONFIG", str(CONFIG))
    monkeypatch.setenv("PYGEOAPI_SERVER_URL", URL)
    monkeypatch.setenv("HYDROWF_REGISTRY", str(REPO / "registry" / "entries.yaml"))
    monkeypatch.delenv("HYDROWF_REGISTRY_URL", raising=False)
    config = get_config()
    manager = config["server"]["manager"]
    manager.update(runtime=FakeRuntime(), registry_fetch=registry, presigner=presigner)
    manager["connection"]["registry"] = {"url": "http://registry.test", "ttl": 1}
    config["resources"] = {}
    app = service.create_app(config, get_oas(copy.deepcopy(config)), BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()))
    return TestClient(app, base_url="http://testserver")


ME_HEADERS = {"Authorization": f"Bearer {token(sub=ME)}"}
ROOT = f"{URL}/stac"


def ours(features):
    return sorted(f["id"] for f in features if f["id"] in OURS)


def search(client, headers=None, **params):
    response = client.get("/ogc/stac/search", params=params, headers=headers or {})
    assert response.status_code == 200, response.text
    return response.json()


# ---- the catalog and its collections


def test_the_landing_page_is_a_catalog_of_its_collections(client):
    landing = valid(client.get("/ogc/stac").json(), "catalog")
    assert "https://api.stacspec.org/v1.0.0/item-search" in landing["conformsTo"]
    children = {link["href"] for link in landing["links"] if link["rel"] == "child"}
    assert {f"{ROOT}/collections/hydrowf:hydrofabric-gpkg",
            f"{ROOT}/collections/hydrowf:nwm-retrospective-forcing"} <= children


def test_conformance_names_the_api(client):
    assert "https://api.stacspec.org/v1.0.0/core" in client.get("/ogc/stac/conformance").json()["conformsTo"]


def test_a_collection_spans_its_items(client):
    gpkg = valid(client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg").json(), "collection")
    assert gpkg["extent"]["spatial"]["bbox"] == [[-125, 24, -66, 50]]               # anonymous: public Items only
    assert gpkg["extent"]["temporal"]["interval"] == [["2021-01-01T00:00:00Z", "2022-03-01T00:00:00Z"]]
    assert gpkg["title"] == "Hydrofabric as a GeoPackage (ngen layout)"            # its datatype's
    listed = client.get("/ogc/stac/collections").json()["collections"]
    for found in listed:
        valid(found, "collection")


def test_a_collection_without_items_isnt_there(client):
    assert client.get("/ogc/stac/collections/hydrowf:hydrofabric").status_code == 404       # Iceberg: no Items
    assert client.get("/ogc/stac/collections/hydrowf:nope").status_code == 404


# ---- Items


def test_a_hosted_items_assets_come_from_its_manifest(client):
    found = valid(client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg/items/alice:basin@1.0.0").json(),
                  "item")
    assert found["bbox"] == [-71.3, 44.9, -70.9, 45.2] and found["geometry"]["type"] == "Polygon"
    properties = found["properties"]
    assert (properties["start_datetime"], properties["end_datetime"]) == ("2021-01-01T00:00:00Z",
                                                                          "2021-06-30T00:00:00Z")
    assert properties["datetime"] is None and properties["hydrowf:hosted"] is True
    assert properties["hydrowf:owner"] == ME and properties["hydrowf:type"] == "hydrowf/hydrofabric-gpkg@1.0.0"
    assert properties["ngen:models"] == ["SLOTH", "NoahOWP", "CFE"]                      # the tool's own
    assets = found["assets"]
    assert assets["basin.gpkg"]["href"] == f"{URL}/data/alice/basin/1.0.0/files/basin.gpkg"     # stable link
    assert assets["flows.zarr"]["href"] == f"s3://my-bucket/{UPLOAD_DIR}flows.zarr"            # a store: s3
    assert assets["manifest.json"]["roles"] == ["metadata"]
    assert assets["preview/basin.tif"]["roles"] == ["overview"] and assets["basin.gpkg"]["roles"] == ["data"]


def test_an_item_made_with_configs_names_them_and_one_without_doesnt():
    from datetime import datetime, timezone

    from hydrowf_core.models.entries import DataSource
    from hydrowf_ogc.catalog import Contents, item
    produced = {"job": "job-1", "pipeline": {"id": "hydrowf/ngiab-realization-run", "version": "0.2.0"},
                "step": "to-cng", "output": "cng"}
    kept = {"kind": "data", "id": "alice/lstm-run", "version": "1.0.0", "title": "LSTM run", "owner": ME,
            "type": {"id": "hydrowf/ngen-cng", "version": "2.0.0"}, "location": f"users/{ME}/runs/job-1/to-cng/cng/"}
    when = Contents(start=datetime(2017, 10, 1, tzinfo=timezone.utc), end=datetime(2018, 5, 31, tzinfo=timezone.utc))
    used = {**produced, "configs": [{"id": "alice/my-lstm", "version": "0.1.0"}]}
    found = item(DataSource.model_validate({**kept, "produced_by": used}), when, URL, "my-bucket")
    assert found["properties"]["hydrowf:configs"] == ["alice/my-lstm@0.1.0"]
    assert "configs" not in found["properties"]["hydrowf:produced_by"]          # said once, flat
    found = item(DataSource.model_validate({**kept, "produced_by": produced}), when, URL, "my-bucket")
    assert "hydrowf:configs" not in found["properties"]


def test_a_public_entries_item_link_in_data_answers_with_its_item(client):
    [entry] = [d for d in client.get("/ogc/data").json()["data"] if d["id"] == "hydrowf/conus-region"]
    [link] = [link for link in entry["links"] if link["rel"] == "item"]
    found = client.get(link["href"].removeprefix(URL.removesuffix("/ogc")))
    assert found.status_code == 200 and valid(found.json(), "item")["id"] == "hydrowf:conus-region@1.0.0"


def test_a_one_file_item_has_that_file(client):
    found = valid(client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg/items/hydrowf:conus-region@1.0.0")
                  .json(), "item")
    assert list(found["assets"]) == ["region.gpkg"]
    assert found["properties"]["datetime"] == "2022-03-01T00:00:00Z"                 # a period of one instant


def test_external_data_is_its_url_never_fetched(client, presigner):
    found = valid(client.get("/ogc/stac/collections/hydrowf:nwm-retrospective-forcing/items/bob:era5@1.0.0")
                  .json(), "item")
    assert found["assets"] == {"data": {"href": "s3://era5-pds/subset/", "roles": ["data"], "title": "ERA5 subset",
                                        "hydrowf:storage": "s3"}}
    assert found["properties"]["hydrowf:hosted"] is False
    assert not any("era5" in str(call) for call in presigner.calls)


def test_data_without_a_period_isnt_an_item(client):
    assert client.get("/ogc/stac/collections/hydrowf:nwm-retrospective-forcing/items/bob:old@1.0.0").status_code \
        == 404
    assert "bob:old@1.0.0" not in ours(search(client, limit=1000)["features"])


def test_private_data_is_its_owners_only(client):
    anonymous = ours(search(client, limit=1000)["features"])
    mine = search(client, ME_HEADERS, limit=1000)
    assert "alice:draft@1.0.0" not in anonymous and "alice:draft@1.0.0" in ours(mine["features"])
    draft = next(f for f in mine["features"] if f["id"] == "alice:draft@1.0.0")
    assert sorted(valid(draft, "item")["assets"]) == ["a.gpkg", "b.gpkg"]           # no manifest: its files


def test_an_answer_with_a_token_is_never_kept_by_a_shared_cache(client):
    assert client.get("/ogc/stac/search", headers=ME_HEADERS).headers["Cache-Control"] == "private, no-store"
    assert "Cache-Control" not in client.get("/ogc/stac/search").headers


# ---- search


@pytest.mark.parametrize("params, expected", [
    ({"bbox": "-72,44,-70,46"}, ["alice:basin@1.0.0", "hydrowf:conus-region@1.0.0", "bob:era5@1.0.0"]),
    ({"bbox": "-124,25,-100,30"}, ["hydrowf:conus-region@1.0.0"]),
    ({"datetime": "2021-03-01T00:00:00Z"}, ["alice:basin@1.0.0"]),                  # an instant inside a period
    ({"datetime": "2021-07-01T00:00:00Z/.."}, ["hydrowf:conus-region@1.0.0"]),       # open end
    ({"datetime": "../1995-01-01T00:00:00Z"}, ["bob:era5@1.0.0"]),                    # open start
    ({"collections": "hydrowf:nwm-retrospective-forcing"}, ["bob:era5@1.0.0"]),
    ({"ids": "alice:basin@1.0.0,bob:era5@1.0.0"}, ["alice:basin@1.0.0", "bob:era5@1.0.0"]),
], ids=["bbox", "bbox-narrow", "instant", "open-end", "open-start", "collections", "ids"])
def test_search_by_place_time_collection_and_id(client, params, expected):
    found = search(client, limit=1000, **params)
    assert ours(found["features"]) == sorted(expected)
    for feature in found["features"]:
        valid(feature, "item")


def test_search_pages_with_a_next_token(client):
    first = search(client, limit=1)
    assert first["numberReturned"] == 1 and first["numberMatched"] > 1
    [following] = [link for link in first["links"] if link["rel"] == "next"]
    second = client.get(following["href"].removeprefix(URL.rsplit("/ogc", 1)[0])).json()
    assert second["features"][0]["id"] != first["features"][0]["id"]


def test_a_post_search_takes_a_body_and_pages_by_body(client):
    response = client.post("/ogc/stac/search", json={"collections": ["hydrowf:hydrofabric-gpkg"], "limit": 1})
    assert response.status_code == 200 and response.headers["Content-Type"].startswith("application/geo+json")
    answer = response.json()
    [following] = [link for link in answer["links"] if link["rel"] == "next"]
    assert following["method"] == "POST" and following["body"]["token"] == "1"


@pytest.mark.parametrize("params", [
    {"bbox": "1,2,3"}, {"bbox": "0,10,5,-10"}, {"datetime": "yesterday"}, {"datetime": "2021-01-01T00:00:00"},
    {"datetime": "2022-01-01T00:00:00Z/2021-01-01T00:00:00Z"}, {"datetime": ".."}, {"limit": "0"},
    {"limit": "1.5"}, {"token": "-1"}, {"filter": "x"}, {"bbox": "-72,44,-70,46", "intersects": "{}"},
    {"intersects": '{"type": "Circle", "coordinates": [0, 0]}'}, {"limit": "²"}, {"token": "9" * 5000},
    {"intersects": json.dumps({"type": "Polygon", "coordinates": [[[[[[0, 0]]]]]]})},
], ids=["bbox-3", "bbox-south-north", "not-a-time", "no-zone", "backwards", "open-instant", "limit-0",
        "limit-fraction", "token", "unknown", "bbox-and-intersects", "not-a-geometry", "superscript-digit",
        "huge-token", "too-deep"])
def test_a_search_it_cant_read_is_a_400(client, params):
    response = client.get("/ogc/stac/search", params=params)
    assert response.status_code == 400 and response.json()["code"] == "InvalidParameterValue"


# ---- the bucket, asked once per version


def test_a_manifest_is_read_once_per_version(client, presigner):
    client.get("/ogc/stac/search")
    client.get("/ogc/stac/search")
    assert presigner.reads == 1


def test_an_unreachable_bucket_serves_items_from_their_extent_and_is_left_alone_a_while(client, presigner):
    presigner.down = True
    found = client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg/items/alice:basin@1.0.0").json()
    assert valid(found, "item")["assets"] == {} and "bbox" not in found          # extent: a period, no place
    asked = len(presigner.calls)
    assert asked == 1                                     # one failure: the other entries weren't asked
    presigner.down = False
    client.get("/ogc/stac/search")
    assert len(presigner.calls) == asked                  # backing off: nothing asked
    client.app.state.api.manager._bucket_down_until = 0   # the backoff over
    found = client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg/items/alice:basin@1.0.0").json()
    assert "basin.gpkg" in found["assets"]


def test_an_unreachable_registry_is_a_503(client, registry):
    registry.down = True
    assert client.get("/ogc/stac/search").status_code == 503


# ---- from another origin (STAC Browser)


def test_any_origin_may_read_the_catalog(client):
    assert client.get("/ogc/stac").headers["Access-Control-Allow-Origin"] == "*"
    preflight = client.options("/ogc/stac/search", headers={"Origin": "http://browser.test",
                                                            "Access-Control-Request-Method": "POST"})
    assert preflight.status_code == 204 and "POST" in preflight.headers["Access-Control-Allow-Methods"]


# ---- review: one bad entry, other callers, paging, preflights, spec details


def test_a_entry_whose_time_utc_cant_say_is_left_out_not_the_catalog(client, registry):
    registry.public.append({**REMOTE, "id": "bob/edge", "extent": {"start_datetime": "0001-01-01T00:00:00+01:00",
                                                                   "end_datetime": "0001-01-01T00:00:00+01:00"}})
    found = search(client, limit=1000)
    assert "bob:edge@1.0.0" not in [f["id"] for f in found["features"]]
    assert "bob:era5@1.0.0" in ours(found["features"])
    assert client.get("/ogc/stac/collections").status_code == 200


def test_another_users_token_doesnt_see_my_private_data(client):
    theirs = search(client, {"Authorization": f"Bearer {token(sub=SOMEONE)}"}, limit=1000)
    assert "alice:draft@1.0.0" not in ours(theirs["features"])


def test_a_datatype_with_only_private_items_isnt_a_collection_to_others(client, registry):
    registry.own[ME] = [{**PRIVATE, "type": {"id": "hydrowf/hydrofabric-graph", "version": "1.0.0"}}]
    anonymous = client.get("/ogc/stac").json()
    assert not any("hydrofabric-graph" in link["href"] for link in anonymous["links"])
    assert client.get("/ogc/stac/collections/hydrowf:hydrofabric-graph").status_code == 404
    mine = client.get("/ogc/stac/collections/hydrowf:hydrofabric-graph", headers=ME_HEADERS)
    assert mine.status_code == 200


def test_a_post_searchs_next_body_gives_the_next_page(client):
    first = client.post("/ogc/stac/search", json={"limit": 1}).json()
    [following] = [link for link in first["links"] if link["rel"] == "next"]
    second = client.post("/ogc/stac/search", json=following["body"]).json()
    assert second["features"][0]["id"] != first["features"][0]["id"]
    [self_link] = [link for link in first["links"] if link["rel"] == "self"]
    assert self_link["body"] == {"limit": 1}


def test_a_collections_items_page_with_next_and_self(client):
    first = client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg/items", params={"limit": 1}).json()
    rels = {link["rel"] for link in first["links"]}
    assert {"self", "next"} <= rels and first["numberMatched"] == 2
    assert client.get("/ogc/stac/collections/hydrowf:hydrofabric-gpkg/items",
                      params={"collections": "x"}).status_code == 400


def test_a_large_limit_is_capped(client):
    assert search(client, limit=5000)["numberReturned"] <= 1000


def test_a_bbox_across_the_antimeridian_and_intersects(client):
    # 170°E across 180° to 72°W: CONUS and ERA5 reach west of -72, the basin (-71.3 to -70.9) doesn't
    assert ours(search(client, bbox="170,40,-72,46")["features"]) == ["bob:era5@1.0.0", "hydrowf:conus-region@1.0.0"]
    triangle = {"type": "Polygon", "coordinates": [[[-71.2, 45.0], [-71.0, 45.0], [-71.1, 45.1], [-71.2, 45.0]]]}
    found = client.post("/ogc/stac/search", json={"intersects": triangle}).json()
    assert "alice:basin@1.0.0" in ours(found["features"])
    assert ours(search(client, bbox="-72,44,0,-70,46,100")["features"])          # 3D: height ignored


def test_the_landing_page_links_its_docs(client):
    rels = {link["rel"] for link in client.get("/ogc/stac").json()["links"]}
    assert "service-doc" in rels


GPKG_PATH = "/ogc/stac/collections/hydrowf:hydrofabric-gpkg"


@pytest.mark.parametrize("path", ["/ogc/stac", "/ogc/stac/collections", GPKG_PATH, f"{GPKG_PATH}/items",
                                  f"{GPKG_PATH}/items/alice:basin@1.0.0", "/ogc/stac/search"])
def test_every_catalog_route_answers_a_browsers_preflight(client, path):
    preflight = client.options(path, headers={"Origin": "http://browser.test", "Access-Control-Request-Method": "GET",
                                              "Access-Control-Request-Headers": "authorization"})
    assert preflight.status_code == 204 and preflight.headers["Access-Control-Allow-Origin"] == "*"
    assert "authorization" in preflight.headers["Access-Control-Allow-Headers"].lower()   # names: any case


def test_a_bad_token_is_a_401_a_browser_can_read(client):
    response = client.get("/ogc/stac", headers={"Authorization": "Bearer not-a-token"})
    assert response.status_code == 401 and response.headers["Access-Control-Allow-Origin"] == "*"


def test_a_post_body_that_isnt_an_object_is_a_400(client):
    response = client.post("/ogc/stac/search", content=b"[1, 2]", headers={"Content-Type": "application/json"})
    assert response.status_code == 400 and response.headers["Access-Control-Allow-Origin"] == "*"


def test_contents_are_kept_least_recently_used_first():
    from hydrowf_ogc.catalog import NOTHING, ContentsCache
    cache = ContentsCache(limit=2)
    cache.put(("a", "1", "x"), NOTHING)
    cache.put(("b", "1", "x"), NOTHING)
    cache.get(("a", "1", "x"))                                 # used: kept
    cache.put(("c", "1", "x"), NOTHING)
    assert cache.get(("a", "1", "x")) is NOTHING and cache.get(("b", "1", "x")) is None


def test_one_entries_refused_keys_leave_only_it_waiting(client, presigner):
    presigner.refused = {UPLOAD_DIR + "manifest.json"}
    client.get("/ogc/stac/search")
    draft = search(client, ME_HEADERS, ids="alice:draft@1.0.0")["features"][0]
    assert sorted(draft["assets"]) == ["a.gpkg", "b.gpkg"]           # read: the bucket isn't backing off
    assert client.app.state.api.manager._bucket_down_until == 0


def test_an_unexpected_error_is_a_500_a_browser_can_read(client, monkeypatch):
    def broken(base):
        raise RuntimeError("a bug")
    monkeypatch.setattr(client.app.state.api.manager, "stac_catalog", broken)
    response = client.get("/ogc/stac")
    assert response.status_code == 500 and response.headers["Access-Control-Allow-Origin"] == "*"


def test_a_entry_left_out_is_logged_once(client, registry, caplog):
    registry.public.append({**REMOTE, "id": "bob/edge", "extent": {"start_datetime": "0001-01-01T00:00:00+01:00",
                                                                   "end_datetime": "0001-01-01T00:00:00+01:00"}})
    client.get("/ogc/stac/search")
    client.get("/ogc/stac/search")
    assert sum("bob/edge@1.0.0 is left out" in r.getMessage() for r in caplog.records) == 1


def test_a_body_nested_past_the_parsers_depth_is_a_400(client):
    body = b'{"intersects": ' + b"[" * 100000 + b"]" * 100000 + b"}"
    response = client.post("/ogc/stac/search", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 400 and response.headers["Access-Control-Allow-Origin"] == "*"


@pytest.mark.parametrize("requested, allowed", [
    ("accept-language", "accept-language"),                          # what STAC Browser asks (it was refused)
    ("authorization, accept-language", "authorization, accept-language"),
    (None, "Authorization, Content-Type"),
    ("x\r\nset-cookie: a", "Authorization, Content-Type"),           # not header names: the default
    ("a," * 600, "Authorization, Content-Type"),                     # too long
], ids=["stac-browser", "with-token", "none", "malformed", "too-long"])
def test_a_preflight_allows_the_headers_a_browser_asks_for(client, requested, allowed):
    headers = {"Origin": "http://browser.test", "Access-Control-Request-Method": "GET"}
    if requested is not None:
        headers["Access-Control-Request-Headers"] = requested
    preflight = client.options("/ogc/stac", headers=headers)
    assert preflight.status_code == 204 and preflight.headers["Access-Control-Allow-Headers"] == allowed
    assert preflight.headers["Vary"] == "Access-Control-Request-Headers"


def test_an_item_links_its_entry_as_what_describes_it_not_as_another_stac_form(client):
    found = client.get(f"{GPKG_PATH}/items/alice:basin@1.0.0").json()
    rels = {link["rel"]: link["href"] for link in found["links"]}
    assert rels["describedby"] == f"{URL}/data/alice/basin/1.0.0" and "alternate" not in rels
