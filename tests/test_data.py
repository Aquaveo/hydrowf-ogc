"""Reading data sources: /datatypes, /data, one entry with its files, file links and read keys (data.py)."""
import copy

import pytest
from botocore.exceptions import EndpointConnectionError
from pygeoapi.config import get_config
from pygeoapi.openapi import get_oas
from starlette.testclient import TestClient
from test_app import AUDIENCE, ISSUER, URL, StubKeys, token
from test_caller_pipelines import TokenRegistry
from test_credentials import StubSTS, policy_of
from test_manager import ME, SOMEONE, FakeRuntime
from test_registry_processes import CONFIG, REPO

from hydrowf_core.auth import BearerAuth
from hydrowf_core.models.entries import DataSource, Parameter
from hydrowf_ogc import app as service
from hydrowf_ogc import caller
from hydrowf_ogc.credentials import Vendor
from hydrowf_ogc.data import BucketUnavailable, Files, Shapes
from hydrowf_ogc.manager import ArgoManager, BadExecuteRequest, ForbiddenInput
from hydrowf_ogc.registry import RegistryError

GPKG = {"id": "hydrowf/hydrofabric-gpkg", "version": "1.0.0"}
PLATFORM = {"kind": "data", "id": "hydrowf/conus-region", "version": "1.0.0", "title": "CONUS region",
            "type": GPKG, "visibility": "public", "owner": "tool-authors",
            "location": "platform/hydrowf/conus-region/1.0.0/c1/region.gpkg"}
MINE = {"kind": "data", "id": "alice/my-zarr", "version": "2.0.0", "title": "My zarr", "type": GPKG,
        "visibility": "owner", "owner": ME, "location": f"users/{ME}/data/alice/my-zarr/2.0.0/c2/"}
EXTERNAL = {"kind": "data", "id": "bob/noaa", "version": "1.0.0", "title": "NOAA", "type": GPKG,
            "visibility": "public", "owner": SOMEONE, "url": "https://noaa-nwm-pds.s3.amazonaws.com/x.nc"}
# An upload published with file "f" that also held "f/x": the entry is the object f, not the folder f/
BOTH = {"kind": "data", "id": "alice/both", "version": "1.0.0", "title": "f and f/x", "type": GPKG,
        "visibility": "public", "owner": ME, "location": f"users/{ME}/data/alice/both/1.0.0/c3/f"}
# A kept directory output: a key without "/", the tool's own file names
OUTPUT = {"kind": "data", "id": "alice/run", "version": "1.0.0", "title": "A run", "type": GPKG,
          "visibility": "public", "owner": ME, "location": f"users/{ME}/runs/j1/run/out"}
OBJECTS = {"platform/hydrowf/conus-region/1.0.0/c1/region.gpkg": 10,
           f"users/{ME}/data/alice/my-zarr/2.0.0/c2/zarr/.zgroup": 2,
           f"users/{ME}/data/alice/my-zarr/2.0.0/c2/zarr/0.0": 5,
           f"users/{ME}/data/alice/both/1.0.0/c3/f": 1,
           f"users/{ME}/data/alice/both/1.0.0/c3/f/x": 1,
           f"users/{ME}/runs/j1/run/out/2026-01-01T00:00 a#b.nc": 3}


class FakePresigner:
    """Presigner over an in-memory bucket (key -> size): lists folders, signs anything."""

    class _Meta:
        endpoint_url = "https://s3.example.org"

    endpoint = "https://s3.example.org"

    def __init__(self, objects):
        self.objects, self.down, self.calls = dict(objects), False, []
        self.client = type("C", (), {"meta": self._Meta()})()
        self.lister = self                 # what quota.Usage lists sizes with: list_objects_v2 pages

    def get_paginator(self, name):
        presigner = self

        class Pages:
            def paginate(self, Bucket, Prefix):
                presigner._call("list")
                yield {"Contents": [{"Key": k, "Size": size} for k, size in sorted(presigner.objects.items())
                                    if k.startswith(Prefix)]}
        return Pages()

    def _call(self, op):
        self.calls.append(op)
        if self.down:
            raise EndpointConnectionError(endpoint_url="https://s3.example.org")

    def exists(self, s3_url):
        self._call("head")
        return s3_url.removeprefix("s3://my-bucket/") in self.objects

    def list(self, s3_url, limit=1000):
        self._call("list")
        prefix = s3_url.removeprefix("s3://my-bucket/")
        prefix = prefix if prefix.endswith("/") else prefix + "/"
        found = sorted((k[len(prefix):], size) for k, size in self.objects.items() if k.startswith(prefix))
        return found[:limit], len(found) > limit

    def url(self, s3_url):
        return f"https://s3.example.org/{s3_url.removeprefix('s3://')}?X-Amz-Signature=sig"


@pytest.fixture
def registry():
    fake = TokenRegistry(own={ME: [MINE]})
    fake.public += [PLATFORM, EXTERNAL, BOTH, OUTPUT]
    return fake


@pytest.fixture
def sts():
    return StubSTS()


@pytest.fixture
def presigner():
    return FakePresigner(OBJECTS)


@pytest.fixture
def client(registry, sts, presigner, monkeypatch):
    monkeypatch.setenv("PYGEOAPI_CONFIG", str(CONFIG))
    monkeypatch.setenv("PYGEOAPI_SERVER_URL", URL)
    monkeypatch.setenv("HYDROWF_REGISTRY", str(REPO / "registry" / "entries.yaml"))
    monkeypatch.delenv("HYDROWF_REGISTRY_URL", raising=False)
    config = get_config()
    manager = config["server"]["manager"]
    manager.update(runtime=FakeRuntime(), registry_fetch=registry, presigner=presigner,
                   vendor=Vendor(sts, "arn:aws:iam::0:role/hydrowf-reader"))
    manager["connection"]["registry"] = {"url": "http://registry.test", "ttl": 1}
    config["resources"] = {}
    app = service.create_app(config, get_oas(copy.deepcopy(config)), BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()))
    return TestClient(app, base_url="http://testserver")


def auth(sub=ME):
    return {"Authorization": f"Bearer {token(sub=sub)}"}


OURS = {"hydrowf/conus-region", "alice/my-zarr", "bob/noaa"}     # the shipped entries.yaml has data of its own


def ids(answer):
    return sorted(f"{d['id']}@{d['version']}" for d in answer if d["id"] in OURS)


# ---- listing


def test_datatypes_are_listed_for_anyone(client):
    answer = client.get("/ogc/datatypes").json()["datatypes"]
    assert "hydrowf/hydrofabric-gpkg" in {d["id"] for d in answer}
    assert all(set(d) == {"id", "version", "title", "description", "storage"} for d in answer)


@pytest.mark.parametrize("headers, expected", [
    ({}, ["bob/noaa@1.0.0", "hydrowf/conus-region@1.0.0"]),                        # public only
    ("me", ["alice/my-zarr@2.0.0", "bob/noaa@1.0.0", "hydrowf/conus-region@1.0.0"]),
    ("someone", ["bob/noaa@1.0.0", "hydrowf/conus-region@1.0.0"]),                 # not my private data
])
def test_data_is_public_and_the_callers_own(client, headers, expected):
    headers = {"me": auth(ME), "someone": auth(SOMEONE)}.get(headers, headers) if headers else {}
    assert ids(client.get("/ogc/data", headers=headers).json()["data"]) == expected


def test_data_is_filtered_by_type_and_owner(client):
    assert ids(client.get("/ogc/data?type=hydrowf/none").json()["data"]) == []
    assert ids(client.get("/ogc/data?type=hydrowf/hydrofabric-gpkg").json()["data"]) == [
        "bob/noaa@1.0.0", "hydrowf/conus-region@1.0.0"]
    mine = client.get("/ogc/data?owner=me", headers=auth(ME)).json()["data"]
    assert [d["id"] for d in mine] == ["alice/both", "alice/my-zarr", "alice/run"]        # nothing shipped is mine


def test_owner_is_me_or_nothing(client):
    assert client.get(f"/ogc/data?owner={SOMEONE}", headers=auth(ME)).status_code == 400


def test_versions_are_listed_in_version_order(client, registry):
    registry.public += [{**PLATFORM, "version": v, "location": PLATFORM["location"].replace("1.0.0", v)}
                        for v in ("10.0.0", "2.0.0")]
    listed = [d["version"] for d in client.get("/ogc/data").json()["data"] if d["id"] == "hydrowf/conus-region"]
    assert listed == ["1.0.0", "2.0.0", "10.0.0"]


def test_owner_me_without_a_token_is_a_401(client):
    response = client.get("/ogc/data?owner=me")
    assert response.status_code == 401 and response.headers["WWW-Authenticate"] == "Bearer"


def test_a_summary_links_to_the_entry(client):
    [platform] = [d for d in client.get("/ogc/data").json()["data"] if d["id"] == "hydrowf/conus-region"]
    assert platform["links"][0]["href"] == f"{URL}/data/hydrowf/conus-region/1.0.0"
    assert (platform["owner"], platform["visibility"], platform["hosted"]) == ("tool-authors", "public", True)


def test_hosted_data_has_the_s3_address_a_run_input_takes_and_external_data_none(client):
    listed = {d["id"]: d for d in client.get("/ogc/data").json()["data"]}
    assert listed["hydrowf/conus-region"]["s3"] == f"s3://my-bucket/{PLATFORM['location']}"
    assert "s3" not in listed["bob/noaa"]
    assert client.get("/ogc/data/hydrowf/conus-region/1.0.0").json()["s3"] == f"s3://my-bucket/{PLATFORM['location']}"


def test_public_data_links_its_stac_item(client):              # test_catalog.py follows the link
    [platform] = [d for d in client.get("/ogc/data").json()["data"] if d["id"] == "hydrowf/conus-region"]
    [item] = [link for link in platform["links"] if link["rel"] == "item"]
    assert item == {"rel": "item", "type": "application/geo+json",
                    "href": f"{URL}/stac/collections/hydrowf:hydrofabric-gpkg/items/hydrowf:conus-region@1.0.0"}


def test_data_that_isnt_public_links_no_item(client):
    mine = [d for d in client.get("/ogc/data?owner=me", headers=auth(ME)).json()["data"] if d["visibility"] != "public"]
    assert mine and all(link["rel"] != "item" for d in mine for link in d["links"])


# ---- one entry


def test_a_one_file_entry_lists_that_file(client):
    answer = client.get("/ogc/data/hydrowf/conus-region/1.0.0").json()
    assert answer["location"] == PLATFORM["location"] and answer["truncated"] is False
    assert answer["files"] == [{"path": "region.gpkg", "size": None,
                                "href": f"{URL}/data/hydrowf/conus-region/1.0.0/files/region.gpkg"}]


def test_a_folder_entry_lists_its_files_for_its_owner(client):
    answer = client.get("/ogc/data/alice/my-zarr/2.0.0", headers=auth(ME)).json()
    assert [(f["path"], f["size"]) for f in answer["files"]] == [("zarr/.zgroup", 2), ("zarr/0.0", 5)]


@pytest.mark.parametrize("headers", [{}, "someone"])
def test_someone_elses_private_data_is_a_404_as_missing_data_is(client, headers):
    headers = auth(SOMEONE) if headers == "someone" else headers
    assert client.get("/ogc/data/alice/my-zarr/2.0.0", headers=headers).status_code == 404
    assert client.get("/ogc/data/alice/missing/1.0.0", headers=headers).status_code == 404


def test_external_data_has_its_url_and_no_files(client):
    answer = client.get("/ogc/data/bob/noaa/1.0.0").json()
    assert answer["url"] == EXTERNAL["url"] and "files" not in answer and answer["hosted"] is False


def test_a_location_that_is_an_object_is_that_object_even_with_a_folder_beside_it(client, sts):
    """An upload may hold f and f/x; published with file f, the entry is f: f/x stays out of reach."""
    answer = client.get("/ogc/data/alice/both/1.0.0").json()
    assert [f["path"] for f in answer["files"]] == ["f"]
    assert client.get("/ogc/data/alice/both/1.0.0/files/x", follow_redirects=False).status_code == 404
    client.get("/ogc/data/alice/both/1.0.0/credentials", headers=auth(SOMEONE))
    assert policy_of(sts)["Statement"][0]["Resource"] == [f"arn:aws:s3:::my-bucket/{BOTH['location']}"]


def test_a_tools_own_file_names_are_listed_escaped_and_served(client):
    [listed] = client.get("/ogc/data/alice/run/1.0.0").json()["files"]
    assert listed["path"] == "2026-01-01T00:00 a#b.nc"
    assert listed["href"].endswith("/files/2026-01-01T00%3A00%20a%23b.nc")
    response = client.get(listed["href"], follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["Location"].split("?")[0].endswith("run/out/2026-01-01T00:00 a#b.nc")


def test_a_file_is_readable_from_another_origin_as_the_catalog_is(client):
    """STAC Browser fetches a COG asset from its own origin: the redirect, and its preflight, carry CORS."""
    [listed] = client.get("/ogc/data/alice/run/1.0.0").json()["files"]
    origin = {"Origin": "http://browser.test"}
    response = client.get(listed["href"], headers=origin, follow_redirects=False)
    assert response.status_code == 302 and response.headers["Access-Control-Allow-Origin"] == "*"
    preflight = client.options(listed["href"], headers={**origin, "Access-Control-Request-Method": "GET",
                                                        "Access-Control-Request-Headers": "range"})
    assert preflight.status_code == 204 and preflight.headers["Access-Control-Allow-Origin"] == "*"
    assert preflight.headers["Access-Control-Allow-Headers"] == "range"
    missing = client.get("/ogc/data/alice/both/1.0.0/files/x", headers=origin, follow_redirects=False)
    assert missing.status_code == 404 and missing.headers["Access-Control-Allow-Origin"] == "*"   # readable too


def test_a_entry_s_shape_is_asked_of_the_bucket_once(client, presigner):
    for _ in range(3):
        client.get("/ogc/data/alice/run/1.0.0/files/x.nc", follow_redirects=False)
    assert presigner.calls.count("head") == 1


def test_an_unreachable_bucket_leaves_the_entry_without_files_and_its_links_a_503(client, presigner):
    presigner.down = True
    answer = client.get("/ogc/data/alice/my-zarr/2.0.0", headers=auth(ME))
    assert answer.status_code == 200 and answer.json()["files"] is None and answer.json()["title"] == "My zarr"
    assert client.get("/ogc/data/alice/run/1.0.0/files/x.nc", follow_redirects=False).status_code == 503
    assert client.get("/ogc/data/alice/run/1.0.0/credentials", headers=auth(ME)).status_code == 503


def test_an_answer_the_bucket_didnt_confirm_isnt_kept(presigner):
    """An entry whose bytes aren't there yet (a copy still landing) is asked about again, not remembered."""
    late = DataSource.model_validate({"kind": "data", "id": "alice/late", "version": "1.0.0", "title": "late",
                                      "type": GPKG, "owner": ME, "location": f"users/{ME}/runs/j2/s/late"})
    shapes = Shapes()
    files = Files("my-bucket", presigner, shapes)
    assert files.folder(late) is None and shapes.get(("alice/late", "1.0.0")) is None
    presigner.objects[f"users/{ME}/runs/j2/s/late/a.nc"] = 1
    assert files.folder(late) == f"users/{ME}/runs/j2/s/late/"
    assert shapes.get(("alice/late", "1.0.0")) == f"users/{ME}/runs/j2/s/late/"


def test_without_downloads_no_read_keys_are_issued(client, sts):
    client.app.state.api.manager.presigner = None
    response = client.get("/ogc/data/hydrowf/conus-region/1.0.0/credentials", headers=auth(ME))
    assert response.status_code == 404 and sts.calls == []


def test_an_unreachable_registry_is_a_503(client, registry):
    registry.down = True
    assert client.get("/ogc/data").status_code == 503


# ---- file links


def test_a_file_link_redirects_to_a_signed_url_nothing_caches(client):
    response = client.get("/ogc/data/hydrowf/conus-region/1.0.0/files/region.gpkg", follow_redirects=False)
    assert response.status_code == 302 and response.headers["Cache-Control"] == "no-store"
    assert response.headers["Location"].startswith("https://s3.example.org/my-bucket/platform/hydrowf/conus-region/")


def test_a_folder_file_link_is_for_its_owner(client):
    path = "/ogc/data/alice/my-zarr/2.0.0/files/zarr/0.0"
    assert client.get(path, follow_redirects=False).status_code == 404
    response = client.get(path, headers=auth(ME), follow_redirects=False)
    assert response.status_code == 302 and response.headers["Location"].endswith(
        f"users/{ME}/data/alice/my-zarr/2.0.0/c2/zarr/0.0?X-Amz-Signature=sig")


@pytest.mark.parametrize("entry, path", [
    ("hydrowf/conus-region/1.0.0", "other.gpkg"),
    ("hydrowf/conus-region/1.0.0", "region.gpkg/"),
    ("hydrowf/conus-region/1.0.0", "%2e%2e/c1/region.gpkg"),          # encoded: httpx would drop a bare ../
    ("alice/run/1.0.0", "%2e%2e/%2e%2e/other/secret"),                 # the folder case: folder + path
    ("alice/run/1.0.0", "a/%2E/b"),
    ("alice/run/1.0.0", "a//b"),
])
def test_a_path_that_isnt_one_of_its_files_is_a_404(client, entry, path):
    response = client.get(f"/ogc/data/{entry}/files/{path}", follow_redirects=False)
    assert response.status_code == 404


def test_public_data_files_are_read_with_anyones_token(client):
    response = client.get("/ogc/data/hydrowf/conus-region/1.0.0/files/region.gpkg", headers=auth(SOMEONE),
                          follow_redirects=False)
    assert response.status_code == 302


def test_the_upload_routes_still_answer_beside_the_data_routes(client):
    """POST /data/uploads/{id}/publish shares a shape with GET /data/{ns}/{name}/{version}."""
    publish = client.post("/ogc/data/uploads/" + "a" * 32 + "/publish", json={}, headers=auth(ME))
    assert publish.status_code == 404 and "uploads" in publish.json()["error"]       # no uploads section here
    assert client.get("/ogc/data/uploads/" + "a" * 32 + "/publish").status_code == 404


def test_external_data_has_no_file_links(client):
    assert client.get("/ogc/data/bob/noaa/1.0.0/files/x.nc", follow_redirects=False).status_code == 404


# ---- read keys


def test_read_keys_cover_the_entry_folder_only_and_nothing_caches_them(client, sts):
    response = client.get("/ogc/data/alice/my-zarr/2.0.0/credentials", headers=auth(ME))
    assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
    assert response.json()["prefixes"] == [MINE["location"]]
    assert policy_of(sts)["Statement"][0]["Resource"] == [f"arn:aws:s3:::my-bucket/{MINE['location']}*"]


def test_read_keys_for_one_file_cover_that_object(client, sts):
    assert client.get("/ogc/data/hydrowf/conus-region/1.0.0/credentials", headers=auth(SOMEONE)).status_code == 200
    assert policy_of(sts)["Statement"][0]["Resource"] == [f"arn:aws:s3:::my-bucket/{PLATFORM['location']}"]


@pytest.mark.parametrize("path, headers, status", [
    ("hydrowf/conus-region/1.0.0", {}, 401),                     # never anonymously, even for public data
    ("alice/my-zarr/2.0.0", "someone", 404),
    ("bob/noaa/1.0.0", "me", 404),                               # kept elsewhere
])
def test_read_keys_are_refused(client, sts, path, headers, status):
    headers = {"me": auth(ME), "someone": auth(SOMEONE)}.get(headers, headers) if headers else {}
    response = client.get(f"/ogc/data/{path}/credentials", headers=headers)
    assert response.status_code == status and response.headers["Cache-Control"] == "no-store"
    assert sts.calls == []


# ---- data as a run's s3:// input (check_inputs)


class Inputs:
    """What check_inputs reads of a processor: the pipeline's inputs, a file, a directory and a dataset parameter
    of `data` (or a file parameter of `formats`)."""

    def __init__(self, data=GPKG["id"], formats=()):
        params = ([Parameter(name="f", type="file", formats=list(formats))] if formats else
                  [Parameter(name="f", type="file", data=data), Parameter(name="d", type="directory", data=data),
                  Parameter(name="ds", type="dataset", data=data)])

        class P:
            inputs = params
        self.pipeline = P()


def inputs_manager(registry=None, presigner=None, runtime=None):
    return ArgoManager({"name": "hydrowf_ogc.manager.ArgoManager", "runtime": runtime or FakeRuntime(),
                        "presigner": presigner, "registry_fetch": registry,
                        "connection": {"bucket": "my-bucket", "shared_inputs": ["hydrofabric/"],
                                       **({"registry": {"url": "http://registry.test", "ttl": 1}} if registry else {})},
                        "processes": {}})


def check(m, key, sub=ME, param="d", processor=None):
    with caller.acting_as(sub, token(sub=sub)):              # execute always has a caller with a token
        m.check_inputs(processor or Inputs(), {param: f"s3://my-bucket/{key}"})


@pytest.mark.parametrize("key, sub", [
    (PLATFORM["location"], SOMEONE),                       # public, one object
    (MINE["location"], ME),                                # one's own private folder
    (MINE["location"].rstrip("/"), ME),                    # ... named without its "/"
    (MINE["location"] + "zarr/0.0", ME),                   # ... or a key in it
    (BOTH["location"], SOMEONE),                           # an upload published as its file f
    (OUTPUT["location"], SOMEONE),                         # a kept directory output, whole
    (OUTPUT["location"] + "/", SOMEONE),                   # ... as a folder: the bucket says it is one
    (OUTPUT["location"] + "/2026-01-01T00", SOMEONE),      # ... or a key in it
], ids=["public-object", "own-folder", "own-folder-no-slash", "in-own-folder", "file-of-upload", "kept-output",
        "kept-output-folder", "in-kept-output"])
@pytest.mark.parametrize("param", ["f", "d", "ds"])
def test_the_location_of_data_the_caller_may_use_is_an_input(registry, presigner, key, sub, param):
    check(inputs_manager(registry, presigner), key, sub, param)


@pytest.mark.parametrize("key, sub", [
    (MINE["location"], SOMEONE),                           # someone else's private data
    (BOTH["location"] + "/", SOMEONE),                     # the file as a prefix: f/x is beside the entry
    (BOTH["location"] + "/x", SOMEONE),                    # beside the file the entry is: not in it
    (MINE["location"].rstrip("/") + "x/y", ME),            # a sibling that only starts like it
    (f"users/{ME}/data/alice/my-zarr/2.0.0/", ME),         # the folder above it
    (f"users/{SOMEONE}/runs/j9/run/out", ME),              # an entry whose location isn't its owner's
], ids=["theirs-private", "file-as-prefix", "beside-file", "sibling", "parent", "not-the-owners"])
@pytest.mark.parametrize("param", ["f", "d", "ds"])
def test_any_other_key_is_still_forbidden(registry, presigner, key, sub, param):
    registry.public.append({**OUTPUT, "id": "alice/stolen", "location": f"users/{SOMEONE}/runs/j9/run/out"})
    with pytest.raises(ForbiddenInput, match="a shared input or data you may use"):
        check(inputs_manager(registry, presigner), key, sub, param)


def test_a_key_under_a_location_that_isnt_a_folder_needs_the_bucket(registry):
    with pytest.raises(ForbiddenInput):                    # no downloads: the bucket can't be asked
        check(inputs_manager(registry), OUTPUT["location"] + "/", SOMEONE)


def test_a_bucket_that_cant_be_asked_is_never_a_pass(registry, presigner):
    presigner.down = True
    with pytest.raises(BucketUnavailable):
        check(inputs_manager(registry, presigner), OUTPUT["location"] + "/", SOMEONE)


def test_data_of_another_datatype_is_a_400(registry):
    with pytest.raises(BadExecuteRequest, match="hydrowf/hydrofabric-gpkg data"):
        check(inputs_manager(registry), PLATFORM["location"], param="f", processor=Inputs(data="hydrowf/ngen-cng"))


def test_any_format_of_a_param_takes_the_data(registry):
    check(inputs_manager(registry), PLATFORM["location"], param="f",
          processor=Inputs(formats=["hydrowf/ngen-cng", GPKG["id"]]))


def test_one_of_several_entries_at_a_key_of_the_right_datatype_is_enough(registry):
    # only a kept output's location names no entry: one output published twice, as two datatypes
    registry.public.append({**OUTPUT, "id": "alice/run-cng", "type": {"id": "hydrowf/ngen-cng", "version": "1.0.0"}})
    check(inputs_manager(registry), OUTPUT["location"], param="f", processor=Inputs(data="hydrowf/ngen-cng"))
    check(inputs_manager(registry), OUTPUT["location"], param="f")


def test_an_unreadable_registry_is_never_a_pass(registry):
    registry.down = True
    with pytest.raises(RegistryError):
        check(inputs_manager(registry), PLATFORM["location"])


def test_without_a_registry_data_keys_are_forbidden():
    with pytest.raises(ForbiddenInput):
        check(inputs_manager(), PLATFORM["location"])
