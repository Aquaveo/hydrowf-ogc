"""Uploads: write keys for one upload, and publishing it as a data source (hydrowf-core design user-data.md 5)."""
import copy
import io
import json

import pytest
from botocore.exceptions import ClientError
from starlette.testclient import TestClient
from test_app import AUDIENCE, ENTRIES_FILE, ISSUER, StubKeys, URL, token
from test_caller_pipelines import TokenRegistry
from test_credentials import StubSTS, policy_of
from test_manager import ME, SOMEONE, manager
from test_publish import CONFIG, FakePublisher
from test_user_space import StepRuntime

from hydrowf_core.auth import BearerAuth
from hydrowf_ogc import app as service
from hydrowf_ogc import caller, uploads as uploads_module
from hydrowf_ogc.credentials import IssuerUnavailable, Vendor, upload_policy
from hydrowf_ogc.manager import Unpublishable
from hydrowf_ogc.publish import PublishUnavailable
from hydrowf_ogc.stac import MAX_MANIFEST
from hydrowf_ogc.uploads import NoUploads, Uploads, uploads_from

B = "my-bucket"
UID = "a" * 32
COPY = "5" * 32
UP = f"uploads/{ME}/{UID}/"
DEST = f"users/{ME}/data/alice/region/1.0.0/{COPY}/"
PERIOD = {"start_datetime": "2020-01-01T00:00:00Z", "end_datetime": "2020-12-31T00:00:00Z"}
NAMED = {"id": "alice/region", "version": "1.0.0", "title": "My region",
         "type": {"id": "hydrowf/hydrofabric-gpkg", "version": "1.0.0"}}


def denied(op):
    return ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, op)


class FakeS3:
    """An in-memory bucket: list (paginated), copy and delete, each able to fail (`fail`: op -> after n calls)."""

    def __init__(self, objects=None, fail=None):
        self.objects, self.fail, self.calls = dict(objects or {}), dict(fail or {}), []

    def _maybe_fail(self, op):
        self.calls.append(op)
        if op in self.fail:
            if self.fail[op] == 0:
                raise denied(op)
            self.fail[op] -= 1

    def get_paginator(self, name):
        s3 = self

        class Pages:
            def paginate(self, Bucket, Prefix):
                s3._maybe_fail("list")
                keys = sorted(k for k in s3.objects if k.startswith(Prefix))
                for start in range(0, max(len(keys), 1), 1000):
                    yield {"Contents": [{"Key": k} for k in keys[start:start + 1000]]} if keys else {}
        return Pages()

    def get_object(self, Bucket, Key, Range=None):
        self._maybe_fail("get")
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        if Range and not self.objects[Key]:                # bytes=0-N of an empty object: S3's 416
            raise ClientError({"Error": {"Code": "InvalidRange"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def copy(self, source, bucket, key):
        self._maybe_fail("copy")
        self.objects[key] = self.objects[source["Key"]]

    def delete_objects(self, Bucket, Delete):
        self._maybe_fail("delete")
        for item in Delete["Objects"]:
            self.objects.pop(item["Key"], None)
        return {}


def uploads(objects=None, publisher=None, sts=None, fail=None, ids=(COPY,)):
    """`ids`: what new_id hands out, in order (start takes an upload id, publish a copy id)."""
    ids = iter(ids)
    return Uploads(Vendor(sts or StubSTS(), "arn:aws:iam::0:role/hydrowf-writer", region="us-west-2"),
                   FakeS3(objects, fail), B, publisher or FakePublisher(), "https://s3.example.org",
                   new_id=lambda: next(ids))


def upload_with(**files):
    return {UP + name: body for name, body in (files or {"region.gpkg": b"gpkg"}).items()}


def publish(u, request=NAMED, groups=frozenset(), upload_id=UID, owner=ME, item_from=None):
    return u.publish(owner, groups, "the-users-token", upload_id, request, item_from)


# ---- the write keys


def test_an_upload_gets_keys_for_its_prefix_only():
    sts = StubSTS()
    started = uploads(sts=sts, ids=(UID,)).start(ME)
    assert (started["upload_id"], started["prefix"], started["bucket"]) == (UID, UP, B)
    assert (started["endpoint"], started["region"]) == ("https://s3.example.org", "us-west-2")
    assert started["access_key_id"] == "AK" and started["session_token"] == "ST"
    assert policy_of(sts) == upload_policy(B, UP) and sts.calls[0]["RoleSessionName"] == f"upload-{UID}"
    assert sts.calls[0]["DurationSeconds"] == 900


def test_the_upload_policy_writes_one_prefix_and_deletes_nothing():
    statements = upload_policy(B, UP)["Statement"]
    objects, listing = statements
    assert objects["Resource"] == [f"arn:aws:s3:::{B}/{UP}*"] and "s3:DeleteObject" not in objects["Action"]
    assert "s3:PutObject" in objects["Action"] and listing["Action"] == ["s3:ListBucket"]
    assert listing["Condition"] == {"StringLike": {"s3:prefix": [f"{UP}*"]}}


@pytest.mark.parametrize("prefix", ["uploads/u/x", "uploads/*/x/", "uploads/u/?/"])
def test_an_upload_prefix_that_would_widen_the_policy_is_refused(prefix):
    with pytest.raises(ValueError):
        upload_policy(B, prefix)


@pytest.mark.parametrize("owner", ["proto", "service-account-x", "0b9c6f7e1d2a4c3b9e8f7a6b5c4d3e2f",
                                   "0b9c6f7e-1d2a-4c3b-9e8f-7a6b5c4d3e2f-x", "zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz"])
def test_an_owner_that_isnt_a_uuid_can_neither_start_nor_publish(owner):
    """The writer's policy pins uploads/<36 characters>/ and users/<36 characters>/data/: any other sub
    couldn't be written for."""
    sts = StubSTS()
    u = uploads({f"uploads/{owner}/{UID}/a.txt": b"x"}, sts=sts, ids=(UID,))
    for call in (lambda: u.start(owner), lambda: u.publish(owner, frozenset(), "t", UID, NAMED)):
        with pytest.raises(Unpublishable) as err:
            call()
        assert err.value.status == 403 and "UUID" in str(err.value)
    assert sts.calls == [] and u.s3.calls == [] and u.publisher.sent == []


def test_an_upper_case_uuid_owner_is_one():
    assert uploads(ids=(UID,)).start(ME.upper())["prefix"] == f"uploads/{ME.upper()}/{UID}/"


def test_an_sts_failure_is_issuer_unavailable():
    with pytest.raises(IssuerUnavailable):
        uploads(sts=StubSTS(error=denied("AssumeRole")), ids=(UID,)).start(ME)


# ---- publishing: what is published, and where the bytes go


def test_a_published_upload_is_copied_under_data_published_and_removed():
    u = uploads(upload_with(**{"region.gpkg": b"gpkg", "meta/a.json": b"{}"}))
    answer = publish(u, {**NAMED, "file": "region.gpkg", "visibility": "public", "extent": PERIOD})
    [(entry, user_token)] = u.publisher.sent
    assert user_token == "the-users-token" and entry["location"] == DEST + "region.gpkg"
    assert entry["kind"] == "data" and entry["visibility"] == "public" and "file" not in entry
    assert u.s3.objects == {DEST + "region.gpkg": b"gpkg", DEST + "meta/a.json": b"{}"}   # the upload is gone
    assert answer["location"] == DEST + "region.gpkg"


def test_the_clients_tags_are_published_with_the_upload():
    u = uploads(upload_with())
    publish(u, {**NAMED, "tags": ["hydrofabric"]})
    assert u.publisher.sent[0][0]["tags"] == ["hydrofabric"]


def test_without_file_the_location_is_the_published_folder():
    u = uploads(upload_with(**{"zarr/.zgroup": b"{}", "zarr/0.0": b"x"}))
    publish(u)
    assert u.publisher.sent[0][0]["location"] == DEST


def test_platform_data_is_published_under_platform_for_tool_authors():
    u = uploads(upload_with())
    publish(u, {**NAMED, "id": "hydrowf/region", "for": "platform"}, groups=frozenset({"tool-authors"}))
    assert u.publisher.sent[0][0]["location"] == f"platform/hydrowf/region/1.0.0/{COPY}/"
    assert list(u.s3.objects) == [f"platform/hydrowf/region/1.0.0/{COPY}/region.gpkg"]


def test_platform_data_from_outside_tool_authors_is_refused_before_anything_is_read():
    u = uploads(upload_with())
    with pytest.raises(Unpublishable) as err:
        publish(u, {**NAMED, "for": "platform"}, groups=frozenset({"usu-hydrology"}))
    assert err.value.status == 403 and u.s3.calls == [] and u.publisher.sent == []


# ---- refusals before any copy


@pytest.mark.parametrize("upload_id", ["../x", "A" * 32, "a" * 31, ""])
def test_an_upload_id_that_isnt_one_is_a_404(upload_id):
    u = uploads(upload_with())
    with pytest.raises(Unpublishable) as err:
        publish(u, upload_id=upload_id)
    assert err.value.status == 404 and u.s3.calls == []


def test_an_empty_or_someone_elses_upload_is_a_404():
    theirs = {f"uploads/{SOMEONE}/{UID}/region.gpkg": b"theirs"}
    for objects in ({}, theirs):
        u = uploads(objects)
        with pytest.raises(Unpublishable) as err:
            publish(u)
        assert err.value.status == 404 and u.publisher.sent == [] and u.s3.objects == objects


@pytest.mark.parametrize("body, status", [
    (["not", "an", "object"], 400),
    ({**NAMED, "location": "platform/x/y/1.0.0/s/z"}, 400),          # the service sets it
    ({**NAMED, "owner": "x"}, 400),
    ({**NAMED, "for": "everyone"}, 400),
    ({**NAMED, "file": "../outside"}, 400),
    ({**NAMED, "file": "folder/"}, 400),
    ({**NAMED, "file": "missing.gpkg"}, 400),                         # not in the upload
    ({**NAMED, "id": "no-namespace"}, 422),                           # core refuses: before any copy
    ({**NAMED, "id": "alice/../bob"}, 422),
    ({**NAMED, "version": 1}, 422),
])
def test_a_bad_publish_request_is_refused_and_nothing_is_copied(body, status):
    u = uploads(upload_with())
    with pytest.raises(Unpublishable) as err:
        publish(u, body)
    assert err.value.status == status and "copy" not in u.s3.calls and u.publisher.sent == []
    assert u.s3.objects == upload_with()


@pytest.mark.parametrize("name", ["a/../../../platform/x", "{{workflow.name}}", "has space.txt", "a//b", "./a", "*"])
def test_an_upload_holding_a_name_that_isnt_a_plain_key_is_refused(name):
    u = uploads({**upload_with(), UP + name: b"x"})
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == 400 and "copy" not in u.s3.calls and u.publisher.sent == []


def test_an_object_named_like_the_upload_itself_is_refused():
    u = uploads({**upload_with(), UP: b""})                 # a key equal to the prefix: an empty name
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == 400 and "copy" not in u.s3.calls


def test_an_upload_over_max_objects_is_refused(monkeypatch):
    monkeypatch.setattr(uploads_module, "MAX_OBJECTS", 2)
    u = uploads(upload_with(a=b"1", b=b"2", c=b"3"))
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == 400 and "copy" not in u.s3.calls


# ---- refusals after the copy: the copy goes, the upload stays


@pytest.mark.parametrize("publisher, status", [
    (FakePublisher(status=409, answer={"detail": "alice/region@1.0.0 exists"}), 409),
    (FakePublisher(status=403, answer={"detail": "alice/ is another user's namespace"}), 403),
    (FakePublisher(status=422, answer={"detail": "type is not a datatype"}), 422),
])
def test_a_registry_refusal_deletes_the_copy_and_keeps_the_upload(publisher, status):
    u = uploads(upload_with(), publisher=publisher)
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == status and u.s3.objects == upload_with()


@pytest.mark.parametrize("publisher, status", [
    (FakePublisher(status=500, answer="<html>db.internal</html>"), 502),
    (FakePublisher(error=PublishUnavailable("the registry took over 15 s to answer")), 503),
])
def test_an_unknown_registry_answer_keeps_the_copy_and_the_upload(publisher, status, caplog):
    """The registry may have stored it with its answer lost: an entry must not name bytes that are gone."""
    u = uploads(upload_with(), publisher=publisher)
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == status and "db.internal" not in str(err.value.message)
    assert u.s3.objects == {**upload_with(), DEST + "region.gpkg": b"gpkg"} and "keeping the copy" in caplog.text


def test_an_unexpected_publish_error_keeps_the_copy_and_is_raised(caplog):
    u = uploads(upload_with(), publisher=FakePublisher(error=ValueError("SSL went away")))
    with pytest.raises(ValueError):
        publish(u)
    assert DEST + "region.gpkg" in u.s3.objects and "keeping the copy" in caplog.text


def test_a_refusal_whose_copy_cant_be_removed_is_logged_and_still_refused(caplog):
    u = uploads(upload_with(), publisher=FakePublisher(status=409, answer={"detail": "exists"}), fail={"delete": 0})
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == 409 and "not deleted" in caplog.text and UP + "region.gpkg" in u.s3.objects


def test_a_copy_that_fails_midway_removes_what_was_copied_and_never_publishes():
    u = uploads(upload_with(a=b"1", b=b"2", c=b"3"), fail={"copy": 2})
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == 503 and u.publisher.sent == [] and u.s3.objects == upload_with(a=b"1", b=b"2", c=b"3")


def test_a_bucket_that_cant_be_listed_is_a_503():
    u = uploads(upload_with(), fail={"list": 0})
    with pytest.raises(Unpublishable) as err:
        publish(u)
    assert err.value.status == 503 and u.publisher.sent == []


def test_a_published_upload_that_cant_be_removed_still_stands(caplog):
    u = uploads(upload_with(), fail={"delete": 0})
    assert publish(u)["location"] == DEST
    assert DEST + "region.gpkg" in u.s3.objects and "not deleted" in caplog.text


# ---- config


def test_without_an_uploads_section_there_are_none():
    assert uploads_from(None, B, FakePublisher()) is None


@pytest.mark.parametrize("section, publisher, message", [
    ({"role_arn": "arn:aws:iam::0:role/w", "bucket": "x"}, FakePublisher(), "is not"),
    ({"role_arn": "arn:aws:iam::0:role/w"}, None, "set `registry` and `publish` too"),
    ({"role_arn": "not-an-arn"}, FakePublisher(), "role_arn"),
    ({"role_arn": "arn:aws:iam::0:role/w", "s3_endpoint": 9000}, FakePublisher(), "s3_endpoint"),
])
def test_an_uploads_section_that_cant_work_fails_at_startup(section, publisher, message):
    with pytest.raises(ValueError, match=message):
        uploads_from(section, B, publisher)


def test_the_writer_keys_come_from_the_environment(monkeypatch):
    import boto3
    built = []
    monkeypatch.setattr(boto3.session.Session, "client", lambda self, service, **kw: built.append((service, kw)))
    monkeypatch.setenv("HYDROWF_S3_WRITER_ACCESS_KEY", "writer")
    monkeypatch.setenv("HYDROWF_S3_WRITER_SECRET_KEY", "secret")
    u = uploads_from({"role_arn": "arn:aws:iam::0:role/w", "s3_endpoint": "http://minio:9000"}, B, FakePublisher(),
                     "https://public.example.org")
    assert [service for service, _ in built] == ["sts", "s3"]
    assert all(kw["aws_access_key_id"] == "writer" and kw["aws_secret_access_key"] == "secret" for _, kw in built)
    assert built[1][1]["endpoint_url"] == "http://minio:9000" and u.endpoint == "https://public.example.org"


def test_half_a_writer_key_fails_at_startup(monkeypatch):
    monkeypatch.setenv("HYDROWF_S3_WRITER_ACCESS_KEY", "writer")
    monkeypatch.delenv("HYDROWF_S3_WRITER_SECRET_KEY", raising=False)
    with pytest.raises(ValueError, match="go together"):
        uploads_from({"role_arn": "arn:aws:iam::0:role/w"}, B, FakePublisher())


# ---- the manager: the caller's own space


def test_the_manager_starts_and_publishs_for_the_caller():
    m = manager()
    m.uploads = uploads(upload_with(), ids=(UID, COPY))
    with caller.acting_as(ME, "the-users-token", groups=frozenset({"tool-authors"})):
        assert m.start_upload()["prefix"] == UP
        assert m.publish_upload(UID, {**NAMED, "id": "hydrowf/region", "for": "platform"})["location"].startswith(
            "platform/hydrowf/region/")


def test_without_uploads_the_manager_says_so():
    m = manager()
    with caller.acting_as(ME), pytest.raises(NoUploads):
        m.start_upload()


# ---- the routes


@pytest.fixture
def http(monkeypatch):
    from pygeoapi.config import get_config
    from pygeoapi.openapi import get_oas
    monkeypatch.setenv("PYGEOAPI_CONFIG", str(CONFIG))
    monkeypatch.setenv("PYGEOAPI_SERVER_URL", URL)
    monkeypatch.setenv("HYDROWF_REGISTRY", str(ENTRIES_FILE))
    monkeypatch.delenv("HYDROWF_REGISTRY_URL", raising=False)
    config = get_config()
    config["server"]["manager"].update(runtime=StepRuntime([]), registry_fetch=TokenRegistry(),
                                       uploads=uploads(upload_with(), ids=(UID, COPY, COPY)))
    config["server"]["manager"]["connection"]["registry"] = {"url": "http://registry.test", "ttl": 1}
    config["resources"] = {}
    app = service.create_app(config, get_oas(copy.deepcopy(config)), BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()))
    return TestClient(app, base_url="http://testserver"), config["server"]["manager"]["uploads"]


def auth(**claims):
    return {"Authorization": f"Bearer {token(**claims)}"}


def test_the_route_hands_out_keys_nothing_may_cache(http):
    client, _ = http
    response = client.post("/ogc/data/uploads", headers=auth(sub=ME))
    assert response.status_code == 201 and response.headers["Cache-Control"] == "no-store"
    assert response.json()["prefix"] == UP and response.json()["secret_access_key"] == "SK"


def test_the_route_publishs_for_the_tokens_owner_with_its_groups(http):
    client, u = http
    body = {**NAMED, "id": "hydrowf/region", "for": "platform"}
    response = client.post(f"/ogc/data/uploads/{UID}/publish", json=body,
                           headers=auth(sub=ME, groups=["/tool-authors"]))
    assert response.status_code == 201 and response.json()["location"].startswith("platform/hydrowf/region/")


@pytest.mark.parametrize("path, headers, body, status", [
    ("/ogc/data/uploads", "nobody", None, 401),
    (f"/ogc/data/uploads/{UID}/publish", "nobody", NAMED, 401),
    (f"/ogc/data/uploads/{UID}/publish", "someone", NAMED, 404),                   # their prefix is empty
    (f"/ogc/data/uploads/{UID}/publish", "me", b"not json", 400),
    (f"/ogc/data/uploads/{UID}/publish", "me", {**NAMED, "for": "platform"}, 403),  # no tool-authors group
    (f"/ogc/data/uploads/{UID}/publish", "me", {**NAMED, "keep": 5}, 400),          # keep is execution's only
])
def test_the_routes_refuse(http, path, headers, body, status):
    client, u = http
    headers = {"me": auth(sub=ME), "someone": auth(sub=SOMEONE), "nobody": {}}[headers]
    kwargs = {"content": body} if isinstance(body, bytes) else {"json": body} if body is not None else {}
    assert client.post(path, headers=headers, **kwargs).status_code == status
    assert u.publisher.sent == []


def test_a_service_without_uploads_answers_404(http):
    client, _ = http
    client.app.state.api.manager.uploads = None
    assert client.post("/ogc/data/uploads", headers=auth(sub=ME)).status_code == 404
    assert client.post(f"/ogc/data/uploads/{UID}/publish", json=NAMED, headers=auth(sub=ME)).status_code == 404


def test_a_non_uuid_sub_gets_a_403_on_the_route_and_no_store(http):
    client, _ = http
    response = client.post("/ogc/data/uploads", headers=auth(sub="not-a-uuid"))
    assert response.status_code == 403 and response.headers["Cache-Control"] == "no-store"
    assert "UUID" in response.json()["error"]
    publish = client.post(f"/ogc/data/uploads/{UID}/publish", json=NAMED, headers=auth(sub="not-a-uuid"))
    assert publish.status_code == 403 and "UUID" in publish.json()["error"]


def test_an_sts_failure_on_the_route_is_a_503_and_no_store(http):
    client, u = http
    u.vendor.sts = StubSTS(error=denied("AssumeRole"))
    response = client.post("/ogc/data/uploads", headers=auth(sub=ME))
    assert response.status_code == 503 and response.headers["Cache-Control"] == "no-store"
    assert "AccessDenied" not in json.dumps(response.json())


# ---- public data says when it is: the manifest's period, else the request's


MANIFEST = {"manifest_version": "0.2", "bbox": [-71.3, 44.9, -70.9, 45.2],
            "start_datetime": "2021-01-01T00:00:00+00:00", "end_datetime": "2021-06-30T00:00:00+00:00",
            "outputs": [{"path": "zarr", "format": "zarr"}]}
PUBLIC = {**NAMED, "visibility": "public"}


def zarr_upload(manifest=MANIFEST):
    files = {"zarr/.zgroup": b"{}"}
    if manifest is not None:
        files["manifest.json"] = json.dumps(manifest).encode()
    return upload_with(**files)


def test_public_data_takes_its_manifests_period_and_place():
    u = uploads(zarr_upload())
    publish(u, PUBLIC, item_from="manifest.json")
    [(entry, _)] = u.publisher.sent
    assert entry["extent"] == {"start_datetime": "2021-01-01T00:00:00Z", "end_datetime": "2021-06-30T00:00:00Z",
                               "bbox": [-71.3, 44.9, -70.9, 45.2]}


def test_the_requests_place_is_kept_beside_the_manifests_period():
    u = uploads(zarr_upload())
    publish(u, {**PUBLIC, "extent": {"bbox": [-1, -1, 1, 1]}}, item_from="manifest.json")
    [(entry, _)] = u.publisher.sent
    assert entry["extent"]["bbox"] == [-1, -1, 1, 1] and entry["extent"]["start_datetime"] == "2021-01-01T00:00:00Z"


def test_a_period_in_the_request_needs_no_manifest():
    u = uploads(zarr_upload(None))
    publish(u, {**PUBLIC, "extent": PERIOD}, item_from="manifest.json")
    assert "get" not in u.s3.calls and u.publisher.sent[0][0]["extent"] == PERIOD


@pytest.mark.parametrize("files, request_, item_from, copied", [
    (zarr_upload(None), PUBLIC, "manifest.json", False),                          # no manifest: never copied
    (zarr_upload({**MANIFEST, "start_datetime": None, "end_datetime": None}), PUBLIC, "manifest.json", True),
    (zarr_upload(), PUBLIC, None, False),                                         # the datatype names none
    (zarr_upload(), {**PUBLIC, "file": "zarr/.zgroup"}, "manifest.json", False),  # one file: not its manifest
], ids=["no-manifest", "no-period", "no-item-from", "one-file"])
def test_public_data_with_no_period_is_refused_and_its_copy_removed(files, request_, item_from, copied):
    u = uploads(files)
    with pytest.raises(Unpublishable, match="public data says when it is") as err:
        publish(u, request_, item_from=item_from)
    assert err.value.status == 422 and u.publisher.sent == []
    assert u.s3.objects == files                           # the upload stays; a copy, if made, is gone
    assert ("copy" in u.s3.calls) is copied


def test_an_unexpected_error_after_the_copy_removes_it():
    files = zarr_upload()
    u = uploads(files)
    u.s3.get_object = lambda **kwargs: (_ for _ in ()).throw(RuntimeError("boom"))
    with pytest.raises(RuntimeError):
        publish(u, PUBLIC, item_from="manifest.json")
    assert u.s3.objects == files and u.publisher.sent == []


@pytest.mark.parametrize("manifest, message", [
    (b"not json", "manifest.json is not a manifest"),
    (b"", "manifest.json is not a manifest: it is empty"),
    (b" " * (MAX_MANIFEST + 1), "manifest.json is over"),
    (json.dumps({**MANIFEST, "start_datetime": "0001-01-01T00:00:00+01:00",
                 "end_datetime": "0001-01-01T00:00:00+01:00"}).encode(), "past what UTC can say"),
], ids=["not-json", "empty", "too-large", "out-of-range"])
def test_a_manifest_that_isnt_one_is_a_422(manifest, message):
    files = upload_with(**{"zarr/.zgroup": b"{}", "manifest.json": manifest})
    u = uploads(files)
    with pytest.raises(Unpublishable, match=message) as err:
        publish(u, PUBLIC, item_from="manifest.json")
    assert err.value.status == 422 and u.s3.objects == files and u.publisher.sent == []


def test_a_manifest_that_cant_be_read_is_a_503_and_the_copy_removed():
    files = zarr_upload()
    u = uploads(files, fail={"get": 0})
    with pytest.raises(Unpublishable) as err:
        publish(u, PUBLIC, item_from="manifest.json")
    assert err.value.status == 503 and u.s3.objects == files and u.publisher.sent == []


def test_public_platform_data_takes_its_manifests_period_too():
    u = uploads(zarr_upload())
    publish(u, {**PUBLIC, "id": "hydrowf/region", "for": "platform"}, groups=frozenset({"tool-authors"}),
            item_from="manifest.json")
    assert u.publisher.sent[0][0]["extent"]["start_datetime"] == "2021-01-01T00:00:00Z"


def test_private_data_needs_no_period():
    u = uploads(zarr_upload(None))
    publish(u, NAMED, item_from="manifest.json")
    assert "extent" not in u.publisher.sent[0][0]
