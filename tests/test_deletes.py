"""Deleting data: withdrawing a data source and deleting its bytes, and deleting a kept output never published
(hydrowf-core design user-data.md 6.4; deletes.py)."""
import copy

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from pygeoapi.process.base import JobNotFoundError
from test_caller_pipelines import TokenRegistry
from test_data import BOTH, EXTERNAL, MINE, OUTPUT, PLATFORM, auth
from test_data import client, presigner, registry, sts  # noqa: F401 (fixtures the route tests use)
from test_app import token
from test_manager import ME, SOMEONE, manager
from test_publish import DONE, JOB, KEY, NAMED, STEP_OUTPUTS, FakePublisher
from test_user_space import StepRuntime

from hydrowf_core.adapters.argo_runtime import RunStatus
from hydrowf_ogc import caller
from hydrowf_ogc.deletes import Eraser, Undeletable, erased, overlaps
from hydrowf_ogc.manager import Unpublishable
from hydrowf_ogc.publish import PublishUnavailable
from hydrowf_ogc.registry import RegistryError, RemoteRegistry

REGISTRY = "http://registry.test"


class Bucket:
    """An in-memory S3 bucket for both clients: the reader lists (two keys a page), the writer deletes."""

    def __init__(self, keys):
        self.objects, self.down, self.refused, self.deleted = set(keys), False, set(), []

    def _call(self):
        if self.down:
            raise EndpointConnectionError(endpoint_url="http://s3.test")

    def head_object(self, Bucket, Key):
        self._call()
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")

    def get_paginator(self, name):
        bucket = self

        class Pages:
            def paginate(self, Bucket, Prefix):
                found = sorted(k for k in bucket.objects if k.startswith(Prefix))
                for start in range(0, len(found) or 1, 2):
                    bucket._call()
                    yield {"Contents": [{"Key": k} for k in found[start:start + 2]]} if found else {}
        return Pages()

    def delete_objects(self, Bucket, Delete):
        self._call()
        keys = [o["Key"] for o in Delete["Objects"]]
        errors = [{"Key": k, "Code": "AccessDenied"} for k in keys if k in self.refused]
        for k in keys:
            if k not in self.refused:
                self.objects.discard(k)
                self.deleted.append(k)
        return {"Errors": errors} if errors else {}


class RegistryHTTP:
    """The registry's GET and DELETE /entries/{id}/{version}: answers as told, records each call."""

    def __init__(self, body=None, get=200, withdraw=(204, {})):
        self.body, self.get, self.withdraw, self.calls, self.down = body, get, withdraw, [], False

    def __call__(self, method, url, body, headers):
        self.calls.append((method, url.removeprefix(REGISTRY), headers["Authorization"]))
        if self.down:
            raise PublishUnavailable("registry.test can't be reached")
        if method == "GET":
            return (self.get, copy.deepcopy(self.body)) if self.get == 200 else (self.get, {"detail": "no"})
        return self.withdraw


# Bytes beside the entries': another version, another user, a sibling output, the job's logs
OBJECTS = {f"users/{ME}/data/alice/my-zarr/2.0.0/c2/zarr/.zgroup", f"users/{ME}/data/alice/my-zarr/2.0.0/c2/zarr/0.0",
           f"users/{ME}/data/alice/my-zarr/2.0.0/c9/left-over.bin",        # a copy kept after a lost answer
           f"users/{ME}/data/alice/my-zarr/2.0.1/c1/zarr/.zgroup",          # the next version: stays
           f"users/{SOMEONE}/data/alice/my-zarr/2.0.0/c2/x",                 # another user's space: stays
           f"users/{ME}/data/alice/both/1.0.0/c3/f", f"users/{ME}/data/alice/both/1.0.0/c3/f/x",
           "platform/hydrowf/conus-region/1.0.0/c1/region.gpkg", "platform/hydrowf/conus-region/1.0.1/c1/r.gpkg",
           f"users/{ME}/runs/j1/run/out/a.nc", f"users/{ME}/runs/j1/run/out/b.nc", f"users/{ME}/runs/j1/run/out/c.nc",
           f"users/{ME}/runs/j1/run/outx/a.nc", f"users/{ME}/runs/j1/run/main.log"}


def deleting(body=None, own=(), objects=OBJECTS, runtime=None, **registry_http):
    """A manager that deletes, acting as ME: its registry reads `own` as ME's entries now."""
    m = manager(runtime)
    m.registry = RemoteRegistry(REGISTRY, 1, fetch=TokenRegistry(own={ME: [copy.deepcopy(b) for b in own]}))
    bucket, http = Bucket(objects), RegistryHTTP(body, **registry_http)
    m.eraser = Eraser(REGISTRY, bucket, bucket, "my-bucket", send=http)
    return m, bucket, http


def mine_now(m, method, *args, groups=()):
    with caller.acting_as(ME, token(sub=ME), groups=frozenset(groups)):
        return getattr(m, method)(*args)


# ---- what goes: a version's folder, or a kept output


def test_withdrawing_uploaded_data_deletes_its_versions_folder_only():
    m, bucket, http = deleting(MINE)
    answer = mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert [c[:2] for c in http.calls] == [("GET", "/entries/alice/my-zarr/2.0.0"),
                                           ("DELETE", "/entries/alice/my-zarr/2.0.0")]
    assert all(c[2].startswith("Bearer ") for c in http.calls)     # the caller's token decides
    assert answer == {"id": "alice/my-zarr", "version": "2.0.0", "deleted": 3, "kept_for": []}
    assert OBJECTS - bucket.objects == {k for k in OBJECTS if k.startswith(f"users/{ME}/data/alice/my-zarr/2.0.0/")}


def test_a_one_file_upload_goes_with_what_was_uploaded_beside_it():
    m, bucket, _ = deleting(BOTH)
    assert mine_now(m, "delete_data", "alice/both", "1.0.0")["deleted"] == 2
    assert not any(k.startswith(f"users/{ME}/data/alice/both/") for k in bucket.objects)


def test_platform_data_is_deleted_for_a_tool_author():
    m, bucket, _ = deleting(PLATFORM)
    assert mine_now(m, "delete_data", "hydrowf/conus-region", "1.0.0", groups=["tool-authors"])["deleted"] == 1
    assert "platform/hydrowf/conus-region/1.0.1/c1/r.gpkg" in bucket.objects


def test_a_withdrawn_kept_output_goes_but_not_a_sibling_or_the_logs():
    m, bucket, _ = deleting(OUTPUT)
    assert mine_now(m, "delete_data", "alice/run", "1.0.0")["deleted"] == 3
    assert OBJECTS - bucket.objects == {f"users/{ME}/runs/j1/run/out/{f}" for f in ("a.nc", "b.nc", "c.nc")}


def test_a_kept_output_another_live_entry_names_stays():
    other = {**OUTPUT, "id": "alice/run-again"}
    m, bucket, _ = deleting(OUTPUT, own=[other])
    answer = mine_now(m, "delete_data", "alice/run", "1.0.0")
    assert (answer["deleted"], answer["kept_for"]) == (0, ["alice/run-again@1.0.0"])
    assert bucket.objects == OBJECTS


def test_external_data_is_withdrawn_with_nothing_to_delete():
    m, bucket, http = deleting(EXTERNAL)
    assert mine_now(m, "delete_data", "bob/noaa", "1.0.0")["deleted"] == 0
    assert http.calls[-1][0] == "DELETE" and bucket.deleted == []


# ---- what the registry says decides


@pytest.mark.parametrize("get, withdraw, status", [
    (404, (204, {}), 404),                                   # someone else's private entry, or none
    (200, (403, {"detail": "not yours"}), 403),              # not theirs to withdraw: its JSON as said
    (200, (422, {"detail": "not data"}), 422),
    (401, (204, {}), 503),                                   # the registry and Keycloak disagree
    (200, (500, "oops"), 502),
    (200, (403, "<html>proxy</html>"), 502),                 # not the registry's own answer
], ids=["no-such", "not-theirs", "unprocessable", "unauthorized", "server-error", "not-json"])
def test_a_refusal_deletes_nothing(get, withdraw, status):
    m, bucket, _ = deleting(MINE, get=get, withdraw=withdraw)
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert err.value.status == status and bucket.deleted == []
    if status == 403:
        assert err.value.message == {"detail": "not yours"}


def test_an_unreachable_registry_deletes_nothing():
    m, bucket, http = deleting(MINE)
    http.down = True
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert err.value.status == 503 and bucket.deleted == []


@pytest.mark.parametrize("entry_id, version", [("alice/../x", "1.0.0"), ("alice/x", "latest"), ("alice", "1.0.0")])
def test_a_name_that_cant_be_a_entry_never_reaches_the_registry(entry_id, version):
    m, _, http = deleting(MINE)
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", entry_id, version)
    assert err.value.status == 404 and http.calls == []


def test_a_entry_that_isnt_data_isnt_withdrawn():
    m, _, http = deleting({"kind": "datatype", "id": "alice/t", "version": "1.0.0"})
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/t", "1.0.0")
    assert err.value.status == 422 and [c[0] for c in http.calls] == ["GET"]


@pytest.mark.parametrize("body, groups", [
    ({**MINE, "owner": SOMEONE, "location": f"users/{SOMEONE}/data/alice/my-zarr/2.0.0/c2/"}, ()),
    (PLATFORM, ()),                                          # platform data for someone not a tool author
], ids=["another-users-space", "platform-not-tool-author"])
def test_bytes_that_arent_the_callers_are_refused_before_anything_changes(body, groups):
    m, bucket, http = deleting(body)
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", body["id"], body["version"], groups=groups)
    assert err.value.status == 502 and bucket.deleted == [] and [c[0] for c in http.calls] == ["GET"]


def test_a_body_of_another_version_than_asked_is_refused_before_anything_changes():
    other = {**MINE, "version": "2.0.1", "location": f"users/{ME}/data/alice/my-zarr/2.0.1/c1/"}
    m, bucket, http = deleting(other)
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert err.value.status == 502 and bucket.deleted == [] and [c[0] for c in http.calls] == ["GET"]


PRODUCED = {**OUTPUT, "produced_by": {"job": "j1", "step": "run", "output": "out",
                                      "pipeline": {"id": "hydrowf/ngiab-simulation", "version": "0.2.0"}}}


@pytest.mark.parametrize("runs, status", [
    ([RunStatus("j1", "Running", labels={caller.OWNER_LABEL: ME})], 409),     # a later step may read it
    ([RunStatus("j1", "Succeeded", labels={caller.OWNER_LABEL: ME})], 200),
    ([], 200),                                                                 # dismissed since
], ids=["running", "finished", "dismissed"])
@pytest.mark.parametrize("entry", [PRODUCED, OUTPUT], ids=["produced-by", "location-only"])
def test_a_published_output_of_a_running_job_isnt_withdrawn(runs, status, entry):
    m, bucket, http = deleting(entry, runtime=StepRuntime(runs, step_outputs={}))
    if status == 409:
        with pytest.raises(Undeletable) as err:
            mine_now(m, "delete_data", "alice/run", "1.0.0")
        assert err.value.status == 409 and [c[0] for c in http.calls] == ["GET"] and bucket.deleted == []
    else:
        assert mine_now(m, "delete_data", "alice/run", "1.0.0")["deleted"] == 3


def test_a_bucket_that_cant_be_reached_is_a_503():
    m, bucket, _ = deleting(MINE)
    bucket.down = True
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert err.value.status == 503


def test_a_bucket_failure_is_a_503_and_asking_again_finishes():
    m, bucket, http = deleting(MINE)
    bucket.refused = {f"users/{ME}/data/alice/my-zarr/2.0.0/c9/left-over.bin"}
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert err.value.status == 503
    bucket.refused = set()
    assert mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")["deleted"] >= 1    # withdrawn again: no change
    assert not any(k.startswith(f"users/{ME}/data/alice/my-zarr/2.0.0/") for k in bucket.objects)


def test_without_its_sections_nothing_is_deleted():
    m = manager()
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_data", "alice/my-zarr", "2.0.0")
    assert err.value.status == 404


def test_a_kept_output_whose_entries_cant_be_read_stays():
    m, bucket, _ = deleting(OUTPUT)
    m.registry._fetch.down = True
    with pytest.raises(RegistryError):
        mine_now(m, "delete_data", "alice/run", "1.0.0")
    assert bucket.deleted == []


# ---- a kept output never published


KEPT = {KEY, KEY + "/x", f"users/{ME}/runs/{JOB}/preprocess/ngen-run/ngen-run.tgz",
        f"users/{ME}/runs/{JOB}/run/main.log"}


def outputs(run=DONE, own=()):
    return deleting(own=own, objects=KEPT, runtime=StepRuntime([run], step_outputs=copy.deepcopy(STEP_OUTPUTS)))


def test_a_kept_output_of_a_finished_job_is_deleted_and_nothing_else():
    m, bucket, _ = outputs()
    answer = mine_now(m, "delete_output", JOB, "run", "ngen_run")
    assert answer == {"job": JOB, "output": "run/ngen_run", "deleted": 2}
    assert KEPT - bucket.objects == {KEY, KEY + "/x"}


def test_an_output_of_a_running_job_stays():
    m, bucket, _ = outputs(RunStatus(JOB, "Running", labels=DONE.labels, keep=DONE.keep))
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_output", JOB, "run", "ngen_run")
    assert err.value.status == 409 and bucket.deleted == []


def test_an_output_not_kept_is_a_404():
    m, _, _ = outputs()
    with pytest.raises(Undeletable) as err:
        mine_now(m, "delete_output", JOB, "preprocess", "ngen_run")
    assert err.value.status == 404


@pytest.mark.parametrize("location", [KEY, KEY + "/x", f"users/{ME}/runs/{JOB}/run/ngen-run"],
                         ids=["the-output", "in-it", "above-it"])
def test_a_published_output_is_deleted_by_withdrawing_its_entry(location):
    published = {**OUTPUT, "id": "alice/my-run", "location": location}
    m, bucket, _ = outputs(own=[published])
    with pytest.raises(Undeletable, match="alice/my-run@1.0.0") as err:
        mine_now(m, "delete_output", JOB, "run", "ngen_run")
    assert err.value.status == 409 and bucket.deleted == []


def test_an_output_whose_entries_cant_be_read_stays():
    m, bucket, _ = outputs()
    m.registry._fetch.down = True
    with pytest.raises(RegistryError):
        mine_now(m, "delete_output", JOB, "run", "ngen_run")
    assert bucket.deleted == []


def test_an_output_from_before_users_runs_is_a_404():
    legacy = {JOB: {**STEP_OUTPUTS[JOB], "run/ngen_run": f"s3://my-bucket/{JOB}/{JOB}-run-1/ngen-run.tgz"}}
    m, bucket, _ = deleting(objects=KEPT, runtime=StepRuntime([DONE], step_outputs=legacy))
    with pytest.raises(Undeletable, match="can't delete") as err:
        mine_now(m, "delete_output", JOB, "run", "ngen_run")
    assert err.value.status == 404 and bucket.deleted == []


def test_someone_elses_job_is_a_404():
    m, _, _ = outputs(RunStatus(JOB, "Succeeded", labels={caller.OWNER_LABEL: SOMEONE}, keep=DONE.keep))
    with pytest.raises(JobNotFoundError):
        mine_now(m, "delete_output", JOB, "run", "ngen_run")


def test_a_deleted_output_cant_be_published():
    from test_data import FakePresigner
    m, bucket, _ = outputs()
    m.publisher, m.presigner = FakePublisher(), FakePresigner({k: 1 for k in KEPT})
    mine_now(m, "delete_output", JOB, "run", "ngen_run")
    m.presigner = FakePresigner({k: 1 for k in bucket.objects})
    with pytest.raises(Unpublishable, match="was deleted") as err:
        mine_now(m, "publish_output", JOB, "run", "ngen_run", dict(NAMED))
    assert err.value.status == 404 and m.publisher.sent == []


def test_publish_refuses_when_the_bucket_cant_say_the_output_is_there():
    from test_data import FakePresigner
    m, _, _ = outputs()
    m.publisher, m.presigner = FakePublisher(), FakePresigner({k: 1 for k in KEPT})
    m.presigner.down = True
    with pytest.raises(Unpublishable) as err:
        mine_now(m, "publish_output", JOB, "run", "ngen_run", dict(NAMED))
    assert err.value.status == 503 and m.publisher.sent == []


# ---- helpers


def test_own_now_is_never_an_empty_answer_for_a_bad_one():
    with pytest.raises(RegistryError):
        RemoteRegistry(REGISTRY, 1, fetch=lambda url, token=None: {"not": "a list"}).own_now(ME, "t")


@pytest.mark.parametrize("location, expected", [
    ("platform/hydrowf/x/1.0.0/c1/f.gpkg", "platform/hydrowf/x/1.0.0/"),
    (f"users/{ME}/data/alice/x/1.0.0/c1/", f"users/{ME}/data/alice/x/1.0.0/"),
    (f"users/{ME}/runs/j1/run/out", f"users/{ME}/runs/j1/run/out"),
])
def test_what_goes_with_a_location(location, expected):
    assert erased(location) == expected


@pytest.mark.parametrize("a, b, shared", [("a/out", "a/out/", True), ("a/out", "a/out/x", True),
                                          ("a/out", "a/outx", False), ("a/out/x", "a/out", True)])
def test_locations_overlap_on_a_shared_key(a, b, shared):
    assert overlaps(a, b) is shared


# ---- the routes


def test_deleting_data_needs_a_token(client):  # noqa: F811
    assert client.delete("/ogc/data/alice/my-zarr/2.0.0").status_code == 401


def test_the_delete_routes_answer_without_a_deleting_service(client):  # noqa: F811
    for path in ("/ogc/data/alice/my-zarr/2.0.0", f"/ogc/jobs/{JOB}/outputs/run/ngen_run"):
        response = client.delete(path, headers=auth(ME))
        assert response.status_code == 404 and "error" in response.json()


@pytest.mark.parametrize("error, status, body", [
    (Undeletable(403, {"detail": "not yours"}), 403, {"detail": "not yours"}),     # the registry's JSON as said
    (Undeletable(409, "still running"), 409, {"error": "still running"}),
    (RegistryError("down"), 503, {"error": "the registry can't be read right now"}),
    (JobNotFoundError("no job j"), 404, {"error": "no job j"}),
])
def test_a_refusal_answers_with_its_status(error, status, body):
    from hydrowf_ogc.app import deleted

    def refuse():
        raise error
    assert deleted(refuse)[1:] == (status, body)


def test_reading_data_stays_open_beside_its_delete_route(client):  # noqa: F811
    assert client.get("/ogc/data/hydrowf/conus-region/1.0.0").status_code == 200


def test_request_sends_its_method_and_reads_an_empty_answer():
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from hydrowf_ogc.publish import request
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def answer(self, status, payload):
            seen.append((self.command, self.path, self.headers.get("Authorization")))
            self.send_response(status)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            self.answer(200, b'{"kind": "data"}')

        def do_DELETE(self):
            self.answer(204, b"")

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{httpd.server_address[1]}/entries/alice/x/1.0.0"
    try:
        assert request("GET", url, None, {"Authorization": "Bearer t"}) == (200, {"kind": "data"})
        assert request("DELETE", url, None, {"Authorization": "Bearer t"}) == (204, {})
    finally:
        httpd.shutdown()
        httpd.server_close()
    assert seen == [("GET", "/entries/alice/x/1.0.0", "Bearer t"), ("DELETE", "/entries/alice/x/1.0.0", "Bearer t")]
