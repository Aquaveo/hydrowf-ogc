"""Saving a job's file output as a config (hydrowf-core design realization-builder.md 4)."""
import copy
import dataclasses

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from hera.exceptions import NotFound
from pygeoapi.process.base import JobNotFoundError
from starlette.testclient import TestClient
from test_app import AUDIENCE, ENTRIES_FILE, ISSUER, StubKeys, URL, token
from test_caller_pipelines import TokenRegistry
from test_manager import ME, SOMEONE
from test_publish import DONE, LABELS, MADE_BY, SIM_PIPELINE, FakePublisher, SnapshotRegistry, publishing
from test_registry_processes import CONFIG
from test_user_space import StepRuntime

from hydrowf_core.adapters.argo_runtime import RunStatus
from hydrowf_core.auth import BearerAuth
from hydrowf_core.models import run_hash
from hydrowf_core.models.entries import MAX_CONFIG_BYTES
from hydrowf_ogc import app as service
from hydrowf_ogc import caller
from hydrowf_ogc.downloads import TooLarge
from hydrowf_ogc.manager import Unpublishable

JOB = DONE.name
KEY = f"users/{ME}/runs/{JOB}/build-realization/realization/realization.json"
URL_ = f"s3://my-bucket/{KEY}"
RUN = dataclasses.replace(DONE, keep=[],
                          step_formats={"build-realization/realization": "hydrowf/ngen-realization-file@1.0.0"},
                          step_keys={"build-realization": "a" * 64},           # a memo key: never on a config
                          configs={"build-realization/chain": "alice/chain@0.1.0"})
OUTPUTS = {JOB: {"build-realization/realization": URL_}}
NAMED = {"id": "alice/my-realization", "version": "0.1.0", "title": "SLoTH, NOM, CFE",
         "schema": "hydrowf/ngen-realization@2.0.0"}
VALUE = {"global": {"formulations": []}}


def error(code):
    return ClientError({"Error": {"Code": code}}, "GetObject")


class FileBucket:
    """Presigner.read over in-memory objects: bytes, or an error to raise for that URL."""
    endpoint, lister = "http://s3.test", None   # the manager reads them at startup (uploads, usage)

    def __init__(self, objects):
        self.objects, self.read_with = objects, []

    def read(self, s3_url, max_bytes):
        self.read_with.append(max_bytes)
        found = self.objects.get(s3_url, error("NoSuchKey"))
        if isinstance(found, Exception):
            raise found
        if len(found) > max_bytes:
            raise TooLarge(s3_url)
        return found


def saving(objects=None, run=RUN, step_outputs=OUTPUTS, publisher=None):
    m = publishing(publisher, run=run, step_outputs=step_outputs)
    m.presigner = FileBucket({URL_: b'{"global": {"formulations": []}}'} if objects is None else objects)
    return m


@pytest.fixture(autouse=True)
def as_me():
    with caller.acting_as(ME, "the-users-token"):
        yield


# ---- what is saved: named by the client, the value from the file, produced_by from the run


def test_a_file_output_is_saved_as_a_config_of_the_chosen_schema():
    m = saving()
    stored = m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    [(entry, user_token)] = m.publisher.sent
    assert user_token == "the-users-token"
    assert (entry["kind"], entry["id"], entry["value"]) == ("config", "alice/my-realization", VALUE)
    assert entry["type"] == {"id": "hydrowf/ngen-realization", "version": "2.0.0"} and "schema" not in entry
    assert entry["produced_by"] == {"job": JOB, "step": "build-realization", "output": "realization",
                                    "pipeline": {"id": "hydrowf/ngiab-simulation", "version": "0.2.0"},
                                    "configs": [{"id": "alice/chain", "version": "0.1.0"}]}   # no memo key
    assert m.presigner.read_with == [MAX_CONFIG_BYTES] and stored["owner"] == ME


def test_an_output_that_wasnt_kept_is_saved_too():
    """The value is copied: only the bytes being there matters (RUN keeps nothing)."""
    m = saving()
    m.save_output_as_config(JOB, "build-realization", "realization", {**NAMED, "visibility": "public"})
    assert m.publisher.sent[0][0]["visibility"] == "public"


def test_the_clients_tags_are_saved_with_the_config():
    m = saving()
    m.save_output_as_config(JOB, "build-realization", "realization", {**NAMED, "tags": ["nextgen"]})
    assert m.publisher.sent[0][0]["tags"] == ["nextgen"]


def test_a_yaml_file_is_read_as_a_config_upload_is():
    m = saving({URL_: b"global:\n  formulations: []\n"})
    m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert m.publisher.sent[0][0]["value"] == VALUE


def test_the_registrys_refusal_of_the_value_reaches_the_client_as_it_said_it():
    problem = {"detail": [{"msg": "its value doesn't fit hydrowf/ngen-realization@2.0.0: global: ..."}]}
    m = saving(publisher=FakePublisher(status=422, answer=problem))
    with pytest.raises(Unpublishable) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert (err.value.status, err.value.message) == (422, problem)


# ---- refused before the registry


@pytest.mark.parametrize("body", [
    {**NAMED, "value": {}}, {**NAMED, "type": "x"}, {**NAMED, "produced_by": {}}, {**NAMED, "kind": "data"},
    {k: v for k, v in NAMED.items() if k != "schema"}, {**NAMED, "schema": "hydrowf/ngen-realization"},
    {**NAMED, "schema": 5}, ["not", "an", "object"],
], ids=["value", "type", "produced_by", "kind", "no-schema", "schema-without-version", "schema-not-text", "list"])
def test_a_bad_body_is_a_400_before_any_argo_call(body):
    m = saving()
    m.runtime = None                                                    # any Argo call would fail
    with pytest.raises(Unpublishable) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", body)
    assert err.value.status == 400 and m.publisher.sent == []


@pytest.mark.parametrize("content, message", [
    (b"[1, 2]", "isn't a config's value"),
    (b"global: [unclosed", "isn't a config's value"),
    (b"\xff\xfe", "isn't UTF-8 text"),
    (error("InvalidRange"), "isn't a config's value"),                  # an empty object
    (b"x" * (MAX_CONFIG_BYTES + 1), "over 256 KiB"),
], ids=["not-an-object", "not-yaml", "not-text", "empty", "too-big"])
def test_a_file_that_isnt_a_configs_value_is_a_400(content, message):
    m = saving({URL_: content})
    with pytest.raises(Unpublishable, match=message) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert err.value.status == 400 and m.publisher.sent == []


def test_a_directory_output_is_a_400_and_isnt_read():
    m = saving(step_outputs={JOB: {"build-realization/realization": f"{URL_}/"}})
    with pytest.raises(Unpublishable, match="is a directory") as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert err.value.status == 400 and m.presigner.read_with == []


def test_an_entry_core_refuses_is_a_422_before_the_registry():
    m = saving()
    with pytest.raises(Unpublishable) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", {**NAMED, "id": "no-namespace"})
    assert err.value.status == 422 and m.publisher.sent == []


# ---- nothing to save


def test_a_job_deleted_while_saving_is_a_404():
    class Gone(StepRuntime):
        def step_outputs(self, name):
            raise NotFound(name)
    m = saving()
    m.runtime = Gone([RUN])
    with pytest.raises(JobNotFoundError):
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)


def test_a_version_already_published_is_the_registrys_409():
    m = saving(publisher=FakePublisher(status=409, answer={"detail": "alice/my-realization@0.1.0 exists"}))
    with pytest.raises(Unpublishable) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert err.value.status == 409


def test_a_draft_runs_output_is_saved_through_the_published_pipeline_that_ran_it():
    draft = dataclasses.replace(RUN, labels={k: v for k, v in LABELS.items() if k != "hydrowf/version"},
                                draft_hash=run_hash(SIM_PIPELINE))
    m = saving(run=draft)
    with pytest.raises(Unpublishable) as refused:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert refused.value.status == 409 and m.publisher.sent == []
    m.registry = SnapshotRegistry(SIM_PIPELINE)
    m.save_output_as_config(JOB, "build-realization", "realization", {**NAMED, "pipeline": MADE_BY})
    [(entry, _)] = m.publisher.sent
    assert entry["produced_by"]["pipeline"] == MADE_BY and "pipeline" not in entry


@pytest.mark.parametrize("run, pipeline", [
    (RUN, MADE_BY),                                          # a published pipeline's run names none
    (RUN, {"id": "a/b"}),                                    # not {id, version}
], ids=["published-run", "shape"])
def test_a_pipeline_the_output_cant_name_is_a_400(run, pipeline):
    m = saving(run=run)
    with pytest.raises(Unpublishable) as refused:
        m.save_output_as_config(JOB, "build-realization", "realization", {**NAMED, "pipeline": pipeline})
    assert refused.value.status == 400 and m.publisher.sent == []


def test_someone_elses_job_is_a_404():
    m = saving(run=RunStatus(JOB, "Succeeded", labels={caller.OWNER_LABEL: SOMEONE}))
    with pytest.raises(JobNotFoundError):
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)


@pytest.mark.parametrize("step_outputs, objects, message", [
    ({JOB: {}}, None, "hasn't written realization"),                   # the step didn't succeed
    ({JOB: {"build-realization/realization": f"s3://my-bucket/users/{SOMEONE}/runs/{JOB}/x/y/z.json"}}, None,
     "outside job"),                                                    # a forged status key
    ({JOB: {"build-realization/realization": f"s3://other-bucket/{KEY}"}}, None, "outside job"),
    (OUTPUTS, {}, "is gone"),                                           # deleted, or collected when the run ended
    ({JOB: {"build-realization/realization": "not-an-s3-url"}}, None, "outside job"),   # an edited status
], ids=["not-written", "someone-elses-key", "other-bucket", "gone", "not-a-url"])
def test_an_output_that_isnt_there_is_a_404(step_outputs, objects, message):
    m = saving(objects, step_outputs=step_outputs)
    with pytest.raises(Unpublishable, match=message) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert err.value.status == 404 and m.publisher.sent == []


@pytest.mark.parametrize("failure", [error("SlowDown"), EndpointConnectionError(endpoint_url="http://s3")],
                         ids=["s3-error", "unreachable"])
def test_a_bucket_that_cant_be_read_is_a_503(failure):
    m = saving({URL_: failure})
    with pytest.raises(Unpublishable) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert err.value.status == 503 and m.publisher.sent == []


@pytest.mark.parametrize("missing", ["publisher", "presigner"])
def test_without_publish_or_downloads_nothing_is_saved(missing):
    m = saving()
    setattr(m, missing, None)
    with pytest.raises(Unpublishable) as err:
        m.save_output_as_config(JOB, "build-realization", "realization", NAMED)
    assert err.value.status == 404


# ---- the route


@pytest.fixture
def http(monkeypatch):
    from pygeoapi.config import get_config
    from pygeoapi.openapi import get_oas
    monkeypatch.setenv("PYGEOAPI_CONFIG", str(CONFIG))
    monkeypatch.setenv("PYGEOAPI_SERVER_URL", URL)
    monkeypatch.setenv("HYDROWF_REGISTRY", str(ENTRIES_FILE))
    monkeypatch.delenv("HYDROWF_REGISTRY_URL", raising=False)
    config = get_config()
    config["server"]["manager"].update(runtime=StepRuntime([dataclasses.replace(RUN, labels=LABELS)],
                                                           step_outputs=copy.deepcopy(OUTPUTS)),
                                       registry_fetch=TokenRegistry(), publisher=FakePublisher(),
                                       presigner=FileBucket({URL_: b"{}"}))
    config["server"]["manager"]["connection"]["registry"] = {"url": "http://registry.test", "ttl": 1}
    config["resources"] = {}
    app = service.create_app(config, get_oas(copy.deepcopy(config)), BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()))
    return TestClient(app, base_url="http://testserver"), config["server"]["manager"]["publisher"]


SAVE = f"/ogc/jobs/{JOB}/outputs/build-realization/realization/config"


@pytest.mark.parametrize("who, body, status", [
    ("me", NAMED, 201),
    ("nobody", NAMED, 401),                                             # no token
    ("someone", NAMED, 404),                                            # not their job
    ("me", b"not json", 400),
    ("me", {**NAMED, "value": {}}, 400),
])
def test_the_route_saves_for_the_tokens_owner_only(http, who, body, status):
    client, publisher = http
    auth = {"me": {"Authorization": f"Bearer {token(sub=ME)}"},
            "someone": {"Authorization": f"Bearer {token(sub=SOMEONE)}"}, "nobody": {}}[who]
    kwargs = {"content": body} if isinstance(body, bytes) else {"json": body}
    response = client.post(SAVE, headers=auth, **kwargs)
    assert response.status_code == status, response.text
    assert len(publisher.sent) == (status == 201)
    if status == 201:
        assert response.json()["kind"] == "config" and publisher.sent[0][1] == token(sub=ME)
