"""Publishing a kept step output as a data source (hydrowf-core design user-data.md 4.2)."""
import copy
import dataclasses
import io
import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from hera.exceptions import NotFound
from pygeoapi.process.base import JobNotFoundError
from starlette.testclient import TestClient
from test_app import AUDIENCE, ENTRIES_FILE, ISSUER, StubKeys, URL, token
from test_caller_pipelines import TokenRegistry
from test_manager import ME, MINE, SOMEONE, manager
from test_registry_processes import CONFIG, SERVED, FakeRegistry
from test_user_space import StepRuntime

from hydrowf_core.adapters.argo_runtime import RunStatus
from hydrowf_core.auth import BearerAuth
from hydrowf_core.models import Pipeline, Tool, run_hash
from hydrowf_core.models.entries import ogc_id
from hydrowf_ogc import app as service
from hydrowf_ogc import caller, publish
from hydrowf_ogc.manager import Unpublishable
from hydrowf_ogc.publish import Publisher, PublishUnavailable, ServiceToken, post, publisher_from
from hydrowf_ogc.registry import RegistryError, RemoteRegistry, Snapshot

JOB = "job-done"
KEY = f"users/{ME}/runs/{JOB}/run/ngen-run/ngen-run.tgz"
LABELS = {**MINE, "hydrowf/namespace": "hydrowf", "hydrowf/pipeline": "ngiab-simulation",
          "hydrowf/version": "0.2.0"}
DONE = RunStatus(JOB, "Succeeded", pipeline="hydrowf/ngiab-simulation", labels=LABELS, keep=["run/ngen_run"],
                 step_formats={"run/ngen_run": "hydrowf/ngen-run@1.0.0",
                               "preprocess/ngen_run": "hydrowf/ngen-run@1.0.0"})
STEP_OUTPUTS = {JOB: {"run/ngen_run": f"s3://my-bucket/{KEY}",
                      "preprocess/ngen_run": f"s3://my-bucket/users/{ME}/runs/{JOB}/preprocess/ngen-run/ngen-run.tgz"}}
PERIOD = {"start_datetime": "2020-01-01T00:00:00Z", "end_datetime": "2020-12-31T00:00:00Z"}
NAMED = {"id": "alice/my-run", "version": "1.0.0", "title": "My basin run"}


class FakePublisher:
    """Stands in for Publisher: records what would be posted, answers as told."""

    def __init__(self, status=201, answer=None, error=None):
        self.status, self.answer, self.error, self.sent = status, answer, error, []

    def publish(self, entry, user_token):
        self.sent.append((entry, user_token))
        if self.error:
            raise self.error
        return self.status, self.answer if self.answer is not None else {**entry, "owner": ME}


def publishing(publisher=None, run=DONE, step_outputs=STEP_OUTPUTS):
    m = manager(StepRuntime([run], step_outputs=copy.deepcopy(step_outputs)))
    m.publisher = publisher or FakePublisher()
    return m


@pytest.fixture(autouse=True)
def as_me():
    with caller.acting_as(ME, "the-users-token"):
        yield


# ---- what is published: named by the client, everything else from the run


def test_a_kept_output_is_published_with_its_type_location_and_producer_from_the_run():
    m = publishing()
    stored = m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public", "extent": PERIOD})
    [(entry, user_token)] = m.publisher.sent
    assert user_token == "the-users-token"                         # whose it is: the caller's token
    assert entry["type"] == {"id": "hydrowf/ngen-run", "version": "1.0.0"}      # what the step wrote
    assert entry["location"] == KEY and entry["kind"] == "data"
    assert entry["produced_by"] == {"job": JOB, "step": "run", "output": "ngen_run",
                                    "pipeline": {"id": "hydrowf/ngiab-simulation", "version": "0.2.0"}}
    assert (entry["id"], entry["visibility"]) == ("alice/my-run", "public") and stored["owner"] == ME


def test_a_kept_output_names_the_configs_its_job_used():
    run = dataclasses.replace(DONE, configs={"run/realization": "alice/cfe-lstm@0.2.0",
                                             "calibrate/realization": "alice/cfe-lstm@0.2.0",
                                             "to-cng/settings": "alice/cng@1.0.0",
                                             "x/edited": "alice/no-version"})            # not render's: left out
    m = publishing(run=run)
    m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert m.publisher.sent[0][0]["produced_by"]["configs"] == [{"id": "alice/cfe-lstm", "version": "0.2.0"},
                                                                {"id": "alice/cng", "version": "1.0.0"}]


def test_a_kept_intermediate_output_is_published_too():
    m = publishing(run=RunStatus(JOB, "Succeeded", pipeline="hydrowf/ngiab-simulation", labels=LABELS,
                                 keep=["preprocess/ngen_run"], step_formats=DONE.step_formats))
    m.publish_output(JOB, "preprocess", "ngen_run", NAMED)
    assert m.publisher.sent[0][0]["location"].endswith("/preprocess/ngen-run/ngen-run.tgz")


@pytest.mark.parametrize("field", ["location", "type", "produced_by", "owner", "kind", "url"])
def test_what_the_run_decides_the_client_cant_set(field):
    m = publishing()
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, field: "x"})
    assert err.value.status == 400 and m.publisher.sent == []


def test_a_bad_body_is_a_400_before_any_argo_call():
    m = publishing()
    with pytest.raises(Unpublishable) as err:
        m.publish_output("no-such-job", "run", "ngen_run", ["not", "an", "object"])
    assert err.value.status == 400                                  # not the missing job's 404


def test_the_clients_tags_are_published_with_the_entry():
    m = publishing()
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "tags": ["nextgen", "my-basin"]})
    assert m.publisher.sent[0][0]["tags"] == ["nextgen", "my-basin"]


def test_tags_core_refuses_are_a_422_before_the_registry():
    m = publishing()
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, "tags": ["Not A Tag"]})
    assert err.value.status == 422 and "tags" in str(err.value) and m.publisher.sent == []


def test_a_entry_core_refuses_is_a_422_before_the_registry():
    m = publishing()
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, "id": "no-namespace"})
    assert err.value.status == 422 and "id" in str(err.value) and m.publisher.sent == []


# ---- nothing to publish


# ---- a draft run's output: through a published pipeline that runs what it ran

SIM_PIPELINE = Pipeline.model_validate(next(b for b in SERVED if b["id"] == "hydrowf/ngiab-simulation"))
DRAFT_DONE = dataclasses.replace(DONE, labels={k: v for k, v in LABELS.items() if k != "hydrowf/version"},
                                 draft_hash=run_hash(SIM_PIPELINE))
MADE_BY = {"id": SIM_PIPELINE.id, "version": SIM_PIPELINE.version}


class SnapshotRegistry:
    """The caller's registry view: these pipelines offered (down: unreadable)."""

    def __init__(self, *pipelines, down=False, entries=()):
        self.pipelines, self.down, self.entries = pipelines, down, list(entries)

    def snapshot(self, owner=None, token=None):
        if self.down:
            raise RegistryError("connection refused")
        return Snapshot(self.entries, {f"{ogc_id(p.id)}@{p.version}": p for p in self.pipelines})


def drafted(registry=None, run=DRAFT_DONE, **kwargs):
    m = publishing(run=run, **kwargs)
    m.registry = registry or SnapshotRegistry(SIM_PIPELINE)
    return m


def refusal(m, request):
    with pytest.raises(Unpublishable) as refused:
        m.publish_output(JOB, "run", "ngen_run", request)
    assert m.publisher.sent == []
    return refused.value


def test_a_draft_runs_output_is_published_naming_the_published_pipeline_that_runs_what_it_ran():
    m = drafted()
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "pipeline": MADE_BY})
    [(entry, _)] = m.publisher.sent
    assert entry["produced_by"]["pipeline"] == MADE_BY and "pipeline" not in entry


def test_a_draft_runs_output_without_its_pipeline_waits_for_it_to_be_published():
    refused = refusal(drafted(), NAMED)
    assert refused.status == 409 and "publish the pipeline that made it first" in refused.message


@pytest.mark.parametrize("registry, says", [
    (SnapshotRegistry(), "isn't a pipeline you can run"),                     # not offered to the caller (yet)
    (SnapshotRegistry(SIM_PIPELINE.model_copy(update={"steps": SIM_PIPELINE.steps[:2], "outputs": {
        k: v for k, v in SIM_PIPELINE.outputs.items() if v.step != "to-cng"}})), "doesn't run what this job ran"),
], ids=["not-offered", "another-run-hash"])
def test_a_draft_runs_output_names_only_a_pipeline_the_caller_may_run_that_ran_it(registry, says):
    refused = refusal(drafted(registry), {**NAMED, "pipeline": MADE_BY})
    assert refused.status == 409 and says in refused.message


@pytest.mark.parametrize("named", ["hydrowf/ngiab-simulation@0.1.0", {"id": "hydrowf/ngiab-simulation"},
                                   {**MADE_BY, "version": 1}, {**MADE_BY, "extra": "x"}])
def test_pipeline_is_id_and_version(named):
    assert refusal(drafted(), {**NAMED, "pipeline": named}).status == 400


def test_a_draft_runs_output_keeps_its_memo_key_by_the_published_pipeline_even_when_its_body_no_longer_reads():
    ran = next(s.tool for s in SIM_PIPELINE.steps if s.name == "run")
    tools = [Tool.model_validate({**b, "memoizable": (b["id"], b["version"]) == (ran.id, ran.version)})
             for b in SERVED if b["kind"] == "tool"]
    key = "c" * 64
    m = drafted(SnapshotRegistry(SIM_PIPELINE, entries=tools),     # its draft body is "": it doesn't read
                run=dataclasses.replace(DRAFT_DONE, step_keys={"run": key}))
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "pipeline": MADE_BY})
    assert m.publisher.sent[0][0]["produced_by"]["key"] == key


def test_a_bad_pipeline_is_a_400_before_the_job_is_read():
    m = publishing(run=RunStatus(JOB, "Succeeded", labels={caller.OWNER_LABEL: SOMEONE}))   # someone else's: a 404
    assert refusal(m, {**NAMED, "pipeline": "x"}).status == 400


def test_a_published_pipelines_run_names_no_pipeline():
    refused = refusal(publishing(), {**NAMED, "pipeline": MADE_BY})
    assert refused.status == 400 and "only a draft run's output" in refused.message


def test_a_registry_that_cant_be_read_is_a_503_and_none_a_404():
    assert refusal(drafted(SnapshotRegistry(down=True)), {**NAMED, "pipeline": MADE_BY}).status == 503
    assert refusal(publishing(run=DRAFT_DONE), {**NAMED, "pipeline": MADE_BY}).status == 404


def test_someone_elses_job_is_a_404():
    m = publishing(run=RunStatus(JOB, "Succeeded", labels={caller.OWNER_LABEL: SOMEONE}, keep=["run/ngen_run"]))
    with pytest.raises(JobNotFoundError):
        m.publish_output(JOB, "run", "ngen_run", NAMED)


@pytest.mark.parametrize("run, step_outputs, message", [
    (RunStatus(JOB, "Succeeded", labels=LABELS, keep=[]), STEP_OUTPUTS, "didn't keep run/ngen_run"),
    (RunStatus(JOB, "Succeeded", labels=LABELS), STEP_OUTPUTS, "didn't keep"),          # rendered before keep
    (DONE, {JOB: {}}, "hasn't written ngen_run"),                                       # the step didn't succeed
    (DONE, {JOB: {"run/ngen_run": f"s3://my-bucket/users/{SOMEONE}/runs/{JOB}/run/ngen-run/x.tgz"}},
     "outside job job-done's own keys"),                                                # a forged status key
    (DONE, {JOB: {"run/ngen_run": f"s3://other-bucket/{KEY}"}}, "outside job"),
], ids=["not-kept", "before-keep", "not-written", "someone-elses-key", "other-bucket"])
def test_an_output_that_wasnt_kept_or_written_is_a_404(run, step_outputs, message):
    m = publishing(run=run, step_outputs=step_outputs)
    with pytest.raises(Unpublishable, match=message) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert err.value.status == 404 and m.publisher.sent == []


def test_a_job_deleted_while_publishing_is_a_404():
    class Gone(StepRuntime):
        def step_outputs(self, name):
            raise NotFound(name)
    m = manager(Gone([DONE]))
    m.publisher = FakePublisher()
    with pytest.raises(JobNotFoundError):
        m.publish_output(JOB, "run", "ngen_run", NAMED)


def test_without_a_publish_section_nothing_is_published():
    m = publishing()
    m.publisher = None
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert err.value.status == 404


# ---- the registry's answer


@pytest.mark.parametrize("status", [403, 409, 422])
def test_the_registrys_refusal_of_the_entry_passes_through(status):
    refusal = {"detail": "alice/ is another user's namespace"}
    m = publishing(FakePublisher(status=status, answer=refusal))
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert (err.value.status, err.value.message) == (status, refusal)


def test_a_registry_401_after_the_retry_is_a_503():
    m = publishing(FakePublisher(status=401, answer={"detail": "bad service token"}))
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert err.value.status == 503 and "service token" not in str(err.value)


def test_a_refusal_that_isnt_the_registrys_json_is_generic():
    m = publishing(FakePublisher(status=403, answer="<html>Forbidden by gateway.internal</html>"))
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert err.value.status == 403 and "gateway.internal" not in str(err.value.message)


@pytest.mark.parametrize("status", [500, 502, 400, 302, 200])
def test_any_other_registry_answer_is_a_generic_502(status):
    m = publishing(FakePublisher(status=status, answer="<html>Internal Server Error at db.internal</html>"))
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert err.value.status == 502 and "db.internal" not in str(err.value)


def test_a_registry_or_keycloak_that_cant_be_reached_is_a_503():
    m = publishing(FakePublisher(error=PublishUnavailable("connection refused")))
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
    assert err.value.status == 503 and "connection refused" not in str(err.value)


# ---- this service's token, and what is sent


class FakeSend:
    """Records each POST; answers from a list."""

    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    def __call__(self, url, body, headers):
        self.calls.append((url, body, headers))
        return self.answers.pop(0)


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def test_the_service_token_is_kept_until_shortly_before_it_expires():
    send, clock = FakeSend((200, {"access_token": "t1", "expires_in": 300}),
                           (200, {"access_token": "t2", "expires_in": 300})), Clock()
    service_token = ServiceToken("https://kc/token", "hydrowf-ogc", "s3cret", send, clock)
    assert service_token.get() == "t1" and service_token.get() == "t1" and len(send.calls) == 1
    clock.now = 271                                                # 300 - EARLY (30) has passed
    assert service_token.get() == "t2" and len(send.calls) == 2
    url, body, _ = send.calls[0]
    assert url == "https://kc/token" and b"grant_type=client_credentials" in body and b"client_id=hydrowf-ogc" in body


def test_a_token_without_expires_in_is_kept_a_minute_less_early():
    send, clock = FakeSend((200, {"access_token": "t1"}), (200, {"access_token": "t2"})), Clock()
    service_token = ServiceToken("https://kc/token", "hydrowf-ogc", "s3cret", send, clock)
    assert service_token.get() == "t1"
    clock.now = 29
    assert service_token.get() == "t1"                              # 60 - EARLY (30): still good
    clock.now = 30
    assert service_token.get() == "t2"


def test_a_cleared_token_is_fetched_again():
    send = FakeSend((200, {"access_token": "t1", "expires_in": 300}), (200, {"access_token": "t2", "expires_in": 300}))
    service_token = ServiceToken("https://kc/token", "hydrowf-ogc", "s3cret", send, Clock())
    assert service_token.get() == "t1"
    service_token.clear()
    assert service_token.get() == "t2"


def test_a_refused_client_credentials_grant_says_so_without_the_secret():
    service_token = ServiceToken("https://kc/token", "hydrowf-ogc", "s3cret", FakeSend((401, {"error": "x"})))
    with pytest.raises(PublishUnavailable) as err:
        service_token.get()
    assert "s3cret" not in str(err.value)


def test_the_registry_gets_the_users_token_and_this_services():
    send = FakeSend((200, {"access_token": "svc", "expires_in": 300}), (201, {"id": "alice/my-run"}))
    publisher = Publisher("http://registry.test/", ServiceToken("https://kc/token", "c", "s", send), send)
    assert publisher.publish({"id": "alice/my-run"}, "users-token") == (201, {"id": "alice/my-run"})
    url, body, headers = send.calls[1]
    assert url == "http://registry.test/entries" and json.loads(body) == {"id": "alice/my-run"}
    assert headers["Authorization"] == "Bearer users-token" and headers["X-Hydrowf-Service-Token"] == "svc"


def test_a_401_drops_the_service_token_and_retries_once():
    send = FakeSend((200, {"access_token": "old", "expires_in": 300}), (401, {"detail": "no"}),
                    (200, {"access_token": "new", "expires_in": 300}), (201, {"id": "alice/my-run"}))
    publisher = Publisher("http://registry.test", ServiceToken("https://kc/token", "c", "s", send), send)
    assert publisher.publish({"id": "alice/my-run"}, "users-token") == (201, {"id": "alice/my-run"})
    assert [c[2].get("X-Hydrowf-Service-Token") for c in send.calls[1::2]] == ["old", "new"]


def test_a_second_401_is_returned_not_retried_again():
    send = FakeSend((200, {"access_token": "a", "expires_in": 300}), (401, {}),
                    (200, {"access_token": "b", "expires_in": 300}), (401, {}))
    publisher = Publisher("http://registry.test", ServiceToken("https://kc/token", "c", "s", send), send)
    assert publisher.publish({}, "u")[0] == 401 and send.answers == []


@pytest.mark.parametrize("section, registry, environ, message", [
    ({"client_id": "c"}, None, {"HYDROWF_OGC_CLIENT_SECRET": "s"}, "set `registry` too"),
    ({}, "http://r", {"HYDROWF_OGC_CLIENT_SECRET": "s"}, "client_id"),
    ({"client_id": "c"}, "http://r", {}, "HYDROWF_OGC_CLIENT_SECRET"),
    ({"client_id": "c"}, "http://r", {"HYDROWF_OGC_CLIENT_SECRET": "s"}, "token_url"),
    ({"client_id": "c", "secret": "s"}, "http://r", {"HYDROWF_OGC_CLIENT_SECRET": "s"}, "is not"),
    ({"client_id": "c", "token_url": "ftp://kc/token"}, "http://r", {"HYDROWF_OGC_CLIENT_SECRET": "s"}, "not an http"),
    ({"client_id": "c", "token_url": "https:///token"}, "http://r", {"HYDROWF_OGC_CLIENT_SECRET": "s"}, "not an http"),
    ({"client_id": "c", "token_url": "https://kc:99999/t"}, "http://r", {"HYDROWF_OGC_CLIENT_SECRET": "s"},
     "no valid port"),
])
def test_a_publish_section_that_cant_work_fails_at_startup(section, registry, environ, message):
    with pytest.raises(ValueError, match=message):
        publisher_from(section, registry, environ)


def test_the_token_url_comes_from_the_issuer_by_default():
    publisher = publisher_from({"client_id": "c"}, "http://r",
                               {"HYDROWF_OGC_CLIENT_SECRET": "s", "HYDROWF_OIDC_ISSUER": "https://kc/realms/hydrowf/"})
    assert publisher.service.token_url == "https://kc/realms/hydrowf/protocol/openid-connect/token"
    assert publisher_from(None, "http://r", {}) is None


# ---- post(): one bounded POST


@pytest.fixture
def poster():
    """A local server: `behaviour[0]` decides each POST's answer; `seen` records what arrived."""
    behaviour, seen = ["json"], []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            seen.append((self.path, self.headers.get("X-Test"), self.rfile.read(int(self.headers["Content-Length"]))))
            how = behaviour[0]
            try:
                if how == "garbage":                                # not HTTP: an HTTPException client-side
                    self.wfile.write(b"NOT HTTP AT ALL\r\n\r\n")
                    return
                if how == "drip":                                   # a byte at a time, forever
                    self.send_response(200)
                    self.send_header("Content-Length", "1000")
                    self.end_headers()
                    for _ in range(1000):
                        self.wfile.write(b" ")
                        self.wfile.flush()
                        threading.Event().wait(0.2)
                    return
                payload = {"json": b'{"id": "alice/x"}', "text": b"<html>oops</html>",
                           "huge": b"x" * (publish.MAX_ANSWER + 10)}[how]
                self.send_response(201 if how == "json" else 500)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except OSError:                                         # the client hung up: fine
                pass

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    httpd.daemon_threads = True
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}", behaviour, seen
    httpd.shutdown()
    httpd.server_close()


def test_post_sends_the_body_and_headers_and_reads_json(poster):
    url, _, seen = poster
    assert post(f"{url}/entries", b'{"a": 1}', {"X-Test": "yes"}) == (201, {"id": "alice/x"})
    assert seen == [("/entries", "yes", b'{"a": 1}')]


def test_post_hands_back_a_non_json_answer_as_text(poster):
    url, behaviour, _ = poster
    behaviour[0] = "text"
    assert post(url, b"", {}) == (500, "<html>oops</html>")


@pytest.mark.parametrize("how, message", [
    ("huge", "over"), ("garbage", "can't be reached"), ("drip", "took over"),
])
def test_post_that_cant_be_read_is_publish_unavailable(poster, monkeypatch, how, message):
    url, behaviour, _ = poster
    behaviour[0] = how
    monkeypatch.setattr(publish, "DEADLINE", 1)
    with pytest.raises(PublishUnavailable, match=message):
        post(url, b"", {})


def test_post_to_nobody_or_a_non_http_url_is_publish_unavailable():
    with socket.socket() as s:                                      # a port nobody listens on
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with pytest.raises(PublishUnavailable, match="can't be reached"):
        post(f"http://127.0.0.1:{port}/entries", b"", {})
    with pytest.raises(PublishUnavailable, match="not an http"):
        post("file:///etc/passwd", b"", {})
    with pytest.raises(PublishUnavailable, match="no valid port"):
        post("http://registry.test:99999/entries", b"", {})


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
    config["server"]["manager"].update(runtime=StepRuntime([DONE], step_outputs=copy.deepcopy(STEP_OUTPUTS)),
                                       registry_fetch=TokenRegistry(), publisher=FakePublisher())
    config["server"]["manager"]["connection"]["registry"] = {"url": "http://registry.test", "ttl": 1}
    config["resources"] = {}
    app = service.create_app(config, get_oas(copy.deepcopy(config)), BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()))
    return TestClient(app, base_url="http://testserver"), config["server"]["manager"]["publisher"]


PUBLISH = f"/ogc/jobs/{JOB}/outputs/run/ngen_run/publish"


def test_the_route_publishes_for_the_tokens_owner(http):
    client, publisher = http
    mine = token(sub=ME)
    response = client.post(PUBLISH, json=NAMED, headers={"Authorization": f"Bearer {mine}"})
    assert response.status_code == 201 and response.json()["location"] == KEY
    assert publisher.sent[0][1] == mine                             # the caller's own token went on


@pytest.mark.parametrize("who, body, status", [
    ("nobody", NAMED, 401),                                             # no token
    ("someone", NAMED, 404),                                            # not their job
    ("me", b"not json", 400),
    ("me", {**NAMED, "location": "platform/x/y/1.0.0/s/z"}, 400),
    ("me", {**NAMED, "keep": 5}, 400),                                  # keep is execution's, not publish's
])
def test_the_route_refuses(http, who, body, status):
    client, publisher = http
    auth = {"me": {"Authorization": f"Bearer {token(sub=ME)}"},
            "someone": {"Authorization": f"Bearer {token(sub=SOMEONE)}"}, "nobody": {}}[who]
    kwargs = {"content": body} if isinstance(body, bytes) else {"json": body}
    assert client.post(PUBLISH, headers=auth, **kwargs).status_code == status
    assert publisher.sent == []


def test_a_publish_body_isnt_read_for_keep(http):
    """keep_from runs for executions only: here `keep` is just a field publish doesn't take."""
    client, _ = http
    response = client.post(PUBLISH, json={**NAMED, "keep": 5}, headers={"Authorization": f"Bearer {token(sub=ME)}"})
    assert response.status_code == 400 and "JSON object of" in response.json()["error"]


# ---- public kept outputs say when they are: the output's manifest, else the request


class ReadingPresigner:
    """The presigner as publish_output uses it: the output is there (exists, list), and its lister reads files
    (get_object, as an S3 client)."""

    def __init__(self, files, down=False):
        self.files, self.down, self.lister = files, down, self

    def exists(self, s3_url):
        return True

    def list(self, s3_url, limit=1000):
        return [], False

    def get_object(self, Bucket, Key, Range=None):
        if self.down:
            raise EndpointConnectionError(endpoint_url="http://s3.test")
        if Key not in self.files:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        if not self.files[Key]:
            raise ClientError({"Error": {"Code": "InvalidRange"}}, "GetObject")
        return {"Body": io.BytesIO(self.files[Key])}


RUN_MANIFEST = {"manifest_version": "0.2", "start_datetime": "2021-01-01T00:00:00+00:00",
                "end_datetime": "2021-01-31T00:00:00+00:00", "outputs": [{"path": "a.nc", "format": "netcdf"}]}


def public_publishing(files, down=False):
    m = publishing()
    m.registry = RemoteRegistry("http://registry.test", 1, fetch=FakeRegistry())   # ngen-run: stac, manifest.json
    m.presigner = ReadingPresigner(files, down)
    return m


def test_a_public_output_takes_its_manifests_period():
    m = public_publishing({f"{KEY}/manifest.json": json.dumps(RUN_MANIFEST).encode()})
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public"})
    [(entry, _)] = m.publisher.sent
    assert entry["extent"] == {"start_datetime": "2021-01-01T00:00:00Z", "end_datetime": "2021-01-31T00:00:00Z"}


@pytest.mark.parametrize("files, status", [
    ({}, 422),                                                                    # no manifest, no extent
    ({f"{KEY}/manifest.json": b"{}"}, 422),                                       # not a manifest
    ({f"{KEY}/manifest.json": b""}, 422),                                         # empty: S3's InvalidRange
], ids=["no-manifest", "not-a-manifest", "empty"])
def test_a_public_output_with_no_period_is_refused(files, status):
    m = public_publishing(files)
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public"})
    assert err.value.status == status and m.publisher.sent == []


def test_a_bucket_that_cant_be_read_is_a_503():
    m = public_publishing({}, down=True)
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public"})
    assert err.value.status == 503


def test_without_downloads_a_public_output_gives_its_period():
    m = publishing()                                       # no presigner: the manifest can't be read here
    with pytest.raises(Unpublishable, match="public data says when it is"):
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public"})
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public", "extent": PERIOD})
    assert m.publisher.sent[0][0]["extent"] == PERIOD


@pytest.mark.parametrize("type_ref, item_from", [
    ({"id": "hydrowf/ngen-run", "version": "1.0.0"}, "manifest.json"),          # stac: its manifest
    ({"id": "hydrowf/nwm-retrospective-forcing", "version": "1.0.0"}, None),    # external: none
    ({"id": "hydrowf/no-such", "version": "1.0.0"}, None),
], ids=["stac", "external", "unknown"])
def test_a_public_upload_is_published_with_its_datatypes_manifest_name(type_ref, item_from):
    class Recording:
        def publish(self, owner, groups, token, upload_id, request, item_from=None):
            self.item_from = item_from
            return {}
    m = manager()
    m.registry = RemoteRegistry("http://registry.test", 1, fetch=FakeRegistry())
    m.uploads = Recording()
    m.publish_upload("a" * 32, {"type": type_ref, "visibility": "public"})
    assert m.uploads.item_from == item_from


def test_an_item_from_that_isnt_a_relative_key_is_never_read():
    bad = {"kind": "datatype", "id": "alice/odd", "version": "1.0.0", "title": "odd", "visibility": "public",
           "storage": {"driver": "stac", "format": "other", "item_from": "../../x/manifest.json"}}
    m = manager()
    m.registry = RemoteRegistry("http://registry.test", 1, fetch=FakeRegistry(SERVED + [bad]))
    assert m._item_from({"id": "alice/odd", "version": "1.0.0"}) is None


def test_a_registry_that_cant_be_read_is_a_503_when_a_period_is_needed():
    m = public_publishing({})
    m.registry._fetch.down = True                          # never read: no snapshot to fall back on
    with pytest.raises(Unpublishable) as err:
        m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public"})
    assert err.value.status == 503


def test_the_requests_place_wins_for_an_output_too():
    m = public_publishing({f"{KEY}/manifest.json": json.dumps({**RUN_MANIFEST, "bbox": [1, 1, 2, 2]}).encode()})
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": "public", "extent": {"bbox": [-1, -1, 1, 1]}})
    assert m.publisher.sent[0][0]["extent"]["bbox"] == [-1, -1, 1, 1]


@pytest.mark.parametrize("visibility", ["owner", "group"])
def test_data_that_isnt_public_needs_no_period(visibility):
    m = publishing()
    m.publish_output(JOB, "run", "ngen_run", {**NAMED, "visibility": visibility})
    assert "extent" not in m.publisher.sent[0][0]


# ---- a directory output: its key ends in "/" (written in place, archive: none), as Argo records it


class BucketPresigner:
    """exists and list over an in-memory bucket's keys, list taking its prefix as Presigner.list does (one "/"
    added only when it is missing)."""

    def __init__(self, keys):
        self.keys = set(keys)

    def exists(self, s3_url):
        return s3_url.removeprefix("s3://my-bucket/") in self.keys

    def list(self, s3_url, limit=1000):
        prefix = s3_url.removeprefix("s3://my-bucket/")
        prefix = prefix if prefix.endswith("/") else prefix + "/"
        found = sorted(k[len(prefix):] for k in self.keys if k.startswith(prefix))
        return [(name, 1) for name in found[:limit]], len(found) > limit


DIRECTORY = f"users/{ME}/runs/{JOB}/run/ngen-run/"


@pytest.mark.parametrize("stored", [True, False], ids=["stored", "deleted"])
def test_a_directory_output_is_published_while_its_objects_are_there(stored):
    m = publishing(step_outputs={JOB: {"run/ngen_run": f"s3://my-bucket/{DIRECTORY}"}})
    m.presigner = BucketPresigner([f"{DIRECTORY}config/realization.json"] if stored else [])
    if stored:
        m.publish_output(JOB, "run", "ngen_run", NAMED)
        assert m.publisher.sent[0][0]["location"] == DIRECTORY
    else:
        with pytest.raises(Unpublishable, match="was deleted") as err:
            m.publish_output(JOB, "run", "ngen_run", NAMED)
        assert err.value.status == 404 and m.publisher.sent == []


@pytest.mark.parametrize("inputs", [{"models": ["nom", "cfe"], "graph": None}, None], ids=["recorded", "before-record"])
def test_a_jobs_steps_say_what_values_it_ran_with(inputs):
    """A pipeline's values change per run: the version alone doesn't say what a job did."""
    m = publishing(run=dataclasses.replace(DONE, inputs=inputs))
    assert m.get_job_steps(JOB).get("inputs") == inputs


@pytest.mark.parametrize("keep, kept", [(["run/ngen_run"], ["run/ngen_run"]), ([], None), (None, None)],
                         ids=["kept", "nothing-kept", "before-keep"])
def test_a_jobs_steps_say_what_it_kept(keep, kept):
    """A client offers to publish what a job kept without having to remember what it asked for."""
    m = publishing(run=dataclasses.replace(DONE, keep=keep))
    assert m.get_job_steps(JOB).get("kept") == kept
