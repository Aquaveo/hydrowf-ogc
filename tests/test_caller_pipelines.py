"""A caller's own pipelines: /ogc reads the registry with the caller's token, so the pipelines they
published privately are their processes, and nobody else's."""
import copy
import dataclasses
import json
import threading
import time

import jwt
import pytest
from pygeoapi.config import get_config
from pygeoapi.openapi import get_oas
from starlette.testclient import TestClient
from test_app import AUDIENCE, ISSUER, URL, StubKeys, token
from test_manager import INPUTS, ME, SOMEONE, FakeRuntime
from test_registry_processes import CONFIG, REPO, SHIPPED, SIM, SIM_ID, Clock, body, server  # noqa: F401

from hydrowf_core.auth import BearerAuth
from hydrowf_ogc import app as service, caller
from hydrowf_ogc import registry as registry_module
from hydrowf_ogc import manager as manager_module
from hydrowf_ogc.kube import KubeError
from hydrowf_ogc.registry import RETRY_AFTER, RegistryError, RemoteRegistry, fetch_entries

MINE_ID = "alice/my-flow"               # the caller's own pipeline
MINE = "alice:my-flow"                  # its process id


def private(owner=ME, id=MINE_ID, version="0.1.0"):
    """A pipeline published with owner visibility: the simulation's steps under the caller's own id."""
    return {**body(SIM_ID), "id": id, "version": version, "visibility": "owner", "owner": owner}


class TokenRegistry:
    """GET /entries as the registry answers: the public entries, plus the token holder's own (`own` maps a
    sub to the bodies the registry would add for them). `leak` adds bodies to every token's answer: a
    registry answering wrongly."""

    def __init__(self, own=None, leak=()):
        self.own, self.leak = dict(own or {}), list(leak)
        self.public = list(SHIPPED)            # what everyone sees: a test may publish more
        self.down = False
        self.tokens = []                       # the token of each read, None for anonymous ones

    def __call__(self, url, token=None):
        self.tokens.append(token)
        if self.down:
            raise OSError("connection refused")
        answer = copy.deepcopy(self.public)
        if token is not None:
            sub = jwt.decode(token, options={"verify_signature": False})["sub"]
            answer += copy.deepcopy(self.own.get(sub, [])) + copy.deepcopy(self.leak)
        return answer


def remote(fake, ttl=60, clock=None):
    return RemoteRegistry("http://registry.test", ttl, fetch=fake, clock=clock or Clock())


# ---- RemoteRegistry


def test_a_callers_own_pipeline_is_in_their_view_only():
    registry = remote(TokenRegistry(own={ME: [private()]}))
    assert MINE in registry.processes(ME, token())
    assert MINE not in registry.processes()                              # anonymous: public only
    assert MINE not in registry.processes(SOMEONE, token(sub=SOMEONE))


def test_an_ids_latest_version_is_its_latest_of_public_and_own():
    fake = TokenRegistry(own={ME: [private(version="0.1.0")]})
    fake.public.append({**private(version="0.2.0"), "visibility": "public"})
    registry = remote(fake)
    mine = registry.processes(ME, token())
    assert mine[MINE].version == "0.2.0"                                 # not the caller's older private one
    assert {f"{MINE}@0.1.0", f"{MINE}@0.2.0"} <= set(mine)
    assert registry.processes()[MINE].version == "0.2.0"                 # the same for everyone
    fake.own[ME].append(private(version="0.3.0"))
    assert remote(fake).processes(ME, token())[MINE].version == "0.3.0"  # a newer private one is the latest


def test_a_callers_view_follows_the_public_snapshot_without_waiting_for_their_own_read():
    fake, clock = TokenRegistry(own={ME: [private()]}), Clock()
    registry = remote(fake, ttl=60, clock=clock)
    registry.processes()                                                 # public read at 0
    clock.now = 30
    registry.processes(ME, token())                                      # own entries read at 30, due at 90
    fake.public.append(body(SIM_ID, "9.0.0"))
    clock.now = 60                                                       # the public snapshot is due
    seen = registry.processes(ME, token())
    assert seen[SIM].version == "9.0.0" and MINE in seen
    assert len([t for t in fake.tokens if t is not None]) == 1           # their own entries weren't read again


def test_someone_elses_private_entry_is_left_out_whatever_the_registry_answers():
    registry = remote(TokenRegistry(leak=[private(owner=SOMEONE)]))
    assert MINE not in registry.processes(ME, token())


def test_the_callers_token_is_what_the_registry_is_read_with():
    fake, mine = TokenRegistry(), token()
    remote(fake).processes(ME, mine)
    assert fake.tokens == [None, mine]                                   # the public read, then the caller's


def test_a_callers_view_is_kept_for_ttl_seconds():
    fake, clock = TokenRegistry(), Clock()
    registry = remote(fake, ttl=60, clock=clock)
    registry.processes(ME, token())
    fake.own[ME] = [private()]
    clock.now = 59
    assert MINE not in registry.processes(ME, token())
    clock.now = 60
    assert MINE in registry.processes(ME, token())


def test_an_unreachable_registry_serves_the_callers_last_view_then_tries_again_soon():
    fake, clock = TokenRegistry(own={ME: [private()]}), Clock()
    registry = remote(fake, ttl=60, clock=clock)
    assert MINE in registry.processes(ME, token())
    clock.now, fake.down = 60, True
    assert MINE in registry.processes(ME, token())                       # the last view, not the public one
    reads = len(fake.tokens)
    clock.now = 60 + RETRY_AFTER - 1
    registry.processes(ME, token())
    assert len(fake.tokens) == reads                                     # no read on every request
    fake.down, fake.own[ME] = False, [private(), private(version="0.2.0")]
    clock.now = 60 + RETRY_AFTER
    assert f"{MINE}@0.2.0" in registry.processes(ME, token())


def test_before_any_view_of_theirs_an_unreachable_registry_serves_the_public_one():
    fake = TokenRegistry()
    registry = remote(fake)
    registry.processes()                                                 # the public snapshot exists
    fake.down = True
    assert SIM in registry.processes(ME, token())


def test_only_the_most_recent_callers_views_are_kept(monkeypatch):
    monkeypatch.setattr(registry_module, "MAX_CALLERS", 2)
    fake = TokenRegistry()
    registry = remote(fake)
    registry.processes()                                                 # the public snapshot first

    def reads_for(sub):
        before = len(fake.tokens)
        registry.processes(sub, token(sub=sub))
        return len(fake.tokens) - before

    for sub in ("a", "b", ME):
        assert reads_for(sub) == 1
    assert reads_for(ME) == 0                                            # kept
    assert reads_for("a") == 1                                           # the least recently used went


def test_a_registry_refusing_the_callers_token_leaves_them_the_public_view_and_says_why(caplog):
    def refusing(url, token=None):
        if token:
            raise RegistryError("the registry answered 401 Unauthorized")
        return copy.deepcopy(SHIPPED)

    registry = remote(refusing)
    processes = registry.processes(ME, token())
    assert SIM in processes and MINE not in processes
    assert "401 Unauthorized" in caplog.text


def test_the_token_never_reaches_the_log(caplog):
    secret = token()

    def failing(url, token=None):
        if token:
            raise OSError(f"connection to {url} with {token} refused")       # a message that holds it
        return copy.deepcopy(SHIPPED)

    remote(failing).processes(ME, secret)
    assert caplog.records and secret not in caplog.text


@pytest.mark.parametrize("bad", [{"id": ["a"]}, {"version": {"x": 1}}, {"id": None, "version": None}])
def test_a_malformed_entry_is_left_out_alone_in_both_views(bad):
    broken = {**private(), **bad}
    public = remote(lambda url, token=None: copy.deepcopy(SHIPPED) + [{**broken, "visibility": "public"}])
    assert SIM in public.processes()
    registry = remote(TokenRegistry(own={ME: [broken, private(id="alice/other-flow")]}))
    assert "alice:other-flow" in registry.processes(ME, token())


def test_one_read_refreshes_a_callers_view_while_their_other_requests_get_the_current_one():
    clock, entered, release = Clock(), threading.Event(), threading.Event()
    fake = TokenRegistry(own={ME: [private()]})
    registry = remote(fake, ttl=60, clock=clock)
    registry.processes(ME, token())
    clock.now = 60

    def slow(url, token=None):
        if token is not None:                                            # only the caller's read is slow
            entered.set()
            release.wait(5)
        return fake(url, token)

    registry._fetch = slow
    refresher = threading.Thread(target=registry.processes, args=(ME, token()))
    refresher.start()
    assert entered.wait(5)
    started = time.monotonic()
    assert MINE in registry.processes(ME, token())                       # served now, not after the read
    assert time.monotonic() - started < 1
    release.set()
    refresher.join(5)
    caller_reads = [t for t in fake.tokens if t is not None]
    assert len(caller_reads) == 2                                        # the first view and one refresh: no third


# ---- the service: list, describe and run the caller's own pipeline


@pytest.fixture
def fake():
    return TokenRegistry(own={ME: [private()]})


@pytest.fixture
def runtime():
    return FakeRuntime()


class FakeKube:
    """A Kubernetes API with one pod log (or an error), recording each log read. It cuts as kubelet does: the
    last `tail_lines` lines, then at most `limit_bytes` of them from their start."""

    def __init__(self, log="", error=None):
        self.log, self.error, self.asked = log, error, []

    def pod_log(self, namespace, name, container, tail_lines, limit_bytes):
        self.asked.append((namespace, name, container, tail_lines, limit_bytes))
        if self.error:
            raise self.error
        lines = self.log.split("\n")
        lines = lines[:-1] if lines[-1] == "" else lines        # kubelet counts the lines a final newline ends
        return "\n".join(lines[-tail_lines:]).encode()[:limit_bytes]


@pytest.fixture
def kube():
    return FakeKube()


@pytest.fixture
def client(fake, runtime, kube, monkeypatch):
    monkeypatch.setenv("PYGEOAPI_CONFIG", str(CONFIG))
    monkeypatch.setenv("PYGEOAPI_SERVER_URL", URL)
    monkeypatch.setenv("HYDROWF_REGISTRY", str(REPO / "registry" / "entries.yaml"))
    monkeypatch.delenv("HYDROWF_REGISTRY_URL", raising=False)
    config = get_config()
    manager = config["server"]["manager"]
    manager["runtime"], manager["registry_fetch"], manager["kube"] = runtime, fake, kube
    manager["connection"]["registry"] = {"url": "http://registry.test", "ttl": 1}
    config["resources"] = {}
    app = service.create_app(config, get_oas(copy.deepcopy(config)), BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()))
    return TestClient(app, base_url="http://testserver")


def auth(sub=ME):
    return {"Authorization": f"Bearer {token(sub=sub)}"}


def listed(client, headers=None):
    answer = client.get("/ogc/processes", params={"f": "json"}, headers=headers or {})
    assert answer.status_code == 200, answer.text
    return {p["id"] for p in answer.json()["processes"]}


def test_the_caller_lists_and_describes_their_own_pipeline(client):
    assert {MINE, f"{MINE}@0.1.0", SIM} <= listed(client, auth())
    described = client.get(f"/ogc/processes/{MINE}", params={"f": "json"}, headers=auth())
    assert described.status_code == 200 and "feature" in described.json()["inputs"]


def test_nobody_else_lists_or_describes_it(client):
    assert MINE not in listed(client)
    assert MINE not in listed(client, auth(SOMEONE))
    assert client.get(f"/ogc/processes/{MINE}", params={"f": "json"}, headers=auth(SOMEONE)).status_code == 404


def test_the_caller_runs_their_own_pipeline(client, runtime):
    response = client.post(f"/ogc/processes/{MINE}/execution", json={"inputs": INPUTS},
                           headers={**auth(), "Prefer": "respond-async"})
    assert response.status_code == 201, response.text
    [workflow] = runtime.submitted
    labels = workflow["metadata"]["labels"]
    assert (labels["hydrowf/namespace"], labels["hydrowf/pipeline"], labels["hydrowf/version"],
            labels["hydrowf/owner"]) == ("alice", "my-flow", "0.1.0", ME)


def test_nobody_else_runs_it(client, runtime):
    response = client.post(f"/ogc/processes/{MINE}/execution", json={"inputs": INPUTS},
                           headers={**auth(SOMEONE), "Prefer": "respond-async"})
    assert response.status_code == 404 and runtime.submitted == []


def test_the_token_is_not_kept_past_the_request():
    with caller.acting_as(ME, "a-token"):
        assert caller.identity() == (ME, "a-token")
    assert caller.identity() == (None, None)


# ---- the real read sends the token, and only when there is one


def test_fetch_sends_the_token_as_a_bearer_credential(server):  # noqa: F811  (the imported fixture)
    url, routes = server
    seen = []

    def entries(request):
        seen.append(request.headers.get("Authorization"))
        payload = json.dumps([]).encode()
        request.send_response(200)
        request.send_header("Content-Length", str(len(payload)))
        request.end_headers()
        request.wfile.write(payload)

    routes["/entries"] = entries
    fetch_entries(url, "t0ken")
    fetch_entries(url)
    assert seen == ["Bearer t0ken", None]


# ---- each step's status


def started(client, runtime, sub=ME):
    response = client.post(f"/ogc/processes/{MINE}/execution", json={"inputs": INPUTS},
                           headers={**auth(sub), "Prefer": "respond-async"})
    assert response.status_code == 201, response.text
    return runtime.submitted[-1]["metadata"]["name"]


def steps_of(client, job_id, sub=ME):
    return client.get(f"/ogc/jobs/{job_id}/steps", headers=auth(sub))


def test_every_planned_step_is_listed_with_its_status(client, runtime):
    job = started(client, runtime)
    first, second, *rest = [step["name"] for step in private()["steps"]]
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], phase="Running",
                                            steps={first: "Succeeded", second: "Running"})
    answer = steps_of(client, job)
    assert answer.status_code == 200, answer.text
    assert answer.json() == {"jobID": job, "steps": {first: "successful", second: "running",
                                                     **{name: "pending" for name in rest}},
                             "pipeline": {"id": private()["id"], "version": private()["version"]}}


def test_steps_that_never_ran_in_a_finished_job_are_skipped(client, runtime):
    job = started(client, runtime)
    first, second, *rest = [step["name"] for step in private()["steps"]]
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], phase="Failed",
                                            steps={first: "Error", second: "Omitted"})
    assert steps_of(client, job).json()["steps"] == {first: "failed", second: "skipped",
                                                     **{name: "skipped" for name in rest}}


def test_someone_elses_job_steps_are_404_and_a_token_is_needed(client, runtime):
    job = started(client, runtime)
    assert steps_of(client, job, SOMEONE).status_code == 404
    assert client.get(f"/ogc/jobs/{job}/steps").status_code == 401
    assert steps_of(client, "no-such-job").status_code == 404


# ---- a step's log


EMISSARY = 'time=2026-12-08T18:04:43Z level=INFO msg="capturing logs" argo=true'


def running_step(client, runtime, pod="job-x-step-1234"):
    """A started job whose first step runs in `pod`; that step's name."""
    job = started(client, runtime)
    first = private()["steps"][0]["name"]
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], phase="Running", steps={first: "Running"},
                                            step_pods={first: (pod, "Running")})
    return job, first


def log_of(client, job_id, step, sub=ME, **params):
    return client.get(f"/ogc/jobs/{job_id}/steps/{step}/log", params=params, headers=auth(sub))


def test_a_running_steps_log_is_its_tools_lines_from_its_pods_main_container(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "\n".join([EMISSARY, "reading forcings", "day 1 of 30", EMISSARY])
    answer = log_of(client, job, step)
    assert answer.status_code == 200, answer.text
    assert answer.json() == {"jobID": job, "step": step, "status": "running",
                             "log": "reading forcings\nday 1 of 30", "truncated": False}
    assert kube.asked == [("argo", "job-x-step-1234", "main", 221, 256 * 1024)]   # 200 + room for Argo's, + 1
    assert answer.headers["Cache-Control"] == "no-store"                          # a log may hold secrets


def test_only_argos_own_lines_are_left_out(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "\n".join([EMISSARY, "ngen --set argo=true", 'time=1 level=INFO msg="x" argo=true error=<nil>'])
    assert log_of(client, job, step).json()["log"] == "ngen --set argo=true"


def test_a_log_whose_newest_lines_dont_fit_is_asked_again_for_fewer(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "\n".join(f"{n:04d} " + "x" * 2000 for n in range(1, 301))          # 300 lines of ~2 KB: 600 KB
    answer = log_of(client, job, step).json()
    lines = answer["log"].splitlines()
    assert lines[-1].startswith("0300 ") and len(lines[-1]) == 2005 and answer["truncated"] is True   # the newest
    assert [ask[3] for ask in kube.asked][0] == 221 and len(kube.asked) > 1


def test_a_progress_bars_carriage_returns_stay_in_its_line(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "start\n10%\r20%\r30%\ndone\n"
    answer = log_of(client, job, step, tail="2").json()
    assert answer["log"] == "10%\r20%\r30%\ndone" and answer["truncated"] is True


def test_a_running_pod_gone_is_a_warning(client, runtime, kube, caplog):
    job, step = running_step(client, runtime)
    kube.error = KubeError("GET ...: 404", transient=False, status=404)
    with caplog.at_level("INFO", logger="hydrowf_ogc.manager"):
        log_of(client, job, step)
    assert [r.levelname for r in caplog.records if "read as empty" in r.message] == ["WARNING"]


def test_one_line_over_the_byte_limit_is_read_twice_and_shown_cut(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "x" * (256 * 1024 + 10)
    answer = log_of(client, job, step).json()
    assert [ask[3] for ask in kube.asked] == [221, 1] and answer["truncated"] is True
    assert answer["log"] == "x" * (256 * 1024)                                     # its start, not nothing


def test_a_log_of_exactly_the_tail_is_whole(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "\n".join(f"line {n}" for n in range(1, 221))                    # tail + room for Argo's lines
    answer = log_of(client, job, step, tail="220").json()
    assert answer["truncated"] is False and answer["log"].startswith("line 1\n")


def test_logs_not_set_up_are_a_503_and_set_up_on_a_later_read(client, runtime, kube, monkeypatch):
    job, step = running_step(client, runtime)
    manager = client.app.state.api.manager
    manager._kube = None                                       # as the service starts: built on the first read

    def not_set_up():
        raise ValueError("not in a cluster and no HYDROWF_K8S_API")
    monkeypatch.setattr(manager_module, "kube_from_env", not_set_up)
    answer = log_of(client, job, step)
    assert answer.status_code == 503 and answer.json() == {"error": "step logs aren't set up on this service"}
    kube.log = "hello"
    monkeypatch.setattr(manager_module, "kube_from_env", lambda: kube)
    assert log_of(client, job, step).json()["log"] == "hello"


def test_the_tail_is_the_last_lines_and_says_when_earlier_ones_were_left_out(client, runtime, kube):
    job, step = running_step(client, runtime)
    kube.log = "\n".join(f"line {n}" for n in range(1, 101))
    answer = log_of(client, job, step, tail="3").json()
    assert answer["log"] == "line 98\nline 99\nline 100" and answer["truncated"] is True
    assert log_of(client, job, step, tail="5000").json()["truncated"] is False      # at most 1000: all 100
    assert kube.asked[-1][3] == 1000 + 21
    assert log_of(client, job, step, tail="lots").status_code == 400


def test_a_step_without_a_pod_has_an_empty_log(client, runtime, kube):
    job = started(client, runtime)
    first, second = [step["name"] for step in private()["steps"]][:2]
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], phase="Running", steps={first: "Running"})
    answer = log_of(client, job, second).json()                       # pending: not started
    assert (answer["status"], answer["log"], answer["truncated"]) == ("pending", "", False)
    assert log_of(client, job, first).json()["log"] == ""             # running, its pods not told apart (a retry)
    assert kube.asked == []


@pytest.mark.parametrize("status", [400, 404], ids=["container-not-started", "pod-gone"])
def test_a_pod_not_started_or_gone_has_an_empty_log(client, runtime, kube, status):
    job, step = running_step(client, runtime)
    kube.error = KubeError("GET ...", transient=False, status=status)
    answer = log_of(client, job, step)
    assert answer.status_code == 200 and answer.json()["log"] == ""


@pytest.mark.parametrize("error", [KubeError("GET ...: 403", transient=False, status=403),
                                   KubeError("GET ...: URLError", transient=True)], ids=["refused", "unreachable"])
def test_a_log_the_cluster_wont_give_is_a_503(client, runtime, kube, error):
    job, step = running_step(client, runtime)
    kube.error = error
    answer = log_of(client, job, step)
    assert answer.status_code == 503 and answer.json() == {"error": "the step's log can't be read right now"}


def test_someone_elses_or_an_unknown_steps_log_is_404_and_a_token_is_needed(client, runtime, kube):
    job, step = running_step(client, runtime)
    assert log_of(client, job, step, SOMEONE).status_code == 404
    assert log_of(client, job, "no-such-step").status_code == 404
    assert log_of(client, "no-such-job", step).status_code == 404
    assert client.get(f"/ogc/jobs/{job}/steps/{step}/log").status_code == 401
    assert kube.asked == []


def test_a_step_run_once_per_config_is_listed_as_its_copies_with_their_configs(client, runtime):
    job = started(client, runtime)
    first, second, *rest = [step["name"] for step in private()["steps"]]
    branches = {f"{second}-1": {"step": second, "config": "alice/a@0.1.0"},
                f"{second}-2": {"step": second, "config": "alice/b@0.1.0"}}
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], phase="Failed", branches=branches,
                                            steps={first: "Succeeded", f"{second}-1": "Succeeded",
                                                   f"{second}-2": "Failed"})
    answer = steps_of(client, job).json()
    assert list(answer["steps"]) == [first, f"{second}-1", f"{second}-2", *rest]
    assert answer["steps"][f"{second}-1"] == "successful" and answer["steps"][f"{second}-2"] == "failed"
    assert answer["branches"] == branches


def test_steps_come_in_the_pipelines_order(client, runtime):
    job = started(client, runtime)
    names = [step["name"] for step in private()["steps"]]
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], phase="Running",
                                            steps={names[-1]: "Running", names[0]: "Succeeded"})
    assert list(steps_of(client, job).json()["steps"]) == names
