"""A user's space: a job's outputs under users/<owner>/runs/<job>/<step>/, the outputs it keeps (`keep`), and
the inputs and read keys that follow that layout (hydrowf-core docs/design/user-data.md, 3 and 4.1)."""
import json

import pytest
from test_caller_pipelines import INPUTS as PRIVATE_INPUTS
from test_caller_pipelines import MINE as MY_FLOW
from test_caller_pipelines import auth, client, fake, kube, runtime  # noqa: F401  (fixtures)
from test_manager import DONE, INPUTS, ME, MINE, SOMEONE, FakeRuntime, manager, run_with

from hydrowf_core.adapters.argo_runtime import RunStatus
from hydrowf_ogc import caller
from hydrowf_ogc.app import BadExecution, keep_from
from hydrowf_ogc.manager import BadExecuteRequest, ForbiddenInput, job_of_key


@pytest.fixture(autouse=True)
def as_me():
    """Every test runs as ME, the way the service runs a request with a verified token."""
    with caller.acting_as(ME):
        yield


class StepRuntime(FakeRuntime):
    """FakeRuntime that also answers step_outputs, as ArgoRuntime does for runs that record step formats."""

    def __init__(self, runs=(), outputs=None, step_outputs=None):
        super().__init__(runs, outputs)
        self.step_out = step_outputs or {}

    def step_outputs(self, name):
        return self.step_out.get(name, {})


def submitted(keep=()):
    m = manager()
    with caller.acting_as(ME, keep=tuple(keep)):
        m.execute_process("hydrowf:ngiab-simulation", INPUTS)
    [workflow] = m.runtime.submitted
    return workflow


def artifact(workflow, step, name):
    template = next(t for t in workflow["spec"]["templates"] if t["name"] == f"step-{step}")
    return next(a for a in template["outputs"]["artifacts"] if a["name"] == name)


# ---- execute: the caller's space, and what they keep


def test_a_jobs_outputs_are_stored_in_the_callers_space_by_step():
    workflow = submitted()
    job = workflow["metadata"]["name"]
    assert artifact(workflow, "run", "ngen-run")["s3"]["key"] == f"users/{ME}/runs/{job}/run/ngen-run/"
    assert artifact(workflow, "to-cng", "cng")["s3"]["key"] == f"users/{ME}/runs/{job}/to-cng/cng/"


def test_keep_reaches_render_kept_outputs_are_never_collected():
    workflow = submitted(keep=["preprocess/ngen_run"])
    assert artifact(workflow, "preprocess", "ngen-run")["artifactGC"] == {"strategy": "Never"}
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/keep"]) == ["preprocess/ngen_run"]


def test_without_keep_an_intermediate_output_goes_when_the_job_completes():
    workflow = submitted()
    assert artifact(workflow, "preprocess", "ngen-run")["artifactGC"] == {"strategy": "OnWorkflowCompletion"}
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/keep"]) == []


@pytest.mark.parametrize("keep", [["nope/ngen_run"], ["run"], ["run/nope"]])
def test_a_keep_that_isnt_a_steps_output_is_a_400_and_nothing_runs(keep):
    m = manager()
    with caller.acting_as(ME, keep=tuple(keep)), pytest.raises(BadExecuteRequest, match="keep: ") as err:
        m.execute_process("hydrowf:ngiab-simulation", INPUTS)
    assert err.value.http_status_code == 400 and m.runtime.submitted == []


@pytest.mark.parametrize("body, keep", [
    (b'{"inputs": {}, "keep": ["run/ngen_run", "to-cng/cng", "run/ngen_run"]}', ("run/ngen_run", "to-cng/cng")),
    (b'{"inputs": {}}', ()),
    (b"", ()),
    (b"not json", ()),                         # pygeoapi answers a body that isn't JSON itself
    (b"[1, 2]", ()),
])
def test_keep_is_read_from_the_execute_body(body, keep):
    assert keep_from(body) == keep


@pytest.mark.parametrize("body", [
    b'{"keep": "run/ngen_run"}', b'{"keep": [1]}', b'{"keep": [""]}', b'{"keep": ["' + b"a" * 129 + b'"]}',
    json.dumps({"keep": [f"s/o{i}" for i in range(65)]}).encode(),
])
def test_a_keep_that_isnt_a_short_list_of_names_is_refused(body):
    with pytest.raises(BadExecution):
        keep_from(body)


def test_keep_travels_from_the_request_to_the_workflow(client, runtime):  # noqa: F811
    response = client.post(f"/ogc/processes/{MY_FLOW}/execution",
                           json={"inputs": PRIVATE_INPUTS, "keep": ["run/ngen_run"]},
                           headers={**auth(), "Prefer": "respond-async"})
    assert response.status_code == 201, response.text
    workflow = runtime.submitted[-1]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/keep"]) == ["run/ngen_run"]


def test_a_bad_keep_is_a_400_before_anything_runs(client, runtime):  # noqa: F811
    response = client.post(f"/ogc/processes/{MY_FLOW}/execution", json={"inputs": PRIVATE_INPUTS, "keep": "all"},
                           headers={**auth(), "Prefer": "respond-async"})
    assert response.status_code == 400 and "keep is a list" in response.text and runtime.submitted == []


# ---- inputs: one output of one of the caller's jobs, in their space


MINE_RUN = f"s3://my-bucket/users/{ME}/runs/job-done/run/ngen-run/ngen-run.tgz"
THEIRS = RunStatus("job-theirs", "Succeeded", pipeline="hydrowf/ngiab-simulation", labels={caller.OWNER_LABEL: SOMEONE})


@pytest.mark.parametrize("url", [
    MINE_RUN,
    f"s3://my-bucket/users/{ME}/runs/job-done/to-cng/cng/",
    f"s3://my-bucket/users/{ME}/runs/job-done/subset/region/region.gpkg",
], ids=["tgz", "directory", "file"])
def test_an_output_in_the_callers_space_of_their_own_job_is_an_input(url):
    m = manager(FakeRuntime([DONE]))
    m.execute_process("hydrowf:ngiab-simulation", run_with(url))
    assert len(m.runtime.submitted) == 1


@pytest.mark.parametrize("url", [
    f"s3://my-bucket/users/{SOMEONE}/runs/job-theirs/run/ngen-run/ngen-run.tgz",   # another user's space
    f"s3://my-bucket/users/{ME}/runs/job-theirs/run/ngen-run/ngen-run.tgz",        # their job, under my name
    f"s3://my-bucket/users/{SOMEONE}/runs/job-done/run/ngen-run/ngen-run.tgz",     # my job, under their name
    f"s3://my-bucket/users/{ME}/runs/job-done/run/",                               # a whole step
    f"s3://my-bucket/users/{ME}/runs/job-done/",                                   # a whole job
    f"s3://my-bucket/users/{ME}/runs/job-gone/run/ngen-run/ngen-run.tgz",          # no such job
    f"s3://my-bucket/users/{ME}/data/my-data/1.0.0/s1/x.gpkg",                     # data: not a job's output
    f"s3://my-bucket/uploads/{ME}/up1/x.gpkg",                                     # an upload in progress
    "s3://my-bucket/platform/hydrofabric-gpkg/1.0.0/s1/conus.gpkg",                # platform data
])
def test_any_other_key_in_a_users_space_is_forbidden(url):
    m = manager(FakeRuntime([DONE, THEIRS]))
    with pytest.raises(ForbiddenInput):
        m.execute_process("hydrowf:ngiab-simulation", run_with(url))
    assert m.runtime.submitted == []


@pytest.mark.parametrize("key, owner, job", [
    ("users/u1/runs/j1/s/o/x", "u1", "j1"),
    ("users/u1/runs/j1/s/o", "u1", "j1"),
    ("users/u1/runs/j1/s", "u1", None),          # a whole step
    ("users/u2/runs/j1/s/o/x", "u1", None),      # someone else's space
    ("users/u1/data/d/1.0.0/s/x", "u1", None),
    ("users/u1/runs/j1/s/o/x", "", None),        # no owner: no user space
    ("platform/p/1.0.0/s/x", "u1", None),
    ("j1/pod/o.tgz", "u1", "j1"),                # a job from before the user-space layout
    ("j1/pod", "u1", None),
])
def test_job_of_key(key, owner, job):
    assert job_of_key(key, owner) == job


def test_a_kept_intermediate_is_typed_by_what_its_step_wrote():
    """A run that records step formats is checked against every step output, an intermediate one too."""
    done = RunStatus("job-done", "Succeeded", pipeline="hydrowf/ngiab-simulation", labels=MINE,
                     step_formats={"preprocess/ngen_run": "hydrowf/ngen-run@1.0.0"})
    url = f"s3://my-bucket/users/{ME}/runs/job-done/preprocess/ngen-run/ngen-run.tgz"
    m = manager(StepRuntime([done], step_outputs={"job-done": {"preprocess/ngen_run": url}}))
    with pytest.raises(BadExecuteRequest, match="is hydrowf/ngen-run data; this input takes hydrowf/hydrofabric-gpkg"):
        m.execute_process("hydrowf:ngiab-simulation", run_with(url))


# ---- read keys: only the job's own outputs, in its owner's space


def test_read_keys_cover_a_jobs_outputs_in_its_owners_space():
    from hydrowf_ogc.manager import CredentialsUnavailable
    m = manager(FakeRuntime([DONE], outputs={"job-done": {"run": MINE_RUN}}))
    assert m._own_key(DONE, MINE_RUN) == MINE_RUN.removeprefix("s3://my-bucket/")
    for forged in (f"s3://my-bucket/users/{SOMEONE}/runs/job-done/run/ngen-run/ngen-run.tgz",
                   f"s3://my-bucket/users/{ME}/runs/job-other/run/ngen-run/ngen-run.tgz",
                   "s3://my-bucket/platform/x/1.0.0/s/y"):
        with pytest.raises(CredentialsUnavailable, match="outside the job's own keys"):
            m._own_key(DONE, forged)


def test_a_render_precondition_failing_is_the_services_fault_not_the_callers(monkeypatch, caplog):
    """Only the caller's inputs and keep are a 400; any other ValueError from render is logged and a 500."""
    from pygeoapi.process.base import ProcessorExecuteError

    from hydrowf_ogc import manager as module

    def broken(*args, **kwargs):
        raise ValueError("owner 'x/y': one plain key part")
    monkeypatch.setattr(module, "render", broken)
    m = manager()
    with pytest.raises(ProcessorExecuteError) as err:
        m.execute_process("hydrowf:ngiab-simulation", INPUTS)
    assert not isinstance(err.value, BadExecuteRequest) and err.value.http_status_code == 500
    assert "plain key part" not in err.value.user_msg
    assert "rendering hydrowf/ngiab-simulation" in caplog.text and m.runtime.submitted == []


# ---- namespaced ids (hydrowf-core design namespaces.md): process ids are <ns>:<name>


@pytest.mark.parametrize("pipeline, process_id", [
    ("hydrowf/ngiab-simulation", "hydrowf:ngiab-simulation"),
    ("ngiab-simulation", "ngiab-simulation"),                    # a run from before namespaces: its name
])
def test_a_jobs_process_id_is_its_pipelines_id_as_one_path_segment(pipeline, process_id):
    from hydrowf_ogc.manager import job_dict
    assert job_dict(RunStatus("j", "Succeeded", pipeline=pipeline))["process_id"] == process_id


def test_a_file_mode_process_key_that_isnt_its_pipelines_id_is_logged(caplog):
    from test_manager import PROCESSOR

    from hydrowf_ogc.manager import ArgoManager
    with caplog.at_level("WARNING"):
        ArgoManager({"name": "x", "runtime": FakeRuntime(), "connection": {"bucket": "my-bucket"},
                     "processes": {"ngiab-simulation": {"type": "process", "processor": PROCESSOR},
                                   "hydrowf:ngiab-simulation": {"type": "process", "processor": PROCESSOR}}})
    assert "process ngiab-simulation runs pipeline hydrowf/ngiab-simulation" in caplog.text
    assert "process hydrowf:ngiab-simulation runs" not in caplog.text
