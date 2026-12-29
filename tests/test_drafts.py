"""Draft runs (hydrowf-studio design draft-runs.md): a pipeline the caller sends, never published, described and
run as their job; and the running-jobs limit every execution meets."""
import dataclasses
import json

import pytest
from test_caller_pipelines import (INPUTS, ME, MINE_ID, SOMEONE, TokenRegistry, auth, client, kube,  # noqa: F401
                                   private, runtime)
from test_manager import manager

from hydrowf_core.adapters.argo import MAX_DRAFT_BODY
from hydrowf_core.models import Pipeline, run_hash
from hydrowf_ogc import caller
from hydrowf_ogc import manager as manager_module
from hydrowf_ogc.manager import Unpublishable, running_jobs

DRAFT = "alice:my-flow@draft"           # its process id
ASYNC = {"Prefer": "respond-async"}


def draft(**changes):
    """The caller's pipeline as a draft on the canvas: the published one's first two steps (to-cng left out)."""
    pipeline = private()
    pipeline["steps"] = [s for s in pipeline["steps"] if s["name"] != "to-cng"]
    pipeline["outputs"] = {k: v for k, v in pipeline["outputs"].items() if v["step"] != "to-cng"}
    return {**pipeline, **changes}


def someones_tool():
    """ngiab-run at a version only SOMEONE has, owner-only."""
    from test_registry_processes import body
    return {**body("hydrowf/ngiab-run"), "version": "9.9.9", "visibility": "owner", "owner": SOMEONE}


@pytest.fixture
def fake():                             # a registry wrongly answering SOMEONE's private tool to every token too
    return TokenRegistry(own={ME: [private()], SOMEONE: [someones_tool()]}, leak=[someones_tool()])


def run_draft(client, pipeline=None, sub=ME, **body):  # noqa: F811
    return client.post("/ogc/drafts/execution", json={"pipeline": pipeline or draft(), "inputs": INPUTS, **body},
                       headers={**auth(sub), **ASYNC})


# ---- describing and running a draft


def test_a_draft_is_described_as_the_caller_could_run_it(client):  # noqa: F811
    answer = client.post("/ogc/drafts", json={"pipeline": draft()}, headers=auth())
    assert answer.status_code == 200, answer.text
    assert answer.json()["id"] == DRAFT and "feature" in answer.json()["inputs"]


def test_a_draft_runs_as_the_callers_job_recording_what_it_ran(client, runtime):  # noqa: F811
    answer = run_draft(client, draft(owner=SOMEONE, visibility="public"), keep=["run/ngen_run"])
    assert answer.status_code == 201, answer.text
    [workflow] = runtime.submitted
    meta = workflow["metadata"]
    assert answer.headers["Location"].endswith(f"/jobs/{meta['name']}")
    ran = Pipeline.model_validate_json(meta["annotations"]["hydrowf/draft-body"])
    assert (ran.owner, ran.visibility.value) == (ME, "owner")          # the caller's, owner-only, whatever was sent
    assert meta["labels"] == {"hydrowf/owner": ME, "hydrowf/namespace": "alice", "hydrowf/pipeline": "my-flow",
                              "hydrowf/draft": run_hash(ran)[:12]}      # no hydrowf/version: no lookup finds it
    assert json.loads(meta["annotations"]["hydrowf/keep"]) == ["run/ngen_run"]    # keep and memo as for any run


def on_ngiab_run_9():
    pipeline = draft()
    pipeline["steps"][1]["tool"]["version"] = "9.9.9"
    return pipeline


def test_a_draft_may_use_the_callers_own_private_tool(client, runtime, fake):  # noqa: F811
    fake.own[ME].append({**someones_tool(), "owner": ME})
    assert run_draft(client, on_ngiab_run_9()).status_code == 201


def test_someone_elses_private_tool_is_not_registered_for_the_caller(client, runtime):  # noqa: F811
    answer = client.post("/ogc/drafts", json={"pipeline": on_ngiab_run_9()}, headers=auth())
    assert answer.status_code == 422, answer.text
    assert any("hydrowf/ngiab-run@9.9.9 is not a registered tool" in p for p in answer.json()["problems"])
    assert run_draft(client, on_ngiab_run_9()).status_code == 422 and runtime.submitted == []


@pytest.mark.parametrize("route", ["/ogc/drafts", "/ogc/drafts/execution"])
@pytest.mark.parametrize("pipeline, status, says", [
    (None, 422, "pipeline: a pipeline's JSON object"),
    ({"id": "alice/x"}, 422, "pipeline."),                                           # the model's first problem
    (draft(steps=[]), 422, "pipeline.steps"),
])
def test_a_pipeline_that_isnt_one_is_a_422_saying_where(client, runtime, route, pipeline, status, says):  # noqa: F811
    answer = client.post(route, json={"pipeline": pipeline, "inputs": INPUTS}, headers={**auth(), **ASYNC})
    assert answer.status_code == status and says in answer.json()["error"]
    assert runtime.submitted == []


@pytest.mark.parametrize("route", ["/ogc/drafts", "/ogc/drafts/execution"])
def test_a_token_is_needed_and_the_body_must_be_json(client, route):  # noqa: F811
    assert client.post(route, json={"pipeline": draft()}).status_code == 401
    assert client.post(route, content=b"not json", headers=auth()).status_code == 400


def test_a_draft_over_the_cap_is_refused_before_anything_is_read(client, runtime, fake, monkeypatch):  # noqa: F811
    monkeypatch.setattr(manager_module, "MAX_DRAFT_BODY", 100)
    reads = len(fake.tokens)
    answer = run_draft(client)
    assert answer.status_code == 422 and "publish it to run it" in answer.json()["error"]
    assert runtime.submitted == [] and len(fake.tokens) == reads and MAX_DRAFT_BODY == 64 * 1024


def test_without_a_registry_there_are_no_draft_runs():
    with caller.acting_as(ME, "the-users-token"), pytest.raises(Unpublishable) as refused:
        manager().draft_processor(draft())
    assert refused.value.status == 404


def test_an_unreadable_registry_is_a_503(client, runtime, fake):  # noqa: F811
    fake.down = True                     # never read yet: nothing to serve
    answer = client.post("/ogc/drafts", json={"pipeline": draft()}, headers=auth())
    assert answer.status_code == 503 and "can't be read" in answer.json()["error"]


def test_a_draft_runs_process_is_offered_to_its_own_request_alone(client, runtime):  # noqa: F811
    run_draft(client)
    assert client.get(f"/ogc/processes/{DRAFT}", params={"f": "json"}, headers=auth()).status_code == 404
    other = client.post(f"/ogc/processes/{DRAFT}/execution", json={"inputs": INPUTS}, headers={**auth(), **ASYNC})
    assert other.status_code == 404 and len(runtime.submitted) == 1


# ---- reading a draft run back: its own body, never the registry's pipeline of that id


def started(client, runtime):  # noqa: F811
    assert run_draft(client).status_code == 201
    return runtime.submitted[-1]["metadata"]["name"]


def test_a_draft_runs_steps_come_from_its_body_not_the_published_pipeline_of_its_id(client, runtime):  # noqa: F811
    job = started(client, runtime)                   # the registry holds alice/my-flow@0.1.0 with a to-cng step
    answer = client.get(f"/ogc/jobs/{job}/steps", headers=auth()).json()
    assert answer["steps"] == {"preprocess": "pending", "run": "pending"}
    assert "pipeline" not in answer and answer["draft"]["hash"] == runtime.runs[job].draft_hash
    assert answer["draft"]["pipeline"]["steps"] == draft()["steps"]


def test_a_draft_runs_body_that_no_longer_reads_still_says_it_was_a_draft(client, runtime):  # noqa: F811
    job = started(client, runtime)
    runtime.runs[job] = dataclasses.replace(runtime.runs[job], draft_body="{}", steps={"run": "Running"})
    answer = client.get(f"/ogc/jobs/{job}/steps", headers=auth()).json()
    assert answer["steps"] == {"run": "running"} and answer["draft"]["pipeline"] is None


def test_the_job_list_says_which_jobs_ran_drafts(client, runtime):  # noqa: F811
    job = started(client, runtime)
    jobs = client.get("/ogc/jobs", params={"f": "json"}, headers=auth()).json()["jobs"]
    assert [j["processID"] for j in jobs if j["jobID"] == job] == [DRAFT]


# ---- the running-jobs limit: every execution, drafts and published pipelines alike


def test_a_sixth_running_job_is_refused_until_one_finishes(client, runtime):  # noqa: F811
    jobs = [started(client, runtime) for _ in range(5)]
    refused = client.post("/ogc/processes/alice:my-flow/execution", json={"inputs": INPUTS},
                          headers={**auth(), **ASYNC})
    assert refused.status_code == 429 and "you have 5 jobs running" in refused.text
    assert run_draft(client).status_code == 429 and len(runtime.submitted) == 5
    runtime.runs[jobs[0]] = dataclasses.replace(runtime.runs[jobs[0]], phase="Succeeded")
    assert run_draft(client).status_code == 201


def test_someone_elses_running_jobs_dont_count(client, runtime):  # noqa: F811
    for _ in range(5):
        started(client, runtime)
    for run in list(runtime.runs.values()):
        runtime.runs[run.name] = dataclasses.replace(run, labels={**run.labels, caller.OWNER_LABEL: SOMEONE})
    assert run_draft(client).status_code == 201


@pytest.mark.parametrize("value, expected", [(None, 5), (1, 1), (12, 12)])
def test_running_jobs_is_a_whole_number_from_one(value, expected):
    assert running_jobs(value) == expected


@pytest.mark.parametrize("value", [0, -1, 2.5, True, "5"])
def test_running_jobs_refuses_anything_else(value):
    with pytest.raises(ValueError, match="running_jobs"):
        running_jobs(value)
