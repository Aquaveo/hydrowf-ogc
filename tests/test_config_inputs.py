"""Config inputs through /ogc (hydrowf-core design configs.md 5): a process describes the configs it takes, and a
run uses a config the caller may use (public, or their own), named <namespace>/<name>@<version>."""
import json

import pytest
from test_caller_pipelines import TokenRegistry, auth, client, kube, runtime  # noqa: F401
from test_manager import ME, SOMEONE

PROCESS = "alice:eval-run"
EVAL = {"id": "alice/eval", "version": "1.0.0"}


def own(id, owner=ME, **body):
    return {"id": id, "version": "0.1.0", "title": id, "visibility": "owner", "owner": owner, **body}


SCHEMA = own("alice/eval", version="1.0.0", kind="schema",
             json_schema={"type": "object", "properties": {"metrics": {"type": "array"}}})
QUICK = own("alice/quick", kind="config", type=EVAL, value={"metrics": ["kge"], "note": "{{workflow.name}}"})
TOOL = own("alice/evaluate", kind="tool", image="busybox:1.36", command=["cat"], args=["{settings}"],
           inputs=[{"name": "settings", "type": "config", "schemas": [EVAL]}])
PIPELINE = own("alice/eval-run", kind="pipeline",
               inputs=[{"name": "settings", "type": "config", "schemas": [EVAL]}],
               steps=[{"name": "evaluate", "tool": {"id": "alice/evaluate", "version": "0.1.0"},
                       "inputs": {"settings": {"input": "settings"}}}])
THEIRS = own("bob/secret", owner=SOMEONE, kind="config", type=EVAL, value={"metrics": ["nse"]})


@pytest.fixture
def fake():
    return TokenRegistry(own={ME: [SCHEMA, QUICK, TOOL, PIPELINE], SOMEONE: [THEIRS]}, leak=[THEIRS])


def execute(client, settings):  # noqa: F811
    return client.post(f"/ogc/processes/{PROCESS}/execution", json={"inputs": {"settings": settings}},
                       headers={**auth(), "Prefer": "respond-async"})


def test_a_process_describes_its_config_input(client):  # noqa: F811
    described = client.get(f"/ogc/processes/{PROCESS}", params={"f": "json"}, headers=auth())
    assert described.status_code == 200, described.text
    settings = described.json()["inputs"]["settings"]
    assert settings["x-hydrowf-schemas"] == ["alice/eval@1.0.0"]
    assert settings["schema"]["type"] == "string"


def test_a_run_writes_the_callers_config_into_its_step(client, runtime):  # noqa: F811
    response = execute(client, "alice/quick@0.1.0")
    assert response.status_code == 201, response.text
    [workflow] = runtime.submitted
    [template] = [t for t in workflow["spec"]["templates"] if t["name"] == "step-evaluate"]
    [artifact] = template["inputs"]["artifacts"]
    assert json.loads(artifact["raw"]["data"]) == QUICK["value"] and "{{" not in artifact["raw"]["data"]
    used = json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"])
    assert used == {"evaluate/settings": "alice/quick@0.1.0"}


@pytest.mark.parametrize("settings, message", [
    ("bob/secret@0.1.0", "not a config this run can use"),        # someone else's, even if the registry leaks it
    ("alice/quick@9.9.9", "not a config this run can use"),
    ("alice/quick", "a config input is"),                      # pygeoapi escapes the <...> in its text
])
def test_a_config_the_caller_may_not_use_is_a_400(client, runtime, settings, message):  # noqa: F811
    response = execute(client, settings)
    assert response.status_code == 400 and message in response.text and runtime.submitted == []
