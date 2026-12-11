"""Per-catchment formulations (ngen-realization 2.0.0): a config may run other models in some catchments
("CFE everywhere, LSTM in cat-X"). ngiab-run 2.3.0 keeps them, checks each formulation where it runs, and refuses
catchment ids its run folder doesn't have: such a config is tied to its basin."""
import json
import subprocess
import sys

import pytest

from hydrowf_core.models.entries import config_problems
from test_ngen_realization import CFE, ENTRIES, FIXTURES, NGEN, module, portable, run_folder, setup  # noqa: F401

SCHEMA_2 = next(e for e in ENTRIES if e.id == "hydrowf/ngen-realization" and e.version == "2.0.0").json_schema
RUN_23 = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.3.0")
SCRIPT_23 = RUN_23.files[".hydrowf/ngiab_run.py"]
WITH_CATCHMENTS = [p for p in NGEN if "catchments" in json.loads(p.read_text())]
REFUSED = {"example_multilayer_realization_config.json": "catchments: 'agg-1' does not match",   # not a hydrofabric id
           "test_realization_config.json": "'tshirt_c' is not one of"}                           # not a BMI formulation


def no_forcing(realization):
    """`portable`, and no per-catchment forcing either."""
    found = portable(realization)
    if "catchments" in found:
        found["catchments"] = {c: {k: v for k, v in e.items() if k != "forcing"}
                               for c, e in found["catchments"].items()}
    return found


# ---- the schema

@pytest.mark.parametrize("path", WITH_CATCHMENTS, ids=lambda p: p.name)
def test_ngens_examples_with_catchments_follow_2_0_0_once_their_forcing_is_left_out(path):
    problems = config_problems(no_forcing(json.loads(path.read_text())), SCHEMA_2)
    if path.name in REFUSED:
        assert any(REFUSED[path.name] in problem for problem in problems), problems
    else:
        assert problems == []


@pytest.mark.parametrize("path", [p for p in NGEN if p not in WITH_CATCHMENTS] + sorted(
    (FIXTURES / "chains").glob("*.json")), ids=lambda p: p.name)
def test_what_follows_1_0_0_follows_2_0_0(path):
    assert config_problems(portable(json.loads(path.read_text())), SCHEMA_2) == []


def test_a_catchments_forcing_is_refused_saying_where_it_comes_from():
    config = portable(json.loads((FIXTURES / "ngen" / "example_realization_config.json").read_text()))
    assert "catchments/cat-27/forcing: 'leave it out: ngiab-run takes the forcing from the run folder' was expected" \
        in config_problems(config, SCHEMA_2)


def test_a_catchment_is_named_by_its_hydrofabric_id_and_there_are_at_most_500():
    config = portable(json.loads((FIXTURES / "chains" / "lstm.json").read_text()))
    assert config_problems({**config, "catchments": {"wb-1": config["global"]}}, SCHEMA_2) == [
        "catchments: 'wb-1' does not match '^cat-[0-9]{1,10}$'"]
    many = {f"cat-{n}": config["global"] for n in range(501)}
    assert config_problems({**config, "catchments": many}, SCHEMA_2) == ["catchments: it has too many properties"]


# ---- ngiab-run 2.3.0's script

LSTM = module("bmi_python", "q", python_type="lstm.bmi_LSTM", init_config="./config/cat_config/lstm/{{id}}.yml")


def overridden(*catchments, formulation=None):
    """The CFE setup with `catchments` running LSTM instead."""
    config = setup(CFE)
    return {**config, "catchments": {c: {"formulations": [formulation or LSTM]} for c in catchments}}


def prepare(folder, config):
    script, config_path = folder.parent / "ngiab_run.py", folder.parent / "realization-config.json"
    script.write_text(SCRIPT_23)
    config_path.write_text(json.dumps(config))
    code = f"import runpy; runpy.run_path({str(script)!r})['write_realization']({str(folder)!r}, {str(config_path)!r})"
    return subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)


def test_a_catchments_own_formulation_is_kept_and_checked_only_where_it_runs(run_folder):  # noqa: F811
    (run_folder / "config" / "cat_config" / "lstm").mkdir()
    (run_folder / "config" / "cat_config" / "lstm" / "cat-2.yml").write_text("")       # cat-2 only: it runs LSTM
    (run_folder / "config" / "cat_config" / "CFE" / "cat-2.ini").unlink()             # nor CFE's file there
    done = prepare(run_folder, overridden("cat-2"))
    assert done.returncode == 0, done.stderr
    written = json.loads((run_folder / "config" / "realization.json").read_text())
    # ngen stops without a forcing per catchment ("No forcing definition was found for cat-2"): the folder's
    assert written["catchments"] == {"cat-2": {"formulations": [LSTM], "forcing": written["global"]["forcing"]}}


@pytest.mark.parametrize("config, message", [
    (overridden("cat-2", "cat-77", "cat-78"),
     "catchments cat-77, cat-78 aren't in this run's hydrofabric (its 2: cat-1, cat-2); "
     "the config was made for another basin"),
    (overridden(*(f"cat-{n}" for n in range(100, 112))),
     "catchments cat-100, cat-101, cat-102, cat-103, cat-104, cat-105, cat-106, cat-107, cat-108, cat-109 and 2 more "
     "aren't in this run's hydrofabric"),
    (overridden("cat-77"), "catchment cat-77 isn't in this run's hydrofabric"),
    (overridden("cat-2"), "cat-2: bmi_python bmi_python: init_config ./config/cat_config/lstm/{{id}}.yml has no file "
                          "for 1 of 1 catchments, e.g. ./config/cat_config/lstm/cat-2.yml"),
    (overridden("cat-2", formulation=setup(CFE, output="nope")["global"]["formulations"][0]),
     "cat-2: bmi_multi: main_output_variable nope isn't one of its modules' (Q_OUT)"),
], ids=["unknown catchments", "more than ten", "one", "an override's init_config", "an override's bmi_multi"])
def test_an_override_that_cant_run_here_stops_before_ngen_saying_why(run_folder, config, message):  # noqa: F811
    before = (run_folder / "config" / "realization.json").read_text()
    done = prepare(run_folder, config)
    assert done.returncode == 1 and message in done.stderr, done.stderr
    assert "cat-77: " not in done.stderr and "cat-100: " not in done.stderr     # an unknown one isn't checked further
    assert (run_folder / "config" / "realization.json").read_text() == before


@pytest.mark.parametrize("catchments", [None, {}], ids=["left out", "empty"])
def test_without_catchments_2_3_0_writes_what_2_2_0_writes(run_folder, catchments):  # noqa: F811
    from test_ngen_realization import prepare as prepare_22
    done = prepare_22(run_folder, setup(CFE))
    assert done.returncode == 0, done.stderr
    by_22 = (run_folder / "config" / "realization.json").read_text()
    done = prepare(run_folder, setup(CFE) if catchments is None else {**setup(CFE), "catchments": catchments})
    assert done.returncode == 0, done.stderr
    assert (run_folder / "config" / "realization.json").read_text() == by_22


def test_the_2_3_0_script_has_nothing_argo_would_evaluate():
    assert not any(text in SCRIPT_23 for text in ("{{", "$(", "$$"))


def test_2_3_0_takes_both_schema_versions_and_runs_as_2_2_0_does():
    run_22 = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.2.0")
    [param] = [p for p in RUN_23.inputs if p.name == "realization"]
    assert [f"{s.id}@{s.version}" for s in param.schemas] == ["hydrowf/ngen-realization@1.0.0",
                                                              "hydrowf/ngen-realization@2.0.0"]
    values = {"ngen_run": "/w/ngen-run", "realization": "/w/inputs/realization.json", "workdir": "/w", "cpu": 4,
              "run": "r"}
    assert RUN_23.argv(values) == run_22.argv(values) and RUN_23.image == run_22.image


def test_the_pipeline_runs_a_config_with_overrides_through_2_3_0_and_to_cng_0_7_0():
    from hydrowf_core.adapters.argo import render
    from hydrowf_core.models import ENTRIES as KINDS
    from hydrowf_ogc.registry import find_pipeline
    lstm = portable(json.loads((FIXTURES / "chains" / "lstm.json").read_text()))
    cfe = portable(json.loads((FIXTURES / "chains" / "sloth-nom-cfe.json").read_text()))
    [config] = KINDS.validate_python([{"kind": "config", "id": "alice/cfe-lstm-2655", "version": "0.1.0",
                                       "title": "CFE, LSTM in cat-2655", "type": {"id": "hydrowf/ngen-realization",
                                                                                  "version": "2.0.0"},
                                       "value": {**cfe, "catchments": {"cat-2655": lstm["global"]}}}])
    pipeline = find_pipeline(ENTRIES, "hydrowf/ngiab-realization-run", "0.2.0")
    workflow = render(pipeline, [*ENTRIES, config], {"ngen_run": "s3://my-bucket/runs/r1/",
                                                     "realization": "alice/cfe-lstm-2655@0.1.0"},
                      lambda image: None, name="job-1")
    images = {t["name"]: t["container"]["image"] for t in workflow["spec"]["templates"] if "container" in t}
    assert images["step-run"] == RUN_23.image
    assert images["step-to-cng"].endswith("@sha256:92ace6615cc168a555e0d65cc0619d8101d0a0552e21094b38c748969626783d")
    [raw] = [a["raw"]["data"] for t in workflow["spec"]["templates"] if t["name"] == "step-run"
             for a in t["inputs"]["artifacts"] if "raw" in a and a["name"] == "realization"]
    assert json.loads(raw)["catchments"]["cat-2655"] == lstm["global"]
