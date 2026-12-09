from pathlib import Path

import pytest
from pygeoapi.process.base import ProcessorExecuteError

from hydrowf_core.adapters.argo import BadInputs, render
from hydrowf_core.adapters.ogc import process_description
from hydrowf_ogc.processor import PipelineProcessor
from hydrowf_ogc.registry import RegistryError, find_pipeline, load_entries

REGISTRY = Path(__file__).parent / "fixtures" / "entries.yaml"
SIMULATION = {"name": "hydrowf_ogc.processor.PipelineProcessor", "registry": str(REGISTRY),
              "pipeline": {"id": "hydrowf/ngiab-simulation", "version": "0.1.0"}}


def test_metadata_is_the_pipelines_process_description():
    entries = load_entries(REGISTRY)
    expected = process_description(find_pipeline(entries, "hydrowf/ngiab-simulation", "0.1.0"), entries)
    assert PipelineProcessor(SIMULATION).metadata == expected


def test_execute_is_left_to_the_manager():
    with pytest.raises(ProcessorExecuteError):
        PipelineProcessor(SIMULATION).execute({"feature": "cat-1"})


def test_an_unknown_pipeline_fails_when_loaded():
    with pytest.raises(RegistryError, match="ngiab-simulation@9.9.9 is not in the registry"):
        PipelineProcessor({**SIMULATION, "pipeline": {"id": "hydrowf/ngiab-simulation", "version": "9.9.9"}})


def test_a_broken_registry_fails_when_loaded(tmp_path):
    broken = tmp_path / "entries.yaml"
    good, bad = "tool: {id: hydrowf/ngiab-run, version: 2.1.0}", "tool: {id: hydrowf/ngiab-run, version: 9.9.9}"
    broken.write_text(REGISTRY.read_text().replace(good, bad))
    with pytest.raises(RegistryError, match="hydrowf/ngiab-run@9.9.9 is not a registered tool"):
        load_entries(broken)


# ---- the registry the image ships (registry/entries.yaml), not the fixture

SHIPPED = Path(__file__).parents[1] / "registry" / "entries.yaml"
CALIBRATION_INPUTS = {"gage": "gage-01031510", "start_date": "2017-10-01", "end_date": "2019-09-30",
                      "hydrofabric": "s3://my-bucket/hydrofabric/v2.2/conus_nextgen.gpkg"}


def test_the_shipped_registry_loads_with_both_pipelines():
    entries = load_entries(SHIPPED)                  # runs hydrowf_core.registry.check on the whole file
    pipelines = {entry.id for entry in entries if entry.kind == "pipeline"}
    assert {"hydrowf/ngiab-simulation", "hydrowf/ngiab-calibration"} <= pipelines


HYDROFABRIC = "s3://my-bucket/hydrofabric/v2.2/conus_nextgen.gpkg"
GRAPH = "s3://my-bucket/hydrofabric/v2.2/conus_igraph_network.gpickle"
SIMULATION_INPUTS = {"feature": "gage-01031510", "start_date": "2017-10-01", "end_date": "2017-10-31",
                     "hydrofabric": HYDROFABRIC, "hydrofabric_graph": GRAPH}


def test_the_hydrofabric_files_cant_be_swapped():
    """The datatypes' patterns (hydrofabric-gpkg, hydrofabric-graph 1.1.0) hold for every pipeline carrying them."""
    entries = load_entries(SHIPPED)
    simulation = find_pipeline(entries, "hydrowf/ngiab-simulation", "0.2.0")
    render(simulation, entries, SIMULATION_INPUTS, lambda image: None, name="job-1")
    with pytest.raises(BadInputs, match=r"input hydrofabric: '.*conus_igraph_network.gpickle' does not match"):
        render(simulation, entries, {**SIMULATION_INPUTS, "hydrofabric": GRAPH, "hydrofabric_graph": HYDROFABRIC},
               lambda image: None, name="job-1")
    schema = process_description(simulation, entries)["inputs"]["hydrofabric_graph"]["schema"]
    assert schema["allOf"] == [{"pattern": r"^(?:.+\.gpickle)$"}]


def test_calibration_renders_with_its_defaults():
    entries = load_entries(SHIPPED)
    workflow = render(find_pipeline(entries, "hydrowf/ngiab-calibration", "0.1.0"), entries, CALIBRATION_INPUTS,
                      lambda image: None, name="job-1")
    [calibrate] = [t for t in workflow["spec"]["templates"] if t["name"] == "step-calibrate"]
    assert calibrate["container"]["command"] == ["/opt/ngiab_calibrate.sh"]
    assert calibrate["container"]["args"][2:] == ["gage-01031510", "100", "365", "0.5"]
    # uid 1000 has no passwd entry in the image: without HOME, ~/.ngiab is /.ngiab and the step fails
    assert {"name": "HOME", "value": calibrate["container"]["workingDir"]} in calibrate["container"]["env"]


@pytest.mark.parametrize("name, value, ok", [
    ("gage", "gage-01031510", True),
    ("gage", "01031510", False),                 # the preprocessor would read it as cat-01031510
    ("gage", "cat-5173", False),
    ("start_date", "2017-10-01", True),
    ("start_date", "2017-10-01 06:00", True),    # the preprocessor's two formats
    ("start_date", "2017/10/01", False),
    ("start_date", "2017-10-01T06:00", False),
    ("configuration_name", "my_calibration-2", True),
    ("configuration_name", "-x", False),              # to-cng's argparse would read it as an option
    ("configuration_name", "two words", False),
])
def test_shipped_calibration_inputs_follow_the_preprocessors_formats(name, value, ok):
    entries = load_entries(SHIPPED)
    pipeline = find_pipeline(entries, "hydrowf/ngiab-calibration", "0.1.0")

    def run():
        return render(pipeline, entries, {**CALIBRATION_INPUTS, name: value}, lambda image: None)
    if ok:
        run()
    else:
        with pytest.raises(BadInputs, match=rf"input {name}\b.* does not match"):   # pipeline's or a tool's
            run()


@pytest.mark.parametrize("feature", ["gage-01646500", "cat-5173", "wb-5173", "5173"])
def test_shipped_simulation_takes_every_feature_form_the_preprocessor_does(feature):
    entries = load_entries(SHIPPED)
    inputs = {**CALIBRATION_INPUTS, "feature": feature}
    del inputs["gage"]
    render(find_pipeline(entries, "hydrowf/ngiab-simulation", "0.1.0"), entries, inputs, lambda image: None)


def test_shipped_descriptions_publish_the_tools_patterns():
    entries = load_entries(SHIPPED)
    simulation = process_description(find_pipeline(entries, "hydrowf/ngiab-simulation", "0.1.0"), entries)["inputs"]
    assert simulation["start_date"]["schema"]["pattern"] == "^(?:[0-9]{4}-[0-9]{2}-[0-9]{2}( [0-9]{2}:[0-9]{2})?)$"
    assert simulation["configuration_name"]["schema"]["pattern"] == "^(?:[A-Za-z0-9][A-Za-z0-9_-]*)$"
    calibration = process_description(find_pipeline(entries, "hydrowf/ngiab-calibration", "0.1.0"), entries)["inputs"]
    assert calibration["gage"]["schema"]["allOf"] == [         # its own, then preprocess.feature, calibrate.gage
        {"pattern": "^(?:gage-[0-9A-Za-z]+)$"},
        {"pattern": "^(?:(gage|cat|wb)-[0-9A-Za-z]+|[0-9]+)$"},
        {"pattern": "^(?:(gage-)?[0-9A-Za-z]+)$"},
    ]
