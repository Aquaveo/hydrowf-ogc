from pathlib import Path

import pytest
from pygeoapi.process.base import ProcessorExecuteError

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
