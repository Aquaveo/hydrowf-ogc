"""PipelineProcessor: one pygeoapi process per pipeline.

The processor is the process's description only. Running is the manager's job (ArgoManager
submits to Argo), so `execute` is never called; the same split as 52North's KubernetesProcessor.

pygeoapi config:

    resources:
      example:simulation:
        type: process
        processor:
          name: hydrowf_ogc.processor.PipelineProcessor
          registry: ${HYDROWF_REGISTRY}                    # an entries file, e.g. mounted from hydrowf-tools
          pipeline: {id: example/simulation, version: 0.1.0}

With the processes coming from hydrowf-registry instead (ArgoManager, HYDROWF_REGISTRY_URL), the manager
builds each one with PipelineProcessor.from_entries.
"""
from __future__ import annotations

from pygeoapi.process.base import BaseProcessor, ProcessorExecuteError

from hydrowf_core.adapters.ogc import process_description
from hydrowf_core.models import Pipeline
from hydrowf_core.models.entries import Entry
from hydrowf_ogc.registry import find_pipeline, load_entries


class PipelineProcessor(BaseProcessor):
    draft = False                       # a draft run's: render(draft=True), the pipeline never published

    def __init__(self, processor_def: dict):
        self.entries = load_entries(processor_def["registry"])
        ref = processor_def["pipeline"]
        self.pipeline = find_pipeline(self.entries, ref["id"], str(ref["version"]))
        super().__init__(processor_def, process_description(self.pipeline, self.entries))

    @classmethod
    def from_entries(cls, process_id: str, pipeline: Pipeline, entries: list[Entry],
                     draft: bool = False) -> PipelineProcessor:
        """The process `process_id` (e.g. example:simulation@0.1.0) running `pipeline`, with `entries` holding
        its tools and data. The description's id is the process id, so it matches the process's URL. `draft`:
        the pipeline isn't published (a draft run, <ns>:<name>@draft)."""
        processor = cls.__new__(cls)
        processor.entries, processor.pipeline, processor.draft = entries, pipeline, draft
        description = {**process_description(pipeline, entries), "id": process_id}
        BaseProcessor.__init__(processor, {"name": process_id}, description)
        return processor

    def execute(self, data: dict, outputs: dict | None = None):
        raise ProcessorExecuteError(user_msg="pipelines run through hydrowf_ogc.manager.ArgoManager")

    def __repr__(self):
        return f"<PipelineProcessor> {self.pipeline.id}@{self.pipeline.version}"
