"""ArgoManager: pygeoapi jobs are Argo Workflows.

The manager keeps no job state. Executing a process renders the pipeline lego and submits it,
named after pygeoapi's job id (so job id = workflow name = the run's {run}). Every other call reads
Argo through hydrowf_core's ArgoRuntime: a job's status is the workflow's phase, the job list is the
workflows render() labelled, results are links to the pipeline's outputs (presigned when configured).
Every run belongs to the caller who submitted it (the hydrowf/owner label, hydrowf_ogc.caller):
the caller sees, reads and dismisses only their own, and passes as file or directory inputs only
their own jobs' outputs or keys under a shared prefix (check_inputs). Any pygeoapi worker can answer
for any job, and a restart loses nothing.

pygeoapi config:

    server:
      manager:
        name: hydrowf_ogc.manager.ArgoManager
        connection:                                # pygeoapi's "where jobs are stored": Argo
          host: https://argo-server.argo:2746     # or HYDROWF_ARGO_HOST
          namespace: argo
          bucket: my-bucket                        # the artifact repository bucket
          verify_ssl: true
          entrypoints: {}                          # image -> ENTRYPOINT, for tools without `command`
          downloads: {endpoint: https://s3.example.org}   # presigned result links: see downloads.py
          shared_inputs: [hydrofabric/]            # key prefixes every caller may pass as an input
          retention: {days: 30}                    # a finished job and its outputs are deleted after (default 30)
          registry: {url: http://hydrowf-registry:8000, ttl: 60}   # processes from the registry: see registry.py
          credentials: {role_arn: arn:aws:iam::0:role/reader}     # read keys for a job's outputs: see credentials.py
        output_dir: /tmp                           # required by pygeoapi's schema; unused

With `registry` (or HYDROWF_REGISTRY_URL), the processes are the registry's pipelines, each version
as `<ns>:<name>@<version>` and the latest as `<ns>:<name>` (a lego id's `/` as `:`: core's ogc_id); the
config's process resources are then not used. Without it, each resource's key should be its pipeline's
`<ns>:<name>` (or `…@<version>`), so a job's process id (from its labels) names it; a key that doesn't is
logged at startup. A caller
sees and runs the public ones and their own (the registry read with their token: registry.py; over an
http:// registry URL, that token crosses the cluster network unencrypted).

The Argo token comes from HYDROWF_ARGO_TOKEN, never from the config file.

Memoization (hydrowf-core design user-data.md 8): every run records its steps' memo keys (core's step_keys), and
an s3:// input counts by the produced_by of the live data lego that holds it. With a registry, and unless the
execute body says `"memo": false`, a memoizable step whose key a live data lego the caller may use was written
under (their own first, then public) is reused, not run: render leaves it out, and the job's steps say `cached`.
"""
from __future__ import annotations

import json
import logging
import math
import mimetypes
import os
import re
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

import yaml
from botocore.exceptions import BotoCoreError, ClientError
from hera.exceptions import InternalServerError, NotFound
from pydantic import TypeAdapter, ValidationError
from pygeoapi.process.base import (BaseProcessor, JobNotFoundError, JobResultNotFoundError,
                                   ProcessorExecuteError, UnknownProcessError)
from pygeoapi.process.manager.base import BaseManager
from pygeoapi.util import DATETIME_FORMAT, JobStatus

from hydrowf_core.adapters.argo import (FILE_TYPES, MAX_KEEP_DAYS, BadInputs, InputKey, Reader, UnsupportedForArgo,
                                        latest_datatypes, output_formats, render, step_keys)
from hydrowf_core.adapters.argo_runtime import ArgoRuntime, RunStatus
from hydrowf_core.models import Pipeline
from hydrowf_core.models.lego import (DataLego, DataSource, DatatypeLego, Lego, LegoId, LegoRef, Link, Port, SemVer,
                                      StacStorage, ToolLego, chosen_format, ogc_id)
from hydrowf_ogc import caller, catalog, stac
from hydrowf_ogc.credentials import Vendor, policy_fits, vendor_from
from hydrowf_ogc.deletes import Eraser, Undeletable, erased, overlaps
from hydrowf_ogc.downloads import Presigner, TooLarge, clean_key, presigner_from, split_s3_url
from hydrowf_ogc.processor import PipelineProcessor
from hydrowf_ogc.publish import Publisher, Unpublishable, publisher_from, stored
from hydrowf_ogc.pause import CHECK_SECONDS, PAUSE_DAYS, Pauser, stop_at
from hydrowf_ogc.quota import GB, OverQuota, Usage, pause_settings, quota_bytes
from hydrowf_ogc.registry import LEGO, RegistryError, RegistryProcesses, RemoteRegistry, usable_legos, version_key
from hydrowf_ogc.uploads import TOOL_AUTHORS, NoUploads, Uploads, uploads_from
from hydrowf_ogc import data as datalegos
from hydrowf_ogc.data import S3_ERRORS, BucketUnavailable, NeedsToken, NoData, Shapes

LOGGER = logging.getLogger(__name__)


class BadExecuteRequest(ProcessorExecuteError):
    """The inputs don't fit the pipeline (HTTP 400 instead of pygeoapi's default 500)."""
    http_status_code = 400
    ogc_exception_code = "InvalidParameterValue"


class OverQuotaToRun(ProcessorExecuteError):
    """The caller is at their storage quota (quota.py): a 413, with their usage in the message."""
    http_status_code = 413
    ogc_exception_code = "QuotaExceeded"


class StorageUnknown(ProcessorExecuteError):
    """The caller's usage can't be read (the bucket): a 503, never a run past the quota."""
    http_status_code = 503
    ogc_exception_code = "ServiceUnavailable"


class WithdrawnData(ProcessorExecuteError):
    """The pipeline names a data version its owner withdrew (hydrowf-core design user-data.md 6.4): a 410."""
    http_status_code = 410
    ogc_exception_code = "Gone"


class RegistryUnavailable(ProcessorExecuteError):
    """What the run needs from the registry can't be read now: a 503, never a run on a guess."""
    http_status_code = 503
    ogc_exception_code = "ServiceUnavailable"


class CredentialsUnavailable(Exception):
    """No read keys for this job (none offered, or its outputs can't be scoped): a 404."""


PUBLISH_FIELDS = {"id", "version", "title", "description", "visibility", "extent"}   # all a client may set


class ForbiddenInput(ProcessorExecuteError):
    """An input the caller may not read (HTTP 403). Missing and someone else's look the same."""
    http_status_code = 403
    ogc_exception_code = "Forbidden"


MIMETYPE = "application/json"

JOB_NAME = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,251}[a-z0-9])?")   # a workflow name, as job ids are


def job_of_key(key: str, owner: str) -> str | None:
    """The job whose output `key` is, if it is one output of a job of `owner`'s: users/<owner>/runs/<job>/
    <step>/<output>[/...] (render's layout for an owner), or <job>/<pod>/<output>[/...] for jobs from before
    it. Never a whole job or step (which would stage every output, and the logs, into one pod), and never
    another user's space: None for anything else."""
    parts = key.rstrip("/").split("/")
    if parts[0] == "users":
        return parts[3] if owner and len(parts) >= 6 and parts[1] == owner and parts[2] == "runs" else None
    if parts[0] in ("platform", "uploads"):        # shared data; uploads in progress (never a job's)
        return None
    return parts[0] if len(parts) >= 3 else None


STATUS = {                                    # Argo phase -> OGC job status
    "Pending": JobStatus.accepted,
    "Running": JobStatus.running,
    "Succeeded": JobStatus.successful,
    "Failed": JobStatus.failed,
    "Error": JobStatus.failed,
}


# A step's status for clients: the same words whatever runs the steps (Argo here, an HPC adapter later). Two more
# come from the run, not a node: "cached" (its outputs were reused, hydrowf/cached) and "skipped" for a step only
# reused steps read from (hydrowf/skipped)
STEP_STATUS = {                               # Argo node phase -> step status
    "Pending": "pending",
    "Running": "running",
    "Succeeded": "successful",
    "Failed": "failed",
    "Error": "failed",
    "Skipped": "skipped",
    "Omitted": "skipped",
}


def get_progress(value: str | None, succeeded: bool = False) -> int:
    """Percent done from Argo's "done/total"; 0 when it can't be read."""
    if succeeded:
        return 100
    try:
        done, total = map(int, value.split("/"))
    except (ValueError, AttributeError, TypeError):
        return 0
    return max(0, min(100, done * 100 // total)) if total > 0 else 0


def format_datetime(value: datetime | None) -> str | None:
    return value.astimezone(timezone.utc).strftime(DATETIME_FORMAT) if value else None


def job_message(run: RunStatus, pause_days: float) -> str:
    """Argo's message, or, for a job paused at the storage quota (pause.py), why and what to do."""
    if run.suspended and run.paused_since is None:
        return "pausing at your storage quota: the step at work finishes first; delete data, then resume the job"
    if run.suspended:
        return (f"paused at your storage quota: delete data, then resume the job; it is stopped if still paused "
                f"at {format_datetime(stop_at(run, pause_days))}")
    if run.stopped:
        return f"stopped: paused {pause_days:g} days at your storage quota (its kept outputs stay)"
    return run.message


def job_dict(run: RunStatus, pause_days: float = PAUSE_DAYS) -> dict:
    """A pygeoapi job record (the keys pygeoapi.api.processes reads) for one run."""
    times = [t for t in (run.created_at, run.started_at, run.finished_at) if t is not None]
    return {
        "type": "process",
        "identifier": run.name,
        "process_id": ogc_id(run.pipeline),        # hydrowf:ngiab-simulation (a run from before namespaces: its name)
        "status": STATUS.get(run.phase, JobStatus.accepted).value,   # "" = not picked up yet
        "message": job_message(run, pause_days),
        "progress": get_progress(run.progress, succeeded=run.phase == "Succeeded"),
        "mimetype": MIMETYPE,
        "location": None,
        "created": format_datetime(run.created_at),
        "started": format_datetime(run.started_at or run.created_at),  # pygeoapi sorts jobs by it
        "finished": format_datetime(run.finished_at),
        "updated": format_datetime(max(times, default=None)),
    }


def result_link(s3_url: str, presigner: Presigner | None) -> dict:
    """One output in a job's results, for its s3://<bucket>/<key>; s3 is the lasting address another
    pipeline takes as an input, and every href downloads (presigned: it expires).

    - <key>.tgz (data stored with archive: tgz, and every output of jobs from before files): one link.
    - <key>/ (a directory stored as files): its files, each with a link, at most MAX_LISTED of them;
      `truncated` says whether there were more. If they can't be listed, `error` says so.
    - any other key (a file stored as itself): one link, typed by its file name.

    presigner is None when the manager config has no `downloads` section: the link is then the s3://
    URL alone, as before downloads existed.
    """
    if presigner is None:
        return {"href": s3_url}
    if s3_url.endswith(".tgz"):
        return {"href": presigner.url(s3_url), "type": "application/gzip", "s3": s3_url}
    if s3_url.endswith("/"):
        link = {"s3": s3_url, "type": "inode/directory"}
        try:
            files, truncated = presigner.list(s3_url)
        except (BotoCoreError, ClientError) as err:      # S3 unreachable or refusing: the rest still answers
            LOGGER.warning("listing %s: %s", s3_url, err)
            return {**link, "files": [], "error": "the files can't be listed right now"}
        return {**link, "truncated": truncated,
                "files": [{"path": path, "size": size, "href": presigner.url(s3_url + path)} for path, size in files]}
    kind, encoding = mimetypes.guess_type(s3_url.rsplit("/", 1)[-1])
    kind = COMPRESSED.get(encoding) or kind or "application/octet-stream"   # x.tar.gz is gzip, not a tar
    return {"href": presigner.url(s3_url), "type": kind, "s3": s3_url}


COMPRESSED = {"gzip": "application/gzip", "bzip2": "application/x-bzip2", "xz": "application/x-xz"}


KEEP_DAYS = 30
BUCKET_BACKOFF = 30                        # seconds the catalog leaves the bucket alone after it failed
REGISTRY_TTL = 60                          # seconds a registry snapshot is served before a refresh


def reader_from(section: object, bucket: str, vendor: Vendor | None) -> Reader | None:
    """The Reader render gives steps that read the bucket in place, from credentials.steps; None without it
    (such pipelines are then refused). ValueError for a section that isn't one, at startup."""
    if section is None:
        return None
    fields = {"vendor_url", "init_image", "s3_endpoint"}
    if vendor is None or not isinstance(section, dict) or not set(section) <= fields:
        raise ValueError(f"credentials.steps: {section!r} is not {{vendor_url, init_image, s3_endpoint}}")
    return Reader(image=section.get("init_image", ""), vendor_url=section.get("vendor_url", ""), bucket=bucket,
                  s3_endpoint=section.get("s3_endpoint", ""), region=vendor.region)


def usage_text(usage: dict) -> str:
    """A user's usage by part, for a refusal: "runs 1.2 GB, data 0.3 GB, uploads 0.0 GB"."""
    return ", ".join(f"{part} {usage[part] / GB:.1f} GB" for part in ("runs", "data", "uploads", "other")
                     if usage[part] or part != "other")


def keep_days(retention: object) -> int:
    """The config's retention.days: how long a finished job and its outputs are kept. ValueError when
    the section isn't {days: <whole number of days, 1 to MAX_KEEP_DAYS>}."""
    if retention is None:
        return KEEP_DAYS
    days = retention.get("days", KEEP_DAYS) if isinstance(retention, dict) and set(retention) <= {"days"} else None
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= MAX_KEEP_DAYS:
        raise ValueError(f"retention: {retention!r} is not {{days: <whole number of days, 1 to {MAX_KEEP_DAYS}>}}")
    return days


def registry_from(section: object, fetch: Any = None) -> RemoteRegistry | None:
    """The config's `registry: {url, ttl}` (HYDROWF_REGISTRY_URL overrides the url); None without a url,
    and the processes then come from the config's resources. ValueError for a section that isn't one."""
    section = section or {}
    if not isinstance(section, dict) or not set(section) <= {"url", "ttl"}:
        raise ValueError(f"registry: {section!r} is not {{url: <hydrowf-registry URL>, ttl: <seconds>}}")
    url = os.environ.get("HYDROWF_REGISTRY_URL") or section.get("url")
    if not url:
        return None
    if not isinstance(url, str) or urlsplit(url).scheme not in ("http", "https") or not urlsplit(url).hostname:
        raise ValueError(f"registry: url {url!r} is not an http(s) URL")
    ttl = section.get("ttl", REGISTRY_TTL)
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not math.isfinite(ttl) or ttl < 1:
        raise ValueError(f"registry: ttl {ttl!r} is not a number of seconds, at least 1")
    return RemoteRegistry(url, ttl, fetch) if fetch else RemoteRegistry(url, ttl)


def shared_prefixes(value: object) -> tuple[str, ...]:
    """The config's shared_inputs: key prefixes like `hydrofabric/`. ValueError when one isn't."""
    if value is None:
        return ()
    if not isinstance(value, list):
        raise ValueError(f"shared_inputs: {value!r} is not a list of key prefixes")
    for prefix in value:
        if not (isinstance(prefix, str) and prefix.endswith("/") and clean_key(prefix)):
            raise ValueError(f"shared_inputs: {prefix!r} is not a key prefix ending in /, like hydrofabric/")
    return tuple(value)


@contextmanager
def job_lookup(job_id: str) -> Iterator[None]:
    """Argo's NotFound is pygeoapi's JobNotFoundError (HTTP 404)."""
    try:
        yield
    except NotFound as err:
        raise JobNotFoundError(f"no job {job_id}") from err


class ArgoManager(BaseManager):
    # pygeoapi's execute_process keeps the processor it runs on the manager (self.processor), set and
    # read back within one call. One manager serves every request thread, so a shared attribute would let
    # two concurrent executions swap processors: here it is per thread.
    @property
    def processor(self) -> BaseProcessor | None:
        return getattr(self._per_thread, "processor", None)

    @processor.setter
    def processor(self, processor: BaseProcessor | None) -> None:
        self._per_thread.processor = processor

    def __init__(self, manager_def: dict):
        self._per_thread = threading.local()
        super().__init__(manager_def)
        self.is_async = True
        self.supports_subscribing = False
        argo = manager_def.get("connection") or {}
        self.entrypoints: dict[str, list[str]] = argo.get("entrypoints", {})
        self.bucket: str = argo["bucket"]
        self.shared_inputs = shared_prefixes(argo.get("shared_inputs"))
        self.keep_days = keep_days(argo.get("retention"))
        self.runtime: Any = manager_def.get("runtime") or ArgoRuntime(   # `runtime`: tests pass a fake
            host=os.environ.get("HYDROWF_ARGO_HOST", argo.get("host", "")),
            bucket=self.bucket,
            namespace=argo.get("namespace", "argo"),
            token=os.environ.get("HYDROWF_ARGO_TOKEN"),
            verify_ssl=argo.get("verify_ssl", True),
        )
        self.presigner: Presigner | None = manager_def.get("presigner") or presigner_from(argo.get("downloads"))
        self.registry = registry_from(argo.get("registry"), manager_def.get("registry_fetch"))
        self.vendor: Vendor | None = manager_def.get("vendor") or vendor_from(argo.get("credentials"))
        self.namespace: str = argo.get("namespace", "argo")
        self.reader: Reader | None = manager_def.get("reader") or reader_from(
            (argo.get("credentials") or {}).get("steps"), self.bucket, self.vendor)
        self.publisher: Publisher | None = manager_def.get("publisher") or publisher_from(
            argo.get("publish"), self.registry.url if self.registry else None)
        self.shapes = Shapes()                     # data.py: each data lego's file-or-folder answer, once
        self.contents = catalog.ContentsCache()    # catalog.py: what each hosted version holds, kept
        self._bucket_down_until = 0.0              # catalog.py: no bucket reads until then (it just failed)
        self._lego_down_until: dict[tuple[str, str, str], float] = {}   # one lego's keys: none until then
        self._left_out: set[tuple[str, str]] = set()   # legos whose Item can't be built, logged once
        self.uploads: Uploads | None = manager_def.get("uploads") or uploads_from(
            argo.get("uploads"), self.bucket, self.publisher,
            self.presigner.endpoint if self.presigner else None)
        quota = quota_bytes(argo.get("quota"))     # quota.py: sizes listed with the reader (downloads)
        if quota is not None and self.presigner is None:
            raise ValueError("quota: a user's usage is listed with the `downloads` keys: set `downloads` too")
        self.usage: Usage | None = manager_def.get("usage") or (
            Usage(self.presigner.lister, self.bucket, quota) if self.presigner else None)
        self.pause_days, self.check_seconds = pause_settings(argo.get("quota"), PAUSE_DAYS, CHECK_SECONDS)
        # deletes.py: withdraw in the registry, list with the reader (downloads), delete with the writer (uploads)
        self.eraser: Eraser | None = manager_def.get("eraser") or (
            Eraser(self.registry.url, self.uploads.s3, self.presigner.lister, self.bucket)
            if self.registry and self.uploads and self.presigner else None)
        if self.registry:                          # the processes come from hydrowf-registry, not resources
            self.processes = RegistryProcesses(self.registry)
        else:
            for process_id, conf in (self.processes or {}).items():
                ref = (conf.get("processor") or {}).get("pipeline") or {}
                if ref and process_id not in (ogc_id(str(ref.get("id"))),
                                              f"{ogc_id(str(ref.get('id')))}@{ref.get('version')}"):
                    LOGGER.warning("process %s runs pipeline %s@%s: its jobs will name %s, which isn't this key",
                                   process_id, ref.get("id"), ref.get("version"), ogc_id(str(ref.get("id"))))

    def get_processor(self, process_id: str) -> BaseProcessor:
        if not self.registry:
            return super().get_processor(process_id)
        snapshot = self.registry.snapshot(*caller.identity())
        if process_id not in snapshot.processes:
            raise UnknownProcessError("Invalid process identifier")
        return PipelineProcessor.from_legos(process_id, snapshot.processes[process_id], snapshot.legos)

    # ---- execute: render and submit, nothing stored here

    def _execute_handler_async(self, p: BaseProcessor, job_id: str, data_dict: dict,
                               requested_outputs: dict | None = None, *args, **kwargs):
        if not isinstance(p, PipelineProcessor):
            raise ProcessorExecuteError(user_msg=f"{p!r} is not a PipelineProcessor")
        if self.usage is not None:                 # before anything is rendered or read
            try:
                self.usage.room(caller.owner())
            except OverQuota as err:
                raise OverQuotaToRun(user_msg=f"{err} ({usage_text(err.usage)}): delete data or jobs to run "
                                              "again") from err
            except BucketUnavailable as err:
                LOGGER.warning("execute: the caller's usage can't be read: %s", err)
                raise StorageUnknown(user_msg="your storage use can't be read right now") from err
        live = self._data_now() if self._reads_data(p) else None
        self._check_data_sources(p.pipeline, live)
        try:
            memo_keys, hits, legos = self._reuse(p, data_dict, live)
            workflow = render(p.pipeline, legos, data_dict, self.entrypoints.get, name=job_id, reader=self.reader,
                              labels={caller.OWNER_LABEL: caller.owner()}, keep_days=self.keep_days,
                              owner=caller.owner(), keep=caller.keep(),     # outputs under users/<owner>/runs/
                              memo_keys=memo_keys, hits=hits)
        except (BadInputs, UnsupportedForArgo) as err:      # the caller's inputs or keep: a 400
            raise BadExecuteRequest(user_msg=str(err)) from err
        except ValueError as err:          # render's preconditions (owner, name, keep_days): ours, not theirs
            LOGGER.exception("rendering %s for job %s", p.pipeline.id, job_id)
            raise ProcessorExecuteError(user_msg="the job could not be prepared; see the service's log") from err
        for step, keys in json.loads(workflow["metadata"]["annotations"].get("hydrowf/reads", "{}")).items():
            if not policy_fits(self.bucket, keys):
                raise BadExecuteRequest(user_msg=f"step {step} reads {len(keys)} keys in place: more than one "
                                                 "step's read keys can cover")
        self.check_inputs(p, data_dict)
        self.runtime.submit(workflow)
        return MIMETYPE, None, JobStatus.accepted

    @staticmethod
    def _named_data(pipeline: Pipeline) -> list[tuple[str, str]]:
        """(id, version) of every data lego a step names ({data: ...})."""
        return sorted({(source.data.id, source.data.version) for step in pipeline.steps
                       for source in step.inputs.values() if isinstance(source, DataSource)})

    def _reads_data(self, p: PipelineProcessor) -> bool:
        """Whether this execution reads the registry's data now: for the data its steps name, or for a memoizable
        tool among its steps (its key counts an s3:// input by the data holding it, `memo` or not; reuse needs it)."""
        if self.registry is None:
            return False
        tools = {(x.id, x.version): x for x in p.legos if isinstance(x, ToolLego)}
        memoizable = any(getattr(tools.get(step.tool.key()), "memoizable", False) for step in p.pipeline.steps)
        return bool(self._named_data(p.pipeline)) or memoizable

    def _data_now(self) -> list[dict] | None:
        """The data legos the caller may use as the registry holds them now (data_now, withdrawn ones left out);
        None, logged, when it can't be read."""
        try:
            return self.registry.data_now(caller.identity()[1] or "")
        except RegistryError as err:
            LOGGER.warning("execute: the registry can't be read: %s", err)
            return None

    def _check_data_sources(self, pipeline: Pipeline, live: list[dict] | None) -> None:
        """WithdrawnData when a step's {data: {id, version}} isn't among the data legos the caller may use as
        the registry holds them now (`live`, _data_now): its owner withdrew it (its bytes are gone), which the
        snapshot, up to `ttl` old, may not show yet. RegistryUnavailable when the registry couldn't be read."""
        named = self._named_data(pipeline)
        if not named or self.registry is None:
            return
        if live is None:
            raise RegistryUnavailable(user_msg="the registry can't be read right now")
        found = {(b.get("id"), b.get("version")) for b in live}
        gone = [f"{lego_id}@{version}" for lego_id, version in named if (lego_id, version) not in found]
        if gone:
            raise WithdrawnData(user_msg=f"data {', '.join(gone)} was withdrawn by its owner")

    # ---- memoization (hydrowf-core design user-data.md 8): keys for every run, reuse when asked

    def _reuse(self, p: PipelineProcessor, inputs: dict, live: list[dict] | None
               ) -> tuple[dict[str, str], dict[str, dict[str, LegoRef]], list[Lego]]:
        """(the steps' memo keys, the steps reused: {step: {output: data lego}}, the legos to render with: the
        pipeline's and the reused ones). Keys are computed for every run, so its kept outputs can be reused
        later; reuse needs `memo` and the registry's data now (`live`): without it, every step runs. BadInputs
        for inputs render would refuse."""
        data = [x for x in usable_legos(live or [], caller.owner()) if isinstance(x, DataLego)]
        keys = step_keys(p.pipeline, p.legos, inputs, self._input_key(data))
        if not keys or live is None or not caller.memo():
            return keys, {}, p.legos
        hits, used = self._hits(p, keys, data)
        if not hits:
            return keys, {}, p.legos
        by_key = {(x.id, x.version): x for x in p.legos} | {(x.id, x.version): x for x in used}   # the live ones win
        return keys, hits, list(by_key.values())

    def _input_key(self, data: list[DataLego]) -> InputKey:
        """core's InputKey for this run: an s3:// input in our bucket counts as (produced_by.key, its output, the
        path below the lego's location) of the live data lego that holds it (data.holding), when exactly one
        such answer has a key; None otherwise, and the step reading it always runs."""
        def input_key(url: str) -> tuple[str, str, str] | None:
            try:
                bucket, key = split_s3_url(url)
            except ValueError:
                return None
            if bucket != self.bucket or not clean_key(key):
                return None
            try:
                holders = datalegos.holding(data, key, self._files().folder if self.presigner else lambda _: None)
            except BucketUnavailable as err:       # whether a location is a folder can't be told: no key
                LOGGER.warning("memo key of %s: %s", key, err)
                return None
            found = {(x.produced_by.key, x.produced_by.output, key[len(x.location.rstrip("/")):].strip("/"))
                     for x in holders if x.produced_by is not None and x.produced_by.key is not None}
            return found.pop() if len(found) == 1 else None
        return input_key

    def _hits(self, p: PipelineProcessor, keys: dict[str, str], data: list[DataLego]
              ) -> tuple[dict[str, dict[str, LegoRef]], list[DataLego]]:
        """The steps whose outputs live data legos hold ({step: {output: lego}}) and those legos: a lego whose
        produced_by is the step's memo key and that output, of the datatype the step writes there (one render
        is given), the caller's own first, then public, then by id and newest version. A step is reused only
        when every output something needs from it (a pipeline output, a kept one, a step's input) has one."""
        me = caller.owner()
        tools = {(x.id, x.version): x for x in p.legos if isinstance(x, ToolLego)}
        datatypes = {(x.id, x.version) for x in p.legos if isinstance(x, DatatypeLego)}
        needed = {(link.step, link.output) for link in p.pipeline.outputs.values()}
        needed |= {(src.step, src.output) for step in p.pipeline.steps for src in step.inputs.values()
                   if isinstance(src, Link)}
        needed |= {tuple(ref.split("/", 1)) for ref in caller.keep() if ref.count("/") == 1}
        candidates: dict[tuple[str, str], list[DataLego]] = {}
        for lego in sorted(data, key=lambda x: version_key(x.version), reverse=True):    # newest first, then:
            produced, location = lego.produced_by, lego.location or ""
            if produced is None or produced.key is None or lego.type.key() not in datatypes or not location:
                continue
            # a kept output's own keys, never trusted alone: users/<its owner>/runs/<the job that wrote it>/
            if not clean_key(location) or not location.startswith(f"users/{lego.owner}/runs/{produced.job}/"):
                continue
            candidates.setdefault((produced.key, produced.output), []).append(lego)
        for found in candidates.values():
            found.sort(key=lambda x: (x.owner != me, x.id))                              # stable: newest stays first
        hits: dict[str, dict[str, LegoRef]] = {}
        used: list[DataLego] = []
        for step in p.pipeline.steps:
            tool = tools.get(step.tool.key())
            if step.name not in keys or tool is None:
                continue
            outputs: dict[str, DataLego] = {}
            for port in tool.outputs:
                if port.type not in FILE_TYPES or (step.name, port.name) not in needed:
                    continue
                written = chosen_format(step, port)
                match = next((x for x in candidates.get((keys[step.name], port.name), []) if x.type.id == written),
                             None)
                if match is None:
                    break
                outputs[port.name] = match
            else:
                if outputs:
                    hits[step.name] = {out: LegoRef(id=x.id, version=x.version) for out, x in outputs.items()}
                    used += outputs.values()
        return hits, used

    def _execute_handler_sync(self, p, job_id, data_dict, *args, **kwargs):
        # A run takes minutes: never hold an HTTP request open for it. The process description
        # advertises async-execute only, so pygeoapi picks the async handler.
        return self._execute_handler_async(p, job_id, data_dict, *args, **kwargs)

    def check_inputs(self, p: PipelineProcessor, data_dict: dict) -> None:
        """Every file, directory or dataset input the caller passed is theirs to read.

        Argo reads inputs with the cluster's own credentials, so this is the only thing between a
        caller and any key in the bucket. A key may be the output of one of the caller's jobs (render
        stores them under users/<owner>/runs/<job id>/, jobs from before it under <job id>/; job id =
        workflow name), under a shared prefix, or the location of a data lego the caller may use (public,
        or their own), of one of the port's datatypes.
        Port defaults come from the registry, not the caller, and aren't checked.
        """
        me = caller.owner()
        for port in p.pipeline.inputs:
            url = data_dict.get(port.name)
            if url is None or (port.type not in FILE_TYPES and port.type != "dataset"):   # a dataset: read in place
                continue
            try:
                bucket, key = split_s3_url(url)
            except ValueError as err:
                raise BadExecuteRequest(user_msg=f"input {port.name}: {err}") from err
            if bucket != self.bucket:              # render() drops the bucket: Argo would read ours
                raise BadExecuteRequest(user_msg=f"input {port.name}: inputs are read from s3://{self.bucket}/")
            if not clean_key(key):
                raise BadExecuteRequest(user_msg=f"input {port.name}: a key uses A-Z a-z 0-9 . _ / - only, "
                                                 "with no empty, . or .. part")
            may_read, run = self._may_read(key, me)
            if not may_read:
                legos = self._data_at(key)
                if not legos:
                    raise ForbiddenInput(user_msg=f"input {port.name}: {url} is not an output of one of your "
                                                  "jobs, a shared input or data you may use")
                if not any(lego.type.id in port.choices for lego in legos):
                    raise BadExecuteRequest(user_msg=f"input {port.name}: {url} is {legos[0].type.id} data "
                                                     f"({legos[0].id}@{legos[0].version}); this input takes "
                                                     f"{', '.join(port.choices)}")
                run = None                         # someone else's run, maybe: the lego's datatype is what counts
            if run is not None and (problem := self._type_problem(port, key, run)):
                raise BadExecuteRequest(user_msg=f"input {port.name}: {problem}")

    def _data_at(self, key: str) -> list[DataLego]:
        """The data legos the caller may use (public, or their own with a token) whose location covers `key`
        (data.holding; a key under a location that isn't "/"-ended needs the bucket's word, so `downloads`).
        None without a registry. RegistryError or BucketUnavailable, never a pass, when either can't be read."""
        if self.registry is None:
            return []
        legos = self.registry.snapshot(*caller.identity()).legos
        return datalegos.holding(legos, key, self._files().folder if self.presigner is not None else lambda _: None)

    def _type_problem(self, port: Port, key: str, run: RunStatus) -> str | None:
        """Why the output at `key` of the caller's job `run` (_may_read's answer) can't feed `port`: its run
        recorded it as another datatype (hydrowf/step-formats for every step output, a kept intermediate
        one too; hydrowf/formats for pipeline outputs of runs from before it). None when it fits, and when
        nothing is recorded for exactly that key: a run from before formats, or a file inside an output."""
        try:
            if run.step_formats:
                outputs, formats = self.runtime.step_outputs(run.name), run.step_formats
            else:
                outputs, formats = self.runtime.outputs(run.name), run.formats
        except NotFound:                           # gone since _may_read: Argo will say so when it stages
            return None
        for name, url in outputs.items():
            if split_s3_url(url)[1].rstrip("/") != key.rstrip("/"):
                continue
            written = formats.get(name, "").partition("@")[0]
            if written and written != port.data:
                return f"{url} is {written} data; this input takes {port.data}"
        return None

    def _may_read(self, key: str, me: str) -> tuple[bool, RunStatus | None]:
        """Whether `me` may pass `key`, and the job run it belongs to (None for a shared key): something
        below a shared prefix (never the whole prefix), or one output of one of `me`'s jobs:
        users/<me>/runs/<job>/<step>/<output>[/...] (or, for a job from before that layout,
        <job>/<pod>/<output>[/...]), never a whole job or a whole step, which would stage every output
        (and the logs) into one pod. The job's hydrowf/owner label must be `me` too: the key alone is a name."""
        if any(key.startswith(prefix) and len(key.rstrip("/")) >= len(prefix) for prefix in self.shared_inputs):
            return True, None
        job = job_of_key(key, me)
        if job is None or not JOB_NAME.fullmatch(job):   # never ask Argo about a name it can't have
            return False, None
        try:
            run = self.runtime.status(job)
        except NotFound:                           # a deleted job's outputs are nobody's
            return False, None
        return run.labels.get(caller.OWNER_LABEL) == me, run

    def add_job(self, job_metadata: dict) -> str:
        return job_metadata["identifier"]          # Argo holds the job: nothing to store

    def update_job(self, job_id: str, update_dict: dict) -> bool:
        return True

    # ---- reads: every answer comes from Argo

    def _run(self, job_id: str) -> RunStatus:
        """The caller's run `job_id`. Someone else's run is a JobNotFoundError (404), like a missing one."""
        me = caller.owner()                        # before Argo: no caller, no lookup
        with job_lookup(job_id):
            run = self.runtime.status(job_id)
        if run.labels.get(caller.OWNER_LABEL) != me:   # an unlabelled run (older than owners) is nobody's
            raise JobNotFoundError(f"no job {job_id}")
        return run

    def get_job(self, job_id: str) -> dict:
        return job_dict(self._run(job_id), self.pause_days)

    def get_jobs(self, status: JobStatus | None = None, limit: int | None = None,
                 offset: int | None = None) -> dict:
        mine = {caller.OWNER_LABEL: caller.owner()}
        jobs = [job_dict(run, self.pause_days) for run in self.runtime.list(labels=mine)]   # newest first
        if status is not None:
            jobs = [job for job in jobs if job["status"] == status.value]
        start = offset or 0
        return {"jobs": jobs[start:start + limit] if limit else jobs[start:], "numberMatched": len(jobs)}

    def get_job_steps(self, job_id: str) -> dict:
        """{"jobID", "steps": {step: status}} for the caller's job, statuses as STEP_STATUS words, and, when
        outputs were reused, "cached": {"<step>/<output>": "id@version"}, and when it kept any, "kept":
        ["<step>/<output>", ...] (what publish_output may publish once it succeeds), and while it is paused at
        the storage quota, "paused": {"since", "until"} (null until the step at work finishes). Every step of
        the job's pipeline is listed when the pipeline is still offered; a reused step is cached, a step only
        reused steps read from skipped, and any other step the runner never started is pending while the job
        runs, and skipped once it has finished (a step before it failed)."""
        run = self._run(job_id)
        found = self.pipeline_legos(run.pipeline, run.labels.get("hydrowf/version", ""))
        planned = [step.name for step in found[0].steps] if found else []
        cached = {ref.partition("/")[0] for ref in run.cached}
        not_run = {**dict.fromkeys(run.skipped, "skipped"), **dict.fromkeys(cached, "cached")}
        never_ran = "skipped" if run.finished else "pending"
        steps = {name: STEP_STATUS.get(run.steps[name], "pending") if name in run.steps
                 else not_run.get(name, never_ran) for name in planned}        # in the pipeline's step order
        steps.update({name: STEP_STATUS.get(phase, "pending") for name, phase in run.steps.items()
                      if name not in steps})                      # planned unknown: the registry wasn't read
        steps.update({name: word for name, word in not_run.items() if name not in steps})
        paused = {"since": format_datetime(run.paused_since),
                  "until": format_datetime(stop_at(run, self.pause_days))} if run.suspended else None
        return {"jobID": job_id, "steps": steps, **({"cached": dict(run.cached)} if run.cached else {}),
                **({"kept": list(run.keep)} if run.keep else {}), **({"paused": paused} if paused else {})}

    def pauser(self) -> Pauser | None:
        """The storage quota's watcher (pause.py); None without a quota."""
        if self.usage is None or self.usage.quota is None:
            return None
        return Pauser(self.runtime, self.usage, self.pause_days)

    def resume_job(self, job_id: str) -> dict:
        """Resume the caller's job paused at the storage quota, at its next step. Unpublishable: 409 when it
        isn't paused (or this service has no quota: nothing it paused), 413 (with the usage) while the caller is
        still at the quota, read afresh, 503 when the bucket can't be listed. Argo can't say who suspended a job:
        with a quota, the owner may resume one an operator suspended too."""
        run = self._run(job_id)
        if not run.suspended or self.usage is None or self.usage.quota is None:
            raise Unpublishable(409, f"job {job_id} is {run.phase}, not paused at the storage quota")
        self.usage.forget(caller.owner())          # what they deleted since the last listing counts
        try:
            self.usage.room(caller.owner())
        except OverQuota as err:
            raise Unpublishable(413, {"error": f"{err} ({usage_text(err.usage)}): delete data to resume it",
                                      "usage": err.usage}) from err
        except BucketUnavailable as err:
            raise Unpublishable(503, "your storage can't be read right now") from err
        with job_lookup(job_id):                   # dismissed meanwhile: a 404
            try:
                self.runtime.resume(job_id)
            except InternalServerError as err:     # Argo refuses a run that has finished (stopped meanwhile)
                if not self.runtime.status(job_id).finished:
                    raise
                raise Unpublishable(409, f"job {job_id} has finished, not paused") from err
        return {"jobID": job_id, "status": JobStatus.running.value}

    def get_job_result(self, job_id: str) -> tuple[str, Any]:
        """A link per output (result_link); a directory output whose data lego is `driver: stac` with
        `item_from` also gets its STAC `item`, or an `item_error` saying why there is none. A reused output
        (hydrowf/cached-outputs) links the data lego reused, named in `data` (reused_result)."""
        run = self._run(job_id)
        if run.phase != "Succeeded":
            raise JobResultNotFoundError(f"job {job_id} is {run.phase}")
        outputs = self.runtime.outputs(job_id)
        data = self.output_data(run) if self.presigner and any(u.endswith("/") for u in outputs.values()) else {}
        results = {}
        for name, url in outputs.items():
            results[name] = result_link(url, self.presigner)
            if name in data and url.endswith("/"):
                results[name].update(self.item_for(run, name, url, data[name]))
        for name, ref in run.cached_outputs.items():
            results[name] = self.reused_result(run, name, ref)
        return MIMETYPE, results

    def reused_result(self, run: RunStatus, name: str, ref: str) -> dict:
        """Pipeline output `name` of `run`, reused from data lego `ref` (id@version): {"data": ref} and its
        location's link (result_link), with its STAC item as for an output the run wrote, but typed by the lego's
        own datatype. The lego is looked up among those the caller may use: one withdrawn since, or never theirs
        to use (the annotation names it; anyone who may edit workflows could change it), is an `error`."""
        lego_id, _, version = ref.rpartition("@")
        try:
            legos = self._legos()
            lego = self._reused_lego(legos, lego_id, version)
        except (RegistryError, NoData) as err:
            if isinstance(err, RegistryError):
                LOGGER.warning("results of %s: the registry can't be read: %s", run.name, err)
                return {"data": ref, "error": "the registry can't be read right now"}
            return {"data": ref, "error": "it was withdrawn, or isn't data you may use"}
        if lego.location is None or not clean_key(lego.location):
            return {"data": ref, "error": "it isn't kept in this service's bucket"}
        url = f"s3://{self.bucket}/{lego.location}"
        answer = {"data": ref, **result_link(url, self.presigner)}
        datatype = next((x for x in legos if isinstance(x, DatatypeLego) and (x.id, x.version) == lego.type.key()),
                        None)
        if (self.presigner is not None and url.endswith("/") and datatype is not None
                and isinstance(datatype.storage, StacStorage) and datatype.storage.item_from):
            answer.update(self.item_for(run, name, url, datatype))
        return answer

    def _reused_lego(self, legos: list[Lego], lego_id: str, version: str) -> DataLego:
        """Data lego `lego_id`@`version` among `legos` (the caller's view, up to `ttl` old), else as the registry
        holds it now: one published since the view was read, which a run reuses at once (execute reads the
        registry now too). NoData for one withdrawn (data_now leaves it out) or not the caller's to use."""
        try:
            return datalegos.find(legos, lego_id, version)
        except NoData:
            owner, token = caller.identity()
            if not token:
                raise
            return datalegos.find(usable_legos(self.registry.data_now(token), owner), lego_id, version)

    def publish_output(self, job_id: str, step: str, output: str, request: object) -> dict:
        """Publish the caller's kept step output `step`/`output` of job `job_id` as a data lego of theirs
        (hydrowf-core design user-data.md 4.2): the client names it (`request`: PUBLISH_FIELDS), and
        everything else comes from the run, never from the client: its type (what the step wrote,
        hydrowf/step-formats), its location (the output's own key), and produced_by (this job step, with its
        memo key, hydrowf/step-keys, when it has one). The
        registry gets it with the caller's token and this service's; the stored lego is returned, and of its
        refusals only those about the lego (PASSED_THROUGH) reach the client as said. JobNotFoundError for
        someone else's job; Unpublishable otherwise."""
        if self.publisher is None:
            raise Unpublishable(404, "this service publishes no kept outputs (no `publish` section)")
        if not isinstance(request, dict) or not set(request) <= PUBLISH_FIELDS:   # before any Argo call
            raise Unpublishable(400, f"the body is a JSON object of {', '.join(sorted(PUBLISH_FIELDS))}")
        run = self._run(job_id)                    # the caller's own job, or a 404
        ref = f"{step}/{output}"
        if run.keep is None or ref not in run.keep:
            raise Unpublishable(404, f"job {job_id} didn't keep {ref} (execute with \"keep\": [\"{ref}\"])")
        with job_lookup(job_id):                   # deleted since _run: a 404 too
            url = self.runtime.step_outputs(job_id).get(ref)
        if url is None:
            raise Unpublishable(404, f"step {step} of job {job_id} hasn't written {output}")
        bucket, key = split_s3_url(url)
        if bucket != self.bucket or not clean_key(key) or job_of_key(key, caller.owner()) != run.name:
            raise Unpublishable(404, f"{ref} lies outside job {job_id}'s own keys")
        if self.presigner is not None and not self._stored(key):
            raise Unpublishable(404, f"{ref} of job {job_id} was deleted")
        datatype = run.step_formats.get(ref, "")
        type_id, _, type_version = datatype.rpartition("@")
        memo_key = self._memo_key(run, step)      # a later run whose step has this key may reuse it
        lego = {**request, "kind": "data", "type": {"id": type_id, "version": type_version}, "location": key,
                "produced_by": {"job": run.name, "step": step, "output": output,
                                "pipeline": {"id": run.pipeline, "version": run.labels.get("hydrowf/version", "")},
                                **({"key": memo_key} if memo_key else {})}}
        try:
            LEGO.validate_python(lego)             # core's own checks first: a clear 422 before the registry
        except ValidationError as err:
            first = err.errors()[0]
            raise Unpublishable(422, f"{'.'.join(str(p) for p in first['loc']) or 'lego'}: {first['msg']}") from err
        if stac.needs_period(lego):                # public: its manifest's period, else the request's (none: 422)
            try:
                item_from = self._item_from(lego["type"])
            except RegistryError as err:
                raise Unpublishable(503, "the registry can't be read right now") from err
            lego = self._with_manifest_period(lego, key, item_from)
        return stored(self.publisher, lego, caller.identity()[1], f"publishing {ref} of job {job_id}")

    def _memo_key(self, run: RunStatus, step: str) -> str | None:
        """The memo key `run` recorded for `step` (hydrowf/step-keys), when the run's pipeline, as the registry
        offers it, runs a memoizable tool there; None otherwise. The annotation is the workflow's, which anyone
        who may edit workflows could change (as hydrowf/reads, docs/ogc.md): this keeps a key off a step that
        can't have one, not a forged key off one that can. Unpublishable (503) when the registry can't be read."""
        key = run.step_keys.get(step)
        if key and self.registry is not None:
            try:                                   # an unread registry is a 503, never a lego that lost its key
                self.registry.snapshot(*caller.identity())
            except RegistryError as err:
                raise Unpublishable(503, "the registry can't be read right now") from err
        found = self.pipeline_legos(run.pipeline, run.labels.get("hydrowf/version", "")) if key else None
        if found is None:
            return None
        pipeline, legos = found
        ref = next((s.tool.key() for s in pipeline.steps if s.name == step), None)
        tool = next((x for x in legos if isinstance(x, ToolLego) and (x.id, x.version) == ref), None)
        return key if tool is not None and tool.memoizable else None

    def _item_from(self, type_ref: object) -> str | None:
        """The manifest name (storage.item_from, a relative key) of the datatype `type_ref` ({id, version}) names,
        among the legos the caller may use; None when it has none, or isn't found (only `extent` can then say
        when). RegistryError when the registry can't be read."""
        if not isinstance(type_ref, dict) or self.registry is None:
            return None
        wanted = (type_ref.get("id"), type_ref.get("version"))
        for lego in self._legos():
            if isinstance(lego, DatatypeLego) and (lego.id, lego.version) == wanted:
                item_from = lego.storage.item_from if isinstance(lego.storage, StacStorage) else None
                try:
                    return stac.relative_key(item_from) if item_from else None
                except ValueError:
                    return None
        return None

    def _with_manifest_period(self, lego: dict, key: str, item_from: str | None) -> dict:
        """`lego` with the period of the manifest under output `key` (stac.with_period). 422 when there is none,
        or it can't be read here (no `downloads`); 503 when the bucket can't be read."""
        manifest = None
        if item_from is not None and self.presigner is not None:
            try:
                manifest = stac.read_manifest(self.presigner.lister, self.bucket, f"{key.rstrip('/')}/{item_from}")
            except stac.NotAManifest as err:
                raise Unpublishable(422, str(err)) from err
            except S3_ERRORS as err:
                LOGGER.warning("publishing %s: reading its manifest: %s", key, err)
                raise Unpublishable(503, "the bucket can't be read right now") from err
        try:
            return stac.with_period(lego, manifest)
        except ValueError as err:
            raise Unpublishable(422, str(err)) from err

    def _stored(self, key: str) -> bool:
        """Whether output `key` is still in the bucket (its object, or keys under it): not deleted with
        delete_output. A directory output's key ends in "/" (archive: none, as Argo records it): only the keys
        under it count. Unpublishable (503) when the bucket can't say."""
        try:
            return ((not key.endswith("/") and self.presigner.exists(f"s3://{self.bucket}/{key}"))
                    or bool(self.presigner.list(f"s3://{self.bucket}/{key}", limit=1)[0]))   # list adds one "/"
        except S3_ERRORS as err:
            LOGGER.warning("publishing %s: the bucket can't be read: %s", key, err)
            raise Unpublishable(503, "the bucket can't be read right now") from err

    # ---- deleting data (deletes.py): the registry and the bucket now, never a cached view

    def _deleter(self) -> Eraser:
        if self.eraser is None or self.registry is None:
            raise Undeletable(404, "this service deletes no data (it needs `registry`, `uploads` and `downloads`)")
        return self.eraser

    def delete_data(self, lego_id: str, version: str) -> dict:
        """Withdraw the caller's data lego `lego_id`@`version` in the registry, then delete its bytes (deletes.py):
        {id, version, deleted (keys), kept_for (other live legos of theirs on a kept output's bytes, which stay)}.
        Undeletable otherwise; RegistryError when their legos can't be read."""
        eraser, (me, token) = self._deleter(), caller.identity()
        try:
            TypeAdapter(LegoId).validate_python(lego_id)
            TypeAdapter(SemVer).validate_python(version)
        except ValidationError as err:
            raise Undeletable(404, f"no data {lego_id}@{version}") from err
        body = eraser.stored(lego_id, version, token or "")
        if body.get("kind") != "data":
            raise Undeletable(422, f"{lego_id}@{version} is a {body.get('kind')} lego: only data is deleted")
        try:
            lego = DataLego.model_validate(body)
        except ValidationError as err:     # stored by another core: its location can't be trusted to delete
            LOGGER.warning("deleting %s@%s: the registry's body isn't a data lego here: %s", lego_id, version, err)
            raise Undeletable(502, "the registry's answer can't be used") from err
        # Before the withdraw, so a refusal changes nothing. The location is checked against the body's id and
        # version only (core's _check_location): another lego's body would name another lego's bytes.
        if (lego.id, lego.version) != (lego_id, version):
            LOGGER.error("deleting %s@%s: the registry answered %s@%s", lego_id, version, lego.id, lego.version)
            raise Undeletable(502, "the registry's answer can't be used")
        location = lego.location
        if location is not None and not self._may_erase(location):
            LOGGER.error("deleting %s@%s: %s isn't %s's to delete", lego_id, version, location, me)
            raise Undeletable(502, "its bytes can't be deleted by you")
        parts = (location or "").split("/")
        if parts[0] == "users" and parts[2:3] == ["runs"] and JOB_NAME.fullmatch(parts[3]):
            self._finished(parts[3])       # a kept output (produced_by or not): never under a running job
        eraser.withdraw(lego_id, version, token or "")
        answer = {"id": lego_id, "version": version, "deleted": 0, "kept_for": []}
        if location is None:               # a URL or Iceberg tables: no bytes of ours
            return answer
        prefix = erased(location)
        if prefix == location:             # a kept output: another live lego of theirs may name it
            answer["kept_for"] = self._live_on(location)
        if not answer["kept_for"]:
            try:
                answer["deleted"] = eraser.erase(prefix)
            finally:
                self._forget_usage()
        return answer

    def _forget_usage(self) -> None:
        if self.usage is not None:
            self.usage.forget(caller.owner())

    def _finished(self, job: str) -> None:
        """Undeletable (409) while the caller's job `job` runs: a later step may still read its outputs. A job
        gone (dismissed) or someone else's has nothing running of the caller's."""
        try:
            run = self.runtime.status(job)
        except NotFound:
            return
        if run.labels.get(caller.OWNER_LABEL) == caller.owner() and not run.finished:
            raise Undeletable(409, f"job {job} is {run.phase}: delete its outputs once it has finished")

    def _live_on(self, key: str) -> list[str]:
        """The caller's live data legos (id@version) whose location shares a key with `key`, as the registry
        holds them now (own_now: only theirs can be under their users/<sub>/runs/). RegistryError, never []
        when it can't be read."""
        me, token = caller.identity()
        return sorted(f"{b.get('id')}@{b.get('version')}" for b in self.registry.own_now(me or "", token or "")
                      if isinstance(b.get("location"), str) and overlaps(b["location"], key))

    @staticmethod
    def _may_erase(location: str) -> bool:
        """Whether the caller's bytes are at `location`: under their own users/<sub>/, or platform data for a
        tool author. The registry decides who withdraws; this only keeps a wrong answer from deleting."""
        parts = location.split("/")
        if parts[0] == "users":
            return len(parts) > 2 and parts[1] == caller.owner()
        return parts[0] == "platform" and TOOL_AUTHORS in caller.groups()

    def delete_output(self, job_id: str, step: str, output: str) -> dict:
        """Delete the caller's kept output `step`/`output` of their finished job `job_id`, never published:
        {job, output, deleted (keys)}. JobNotFoundError for someone else's job; Undeletable otherwise (409 while
        the job runs, or when a live data lego of theirs covers it); RegistryError when their legos can't be read."""
        eraser = self._deleter()
        run = self._run(job_id)                    # the caller's own job, or a 404
        ref = f"{step}/{output}"
        if run.keep is None or ref not in run.keep:
            raise Undeletable(404, f"job {job_id} didn't keep {ref}")
        self._finished(job_id)                     # a later step may still read it
        with job_lookup(job_id):
            url = self.runtime.step_outputs(job_id).get(ref)
        if url is None:
            raise Undeletable(404, f"step {step} of job {job_id} hasn't written {output}")
        bucket, key = split_s3_url(url)
        if bucket != self.bucket or not clean_key(key) or job_of_key(key, caller.owner()) != run.name:
            raise Undeletable(404, f"{ref} lies outside job {job_id}'s own keys")
        if not key.startswith("users/"):           # <job>/<pod>/<output>, from before users/: the writer can't
            raise Undeletable(404, f"{ref} of job {job_id} is stored where this service can't delete it")
        live = self._live_on(key)
        if live:
            raise Undeletable(409, f"{ref} is published as {', '.join(live)}: delete that with "
                                   "DELETE /data/{id}/{version}")
        try:
            return {"job": job_id, "output": ref, "deleted": eraser.erase(key)}
        finally:
            self._forget_usage()

    # ---- data legos (data.py): what the registry snapshot shows this caller

    def _legos(self) -> list[Lego]:
        """The legos the caller may use (public, and their own with a token). NoData without a registry;
        RegistryError when it can't be read."""
        if self.registry is None:
            raise NoData("this service reads no registry: it has no data legos")
        return self.registry.snapshot(*caller.identity()).legos

    def list_datatypes(self) -> list[dict]:
        return datalegos.datatypes(self._legos())

    def list_data(self, base: str, type_id: str | None = None, mine: bool = False) -> list[dict]:
        """The data legos the caller may use, of datatype `type_id`, only their own with `mine` (NeedsToken
        without a token)."""
        me = caller.identity()[0]
        if mine and me is None:
            raise NeedsToken("owner=me needs a bearer token")
        return datalegos.data(self._legos(), base, type_id, me if mine else None)

    def get_data(self, lego_id: str, version: str, base: str) -> dict:
        """One data lego as published, with its links and, when it is kept here and downloads are on, its
        files (each linked through /data/.../files/{path}). NoData for one the caller may not use."""
        lego = datalegos.find(self._legos(), lego_id, version)
        answer = {**lego.model_dump(mode="json", exclude_none=True), **datalegos.summary(lego, base)}
        if lego.location is not None and self.presigner is not None:
            try:
                answer["files"], answer["truncated"] = self._files().listing(lego, base)
            except BucketUnavailable as err:        # the lego is the registry's: it answers without its files
                LOGGER.warning("data %s@%s: its files can't be listed: %s", lego_id, version, err)
                answer["files"], answer["truncated"] = None, None
        return answer

    def _files(self) -> datalegos.Files:
        if self.presigner is None:
            raise NoData("this service hands out no download links (no `downloads` section)")
        return datalegos.Files(self.bucket, self.presigner, self.shapes)

    def data_file_url(self, lego_id: str, version: str, path: str) -> str:
        """A presigned GET for file `path` of a data lego the caller may use. NoData otherwise, or without
        downloads."""
        lego = datalegos.hosted(datalegos.find(self._legos(), lego_id, version))
        return self._files().url(lego, path)

    def data_credentials(self, lego_id: str, version: str) -> dict:
        """Read keys for a data lego's location (credentials.py), for a caller with a token who may use it.
        NoData for one they may not, kept elsewhere, or without `downloads` (whether its location is one object
        or a folder can't be told); CredentialsUnavailable without keys to give."""
        caller.owner()                              # a token: keys are never handed out anonymously
        lego = datalegos.hosted(datalegos.find(self._legos(), lego_id, version))
        if self.vendor is None:
            raise CredentialsUnavailable("this service hands out no read keys (no `credentials` section)")
        key = self._files().folder(lego) or lego.location or ""
        if not clean_key(key):
            raise NoData(f"{lego_id}@{version}'s location can't be scoped")
        try:
            issued = self.vendor.issue(self.bucket, [key], session=f"data-{lego_id}")
        except ValueError as err:
            raise CredentialsUnavailable(str(err)) from err
        endpoint = self.vendor.endpoint or (self.presigner.endpoint if self.presigner else None)
        return {**issued, "endpoint": endpoint, "region": self.vendor.region, "bucket": self.bucket,
                "prefixes": [key]}

    # ---- the STAC catalog (catalog.py): Items of the data legos the caller may use

    def stac_catalog(self, base: str) -> tuple[list[dict], list[dict]]:
        """(every Item the caller may see, in paging order; their Collections). One lego whose Item can't be
        built (a time UTC can't say) is logged and left out, never the catalog. NoData without a registry;
        RegistryError when it can't be read."""
        legos = self._legos()
        datatypes = [lego for lego in legos if isinstance(lego, DatatypeLego)]
        by_key = {(d.id, d.version): d for d in datatypes}
        items = []
        for lego in legos:
            if not isinstance(lego, DataLego) or lego.tables is not None:
                continue
            try:
                found = catalog.item(lego, self._contents(lego, by_key.get(lego.type.key())), base, self.bucket)
            except (ValueError, OverflowError) as err:
                if (lego.id, lego.version) not in self._left_out:     # once, not on every request
                    self._left_out.add((lego.id, lego.version))
                    LOGGER.warning("catalog: %s@%s is left out: %s", lego.id, lego.version, err)
                continue
            if found is not None:
                items.append(found)
        items = catalog.ordered(items)
        return items, catalog.collections(items, datatypes, base)

    def _contents(self, lego: DataLego, datatype: DatatypeLego | None) -> catalog.Contents:
        """What a hosted lego holds (catalog.Contents): its manifest (the datatype's item_from) or files, from
        the bucket once per version (a version never changes). Only answers the bucket confirmed are kept; when
        it can't be read, NOTHING (the Item then says what its extent says), and the bucket is left alone for
        BUCKET_BACKOFF seconds, so an outage doesn't make every request wait on every lego."""
        if lego.location is None or self.presigner is None:
            return catalog.NOTHING
        key = (lego.id, lego.version, lego.location)
        if (known := self.contents.get(key)) is not None:
            return known
        now = time.monotonic()
        if now < self._bucket_down_until or now < self._lego_down_until.get(key, 0):
            return catalog.NOTHING
        try:
            folder = self._files().folder(lego)
            if folder is None:
                if self.shapes.get((lego.id, lego.version)) is None:   # neither object nor folder yet: landing
                    self._back_off(key)
                    return catalog.NOTHING
                found = catalog.Contents(single=lego.location.rsplit("/", 1)[-1])
            else:
                found = self._folder_contents(lego, folder, datatype)
        except (BucketUnavailable, *S3_ERRORS) as err:
            cause = err.__cause__ if isinstance(err, BucketUnavailable) else err
            status = cause.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) \
                if isinstance(cause, ClientError) else 0
            if isinstance(cause, ClientError) and status < 500:     # this lego's keys: only it waits
                LOGGER.info("catalog: %s@%s can't be read: %s", lego.id, lego.version, err)
                self._back_off(key)
            else:                                                 # the bucket: every lego waits
                LOGGER.warning("catalog: the bucket can't be read (no bucket reads for %d s): %s",
                               BUCKET_BACKOFF, err)
                self._bucket_down_until = now + BUCKET_BACKOFF
            return catalog.NOTHING
        self.contents.put(key, found)
        return found

    def _back_off(self, key: tuple[str, str, str]) -> None:
        """Leave one lego's keys alone for BUCKET_BACKOFF seconds (bounded: the oldest are forgotten)."""
        self._lego_down_until[key] = time.monotonic() + BUCKET_BACKOFF
        while len(self._lego_down_until) > catalog.MAX_CONTENTS:
            self._lego_down_until.pop(next(iter(self._lego_down_until)))

    def _folder_contents(self, lego: DataLego, folder: str, datatype: DatatypeLego | None) -> catalog.Contents:
        item_from = datatype.storage.item_from if datatype and isinstance(datatype.storage, StacStorage) else None
        try:
            item_from = stac.relative_key(item_from) if item_from else None
        except ValueError:
            item_from = None
        if item_from is not None:
            try:
                manifest = stac.read_manifest(self.presigner.lister, self.bucket, folder + item_from)
            except stac.NotAManifest as err:
                LOGGER.info("catalog: %s@%s: %s", lego.id, lego.version, err)
                manifest = None
            if manifest is not None:
                return catalog.from_manifest(manifest, item_from, folder)
        listed, truncated = self.presigner.list(f"s3://{self.bucket}/{folder}", limit=catalog.MAX_ITEM_FILES)
        return catalog.Contents(files=tuple(path for path, _ in listed), truncated=truncated, folder=folder)

    # ---- uploads (uploads.py): the caller's own space, nothing from Argo

    def start_upload(self) -> dict:
        """A new upload of the caller's and keys that may write only it. NoUploads without an `uploads`
        section; Unpublishable (403) for a caller whose sub isn't a UUID; IssuerUnavailable when STS can't be
        reached or refuses."""
        if self.uploads is None:
            raise NoUploads("this service takes no uploads (no `uploads` section)")
        Uploads.check_owner(caller.owner())        # cheap refusals first: a 403 needs no listing
        self._room(caller.owner())
        return self.uploads.start(caller.owner())

    def _room(self, owner: str, over: bool = False) -> None:
        """Unpublishable 413 (with the usage) when `owner` is at their quota (`over`: past it), 503 when their
        usage can't be read. Nothing without a quota."""
        if self.usage is None:
            return
        try:
            self.usage.room(owner, over=over)
        except OverQuota as err:
            raise Unpublishable(413, {"error": str(err), "usage": err.usage}) from err
        except BucketUnavailable as err:
            LOGGER.warning("the usage of %s can't be read: %s", owner, err)
            raise Unpublishable(503, "your storage use can't be read right now") from err

    def get_usage(self) -> dict:
        """The caller's usage by part, in bytes, and their quota (quota.py). NoData without `downloads`;
        BucketUnavailable when the bucket can't be listed."""
        if self.usage is None:
            raise NoData("this service reads no usage (no `downloads` section)")
        return self.usage.of(caller.owner())

    def publish_upload(self, upload_id: str, request: object) -> dict:
        """The caller's upload `upload_id` published as the data lego `request` names (Uploads.publish)."""
        if self.uploads is None:
            raise NoUploads("this service takes no uploads (no `uploads` section)")
        Uploads.check_owner(caller.owner())
        if not (isinstance(request, dict) and request.get("for") == "platform"):   # platform/ has no quota
            self._forget_usage()                   # written since any kept listing: count it now
            self._room(caller.owner(), over=True)  # the upload is counted already: publishing moves it
        item_from = None
        if isinstance(request, dict) and stac.needs_period(request):    # public, no period: its manifest's
            try:
                item_from = self._item_from(request.get("type"))
            except RegistryError as err:
                raise Unpublishable(503, "the registry can't be read right now") from err
        try:
            return self.uploads.publish(caller.owner(), caller.groups(), caller.identity()[1], upload_id, request,
                                        item_from)
        finally:
            self._forget_usage()

    def get_job_credentials(self, job_id: str) -> dict:
        """Read keys for the caller's succeeded job's outputs (credentials.py): short-lived, read-only, and
        scoped to the output keys Argo recorded, never to anything the caller names. JobNotFoundError for
        someone else's job, JobResultNotFoundError before it succeeds; CredentialsUnavailable when the
        service offers none, or for a job whose outputs can't be scoped."""
        if self.vendor is None:
            raise CredentialsUnavailable("this service hands out no read keys (no `credentials` section)")
        run = self._run(job_id)
        if run.phase != "Succeeded":
            raise JobResultNotFoundError(f"job {job_id} is {run.phase}")
        keys = [self._own_key(run, url) for url in self.runtime.outputs(job_id).values()]
        if not keys and run.cached_outputs:
            raise CredentialsUnavailable(f"job {job_id}'s outputs were reused: read keys for each come with its data "
                                         "(GET /ogc/data/{ns}/{name}/{version}/credentials)")
        if not keys:
            raise CredentialsUnavailable(f"job {job_id} has no outputs to read")
        try:
            issued = self.vendor.issue(self.bucket, keys, session=f"job-{job_id}")
        except ValueError as err:
            raise CredentialsUnavailable(str(err)) from err
        endpoint = self.vendor.endpoint or (self.presigner.endpoint if self.presigner else None)
        return {**issued, "endpoint": endpoint, "region": self.vendor.region, "bucket": self.bucket,
                "prefixes": keys}

    def _own_key(self, run: RunStatus, url: str) -> str:
        """The key of one of `run`'s outputs, if it lies where this job's outputs are written: in our bucket,
        a plain key under users/<its owner>/runs/<job>/<step>/<output> (or <job>/<pod>/<output> for a job
        from before that layout). Argo records output keys from the pods' reports, which a tool or anyone who
        may edit workflows could forge; read keys must never cover another job's or user's data."""
        try:
            bucket, key = split_s3_url(url)
        except ValueError as err:
            raise CredentialsUnavailable(f"job {run.name}: an output isn't an s3:// URL") from err
        owner = run.labels.get(caller.OWNER_LABEL, "")
        if bucket != self.bucket or not clean_key(key) or job_of_key(key, owner) != run.name:
            raise CredentialsUnavailable(f"job {run.name}: an output lies outside the job's own keys")
        return key

    def pipeline_legos(self, pipeline_id: str, version: str) -> tuple[Pipeline, list[Lego]] | None:
        """The pipeline a run was rendered from (its hydrowf/pipeline and hydrowf/version labels) and the
        legos it was checked with; None when it is no longer offered."""
        if self.registry:
            try:
                snapshot = self.registry.snapshot(*caller.identity())
            except RegistryError as err:            # never read yet: results still answer, without Items
                LOGGER.warning("no registry for %s@%s: %s", pipeline_id, version, err)
                return None
            pipeline = snapshot.processes.get(f"{ogc_id(pipeline_id)}@{version}")
            return (pipeline, snapshot.legos) if pipeline else None
        for process_id, conf in self.processes.items():   # the config's resources: build only the match
            ref = (conf.get("processor") or {}).get("pipeline") or {}
            if (ref.get("id"), str(ref.get("version"))) != (pipeline_id, version):
                continue
            try:
                p = self.get_processor(process_id)
            except (OSError, yaml.YAMLError, RegistryError, ValidationError) as err:   # a broken registry file
                LOGGER.warning("process %s: %s", process_id, err)
                return None
            return (p.pipeline, p.legos) if isinstance(p, PipelineProcessor) else None
        return None

    def output_data(self, run: RunStatus) -> dict[str, DatatypeLego]:
        """Pipeline output name -> its datatype, for the outputs whose datatype has STAC storage with
        `item_from`. The datatype is the one the run recorded (hydrowf/formats: id@version), so a newer
        version published since doesn't change an old job's Item. Runs from before formats, and recorded
        versions no longer offered, fall back to the pipeline's format at the datatype's latest version."""
        found = self.pipeline_legos(run.pipeline, run.labels.get("hydrowf/version", ""))
        if found is None:
            return {}
        pipeline, legos = found
        by_key = {(x.id, x.version): x for x in legos if isinstance(x, DatatypeLego)}
        latest = latest_datatypes(legos)
        written = {**output_formats(pipeline, legos), **run.formats}   # what the run recorded wins
        data = {}
        for name, ref in written.items():
            data_id, _, version = ref.partition("@")
            lego = by_key.get((data_id, version)) or latest.get(data_id)
            if lego and isinstance(lego.storage, StacStorage) and lego.storage.item_from:
                data[name] = lego
        return data

    def item_for(self, run: RunStatus, name: str, url: str, lego: DatatypeLego) -> dict:
        """{"item": <STAC Item>} for the directory output `url`, or {"item_error": <why not>}."""
        manifest_path = lego.storage.item_from
        try:
            stac.relative_key(manifest_path)
        except ValueError:
            return {"item_error": f"{lego.id}@{lego.version}: item_from {manifest_path!r} is not a path"}
        try:
            raw = self.presigner.read(url + manifest_path, stac.MAX_MANIFEST)
        except ClientError as err:
            code = err.response.get("Error", {}).get("Code")
            if code in ("NoSuchKey", "404"):
                return {"item_error": f"the output has no {manifest_path}"}
            if code == "InvalidRange":             # bytes=0-N of an empty object
                return {"item_error": f"{manifest_path} is not a manifest: it is empty"}
            LOGGER.warning("reading %s%s: %s", url, manifest_path, err)
            return {"item_error": f"{manifest_path} can't be read right now"}
        except BotoCoreError as err:
            LOGGER.warning("reading %s%s: %s", url, manifest_path, err)
            return {"item_error": f"{manifest_path} can't be read right now"}
        except TooLarge:
            return {"item_error": f"{manifest_path} is over {stac.MAX_MANIFEST} bytes"}
        try:
            manifest = stac.Manifest.model_validate_json(raw)
            return {"item": stac.item(job_id=run.name, output=name, s3_url=url, data=f"{lego.id}@{lego.version}",
                                      manifest=manifest, manifest_path=manifest_path,
                                      finished_at=run.finished_at, presigner=self.presigner)}
        except ValidationError as err:
            first = err.errors()[0]
            where = ".".join(str(part) for part in first["loc"]) or "manifest"
            return {"item_error": f"{manifest_path} is not a manifest: {where}: {first['msg']}"}
        except ValueError as err:
            return {"item_error": str(err)}

    def delete_job(self, job_id: str) -> bool:
        self._run(job_id)                          # only the caller's own
        with job_lookup(job_id):
            self.runtime.delete(job_id)            # its outputs go too (render's artifactGC)
        self._forget_usage()                       # freed once GC has run: the next check lists again
        return True
