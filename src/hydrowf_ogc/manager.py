"""ArgoManager: pygeoapi jobs are Argo Workflows.

The manager keeps no job state. Executing a process renders the pipeline and submits it,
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
          running_jobs: 5                          # a caller's jobs running at once, drafts too (default 5)
          registry: {url: http://hydrowf-registry:8000, ttl: 60}   # processes from the registry: see registry.py
          credentials: {role_arn: arn:aws:iam::0:role/reader}     # read keys for a job's outputs: see credentials.py
        output_dir: /tmp                           # required by pygeoapi's schema; unused

With `registry` (or HYDROWF_REGISTRY_URL), the processes are the registry's pipelines, each version
as `<ns>:<name>@<version>` and the latest as `<ns>:<name>` (an entry id's `/` as `:`: core's ogc_id); the
config's process resources are then not used. Without it, each resource's key should be its pipeline's
`<ns>:<name>` (or `…@<version>`), so a job's process id (from its labels) names it; a key that doesn't is
logged at startup. A caller
sees and runs the public ones and their own (the registry read with their token: registry.py; over an
http:// registry URL, that token crosses the cluster network unencrypted).

The Argo token comes from HYDROWF_ARGO_TOKEN, never from the config file.

Memoization (hydrowf-core design user-data.md 8): every run records its steps' memo keys (core's step_keys), and
an s3:// input counts by the produced_by of the live data source that holds it. With a registry, and unless the
execute body says `"memo": false`, a memoizable step whose key a live data source the caller may use was written
under (their own first, then public) is reused, not run: render leaves it out, and the job's steps say `cached`.

Draft runs (hydrowf-studio design draft-runs.md): a pipeline the caller sends, never published, checked here as
the registry's pipelines are (draft_processor) and run as process <ns>:<name>@draft for that one request
(caller.drafting). Its job records the body it ran (core's render(draft=True)); its steps and outputs are read
from that body, never from a registry lookup. Publishing a draft run's output names a published pipeline that runs
what it ran (_made_by): produced_by always names a permanent pipeline version.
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

from hydrowf_core.adapters.argo import (FILE_TYPES, MAX_DRAFT_BODY, MAX_KEEP_DAYS, BadInputs, HeldBy, InputKey,
                                        Reader, UnsupportedForArgo, draft_body, latest_datatypes, output_formats,
                                        render, step_keys)
from hydrowf_core.adapters.ogc import UnsupportedForOgc
from hydrowf_core.adapters.argo_runtime import ArgoRuntime, RunStatus
from hydrowf_core.config_text import ConfigTextError, load_config_text
from hydrowf_core.models import Pipeline, run_hash
from hydrowf_core.models.entries import (CONFIG_REF, MAX_CONFIG_BYTES, DataInput, DataSource, DataType, Entry, EntryId,
                                         EntryRef, Link, Parameter, PLATFORM_PREFIX, SemVer, StacStorage, Tool,
                                         Visibility, chosen_format, ogc_id)
from hydrowf_core.registry.validate import check_pipeline
from hydrowf_ogc import caller, catalog, stac
from hydrowf_ogc.credentials import Vendor, policy_fits, vendor_from
from hydrowf_ogc.deletes import Eraser, Undeletable, erased, overlaps
from hydrowf_ogc.downloads import Presigner, TooLarge, clean_key, presigner_from, split_s3_url
from hydrowf_ogc.kube import Kube, KubeError, kube_from_env
from hydrowf_ogc.processor import PipelineProcessor
from hydrowf_ogc.publish import Publisher, Unpublishable, publisher_from, stored
from hydrowf_ogc.pause import CHECK_SECONDS, PAUSE_DAYS, Pauser, stop_at
from hydrowf_ogc.quota import GB, OverQuota, Usage, pause_settings, quota_bytes
from hydrowf_ogc.registry import ENTRY, RegistryError, RegistryProcesses, RemoteRegistry, usable_entries, version_key
from hydrowf_ogc.uploads import TOOL_AUTHORS, NoUploads, Uploads, uploads_from
from hydrowf_ogc import data as datasources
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


class TooManyJobs(ProcessorExecuteError):
    """The caller has `running_jobs` jobs running already (drafts and published pipelines alike): a 429."""
    http_status_code = 429
    ogc_exception_code = "TooManyJobs"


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


class LogsUnavailable(Exception):
    """A step's log can't be read right now (the API server unreachable or refusing, or not set up): a 503."""


LOG_LINES, MAX_LOG_LINES, LOG_BYTES = 200, 1000, 256 * 1024     # a step log's tail: default, most, bytes
# Argo's emissary writes its own lines into the step container's log, all in one logfmt shape: not the tool's
ARGO_LINE = re.compile(r"^time=\S+ level=\w+ msg=.* argo=true(?: |$)")
ARGO_SLACK = 20                       # lines asked beyond the tail, for the emissary's dropped from it
LOG_TRIES = 4                         # asks for fewer lines when the newest don't fit in LOG_BYTES


# all a client may set; `pipeline` only for a draft run's output (_made_by), and never part of the entry itself
PUBLISH_FIELDS = {"id", "version", "title", "description", "visibility", "extent", "tags", "pipeline"}
SAVE_FIELDS = {"id", "version", "title", "description", "visibility", "schema", "tags", "pipeline"}   # as a config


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
        # example:simulation (a run from before namespaces: its name); a draft run's example:simulation@draft
        "process_id": ogc_id(run.pipeline) + ("@draft" if run.draft_hash else ""),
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


RUNNING_JOBS = 5


def running_jobs(value: object) -> int:
    """The config's running_jobs: how many jobs one caller may have running at once (RUNNING_JOBS without it).
    ValueError for anything but a whole number from 1."""
    if value is None:
        return RUNNING_JOBS
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"running_jobs: {value!r} is not a whole number of jobs, 1 or more")
    return value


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
    runner = "argo"                  # what runs this instance's jobs: the landing page says so (a tool's runs_on)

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
        self.running_jobs = running_jobs(argo.get("running_jobs"))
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
        self._kube: Kube | None = manager_def.get("kube")      # tests pass a fake; else built when a log is read
        self.reader: Reader | None = manager_def.get("reader") or reader_from(
            (argo.get("credentials") or {}).get("steps"), self.bucket, self.vendor)
        self.publisher: Publisher | None = manager_def.get("publisher") or publisher_from(
            argo.get("publish"), self.registry.url if self.registry else None)
        self.shapes = Shapes()                     # data.py: each data source's file-or-folder answer, once
        self.contents = catalog.ContentsCache()    # catalog.py: what each hosted version holds, kept
        self._bucket_down_until = 0.0              # catalog.py: no bucket reads until then (it just failed)
        self._entry_down_until: dict[tuple[str, str, str], float] = {}   # one entry's keys: none until then
        self._left_out: set[tuple[str, str]] = set()   # entries whose Item can't be built, logged once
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
        draft = caller.draft()                     # this request's draft run (draft_processor checked it)
        if draft is not None and process_id == draft.metadata["id"]:
            return draft
        if not self.registry:
            return super().get_processor(process_id)
        snapshot = self.registry.snapshot(*caller.identity())
        if process_id not in snapshot.processes:
            raise UnknownProcessError("Invalid process identifier")
        return PipelineProcessor.from_entries(process_id, snapshot.processes[process_id], snapshot.entries)

    # ---- execute: render and submit, nothing stored here

    def _execute_handler_async(self, p: BaseProcessor, job_id: str, data_dict: dict,
                               requested_outputs: dict | None = None, *args, **kwargs):
        if not isinstance(p, PipelineProcessor):
            raise ProcessorExecuteError(user_msg=f"{p!r} is not a PipelineProcessor")
        self._room_to_run()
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
            memo_keys, hits, entries = self._reuse(p, data_dict, live)
            workflow = render(p.pipeline, entries, data_dict, self.entrypoints.get, name=job_id, reader=self.reader,
                              labels={caller.OWNER_LABEL: caller.owner()}, keep_days=self.keep_days,
                              owner=caller.owner(), keep=caller.keep(),     # outputs under users/<owner>/runs/
                              memo_keys=memo_keys, hits=hits, draft=p.draft)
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

    def _room_to_run(self) -> None:
        """TooManyJobs when the caller has running_jobs jobs that haven't finished (a paused one counts: it holds
        its place until resumed, stopped or dismissed)."""
        mine = {caller.OWNER_LABEL: caller.owner()}
        # shortcut: check, then submit: parallel executions may pass the limit (as the quota's check), and every
        # finished job is listed too; take a per-owner lock, and select unfinished runs, if either matters
        running = sum(not run.finished for run in self.runtime.list(labels=mine))
        if running >= self.running_jobs:
            raise TooManyJobs(user_msg=f"you have {running} jobs running, the most at once: wait for one to finish, "
                              "or dismiss one, to run another")

    def draft_processor(self, pipeline: object) -> PipelineProcessor:
        """The caller's draft run of `pipeline` (a pipeline's JSON, never published), checked as a registry
        pipeline is before it is offered: core's Pipeline model, and check_pipeline on the caller's own snapshot
        (public entries and theirs: someone else's private tool or a withdrawn one is "not a registered tool").
        The pipeline is the caller's, owner-only, whatever the body says. Unpublishable: 404 without a registry,
        503 when it can't be read, 422 for a pipeline that isn't one, can't be offered, or is over MAX_DRAFT_BODY."""
        if self.registry is None:
            raise Unpublishable(404, "draft runs need the registry")
        if not isinstance(pipeline, dict):
            raise Unpublishable(422, "pipeline: a pipeline's JSON object")
        mine = {**pipeline, "owner": caller.owner(), "visibility": Visibility.OWNER.value}
        try:
            draft = Pipeline.model_validate(mine)
        except ValidationError as err:
            first = err.errors()[0]
            where = ".".join(str(p) for p in first["loc"])
            raise Unpublishable(422, f"pipeline{'.' + where if where else ''}: {first['msg']}") from err
        if len(draft_body(draft).encode()) > MAX_DRAFT_BODY:
            raise Unpublishable(422, f"the pipeline is over {MAX_DRAFT_BODY // 1024} KiB: publish it to run it")
        try:
            snapshot = self.registry.snapshot(*caller.identity())
        except RegistryError as err:
            raise Unpublishable(503, "the registry can't be read right now") from err
        problems = check_pipeline(draft, {(x.id, x.version): x for x in snapshot.entries})
        if problems:
            raise Unpublishable(422, {"error": "the pipeline can't run", "problems": problems})
        try:
            return PipelineProcessor.from_entries(f"{ogc_id(draft.id)}@draft", draft, snapshot.entries, draft=True)
        except UnsupportedForOgc as err:
            raise Unpublishable(422, str(err)) from err

    @staticmethod
    def _named_data(pipeline: Pipeline) -> list[tuple[str, str]]:
        """(id, version) of every data source a step names ({data: ...})."""
        return sorted({(source.data.id, source.data.version) for step in pipeline.steps
                       for source in step.inputs.values() if isinstance(source, DataInput)})

    def _reads_data(self, p: PipelineProcessor) -> bool:
        """Whether this execution reads the registry's data now: for the data its steps name, or for a memoizable
        tool among its steps (its key counts an s3:// input by the data holding it, `memo` or not; reuse needs it)."""
        if self.registry is None:
            return False
        tools = {(x.id, x.version): x for x in p.entries if isinstance(x, Tool)}
        memoizable = any(getattr(tools.get(step.tool.key()), "memoizable", False) for step in p.pipeline.steps)
        return bool(self._named_data(p.pipeline)) or memoizable

    def _data_now(self) -> list[dict] | None:
        """The data sources the caller may use as the registry holds them now (data_now, withdrawn ones left out);
        None, logged, when it can't be read."""
        try:
            return self.registry.data_now(caller.identity()[1] or "")
        except RegistryError as err:
            LOGGER.warning("execute: the registry can't be read: %s", err)
            return None

    def _check_data_sources(self, pipeline: Pipeline, live: list[dict] | None) -> None:
        """WithdrawnData when a step's {data: {id, version}} isn't among the data sources the caller may use as
        the registry holds them now (`live`, _data_now): its owner withdrew it (its bytes are gone), which the
        snapshot, up to `ttl` old, may not show yet. RegistryUnavailable when the registry couldn't be read."""
        named = self._named_data(pipeline)
        if not named or self.registry is None:
            return
        if live is None:
            raise RegistryUnavailable(user_msg="the registry can't be read right now")
        found = {(b.get("id"), b.get("version")) for b in live}
        gone = [f"{entry_id}@{version}" for entry_id, version in named if (entry_id, version) not in found]
        if gone:
            raise WithdrawnData(user_msg=f"data {', '.join(gone)} was withdrawn by its owner")

    # ---- memoization (hydrowf-core design user-data.md 8): keys for every run, reuse when asked

    def _reuse(self, p: PipelineProcessor, inputs: dict, live: list[dict] | None
               ) -> tuple[dict[str, str], dict[str, dict[str, EntryRef]], list[Entry]]:
        """(the steps' memo keys, the steps reused: {step: {output: data source}}, the entries to render with: the
        pipeline's and the reused ones). Keys are computed for every run, so its kept outputs can be reused
        later; reuse needs `memo` and the registry's data now (`live`): without it, every step runs. BadInputs
        for inputs render would refuse."""
        data = [x for x in usable_entries(live or [], caller.owner()) if isinstance(x, DataSource)]
        keys = step_keys(p.pipeline, p.entries, inputs, self._input_key(data))
        if not keys or live is None or not caller.memo():
            return keys, {}, p.entries
        hits, used = self._hits(p, keys, data)
        if not hits:
            return keys, {}, p.entries
        by_key = {(x.id, x.version): x for x in p.entries} | {(x.id, x.version): x for x in used}   # the live ones win
        return keys, hits, list(by_key.values())

    def _input_key(self, data: list[DataSource]) -> InputKey:
        """core's InputKey for this run: an s3:// input in our bucket counts as (produced_by.key, its output, the
        path below the entry's location) of the live data source that holds it (data.holding), when exactly one
        such answer has a key. Else, as HeldBy the one data source no run wrote that the platform hosts
        (platform/<ns>/<name>/<version>/, which no user can upload over; an upload under users/ could change
        under its key): a data block naming it gets the same key. None otherwise, and the step reading it always
        runs."""
        def input_key(url: str) -> tuple[str, str, str] | HeldBy | None:
            try:
                bucket, key = split_s3_url(url)
            except ValueError:
                return None
            if bucket != self.bucket or not clean_key(key):
                return None
            try:
                holders = datasources.holding(data, key, self._files().folder if self.presigner else lambda _: None)
            except BucketUnavailable as err:       # whether a location is a folder can't be told: no key
                LOGGER.warning("memo key of %s: %s", key, err)
                return None

            def below(x: DataSource) -> str:
                return key[len(x.location.rstrip("/")):].strip("/")
            found = {(x.produced_by.key, x.produced_by.output, below(x))
                     for x in holders if x.produced_by is not None and x.produced_by.key is not None}
            if found:
                return found.pop() if len(found) == 1 else None
            hosted = {HeldBy(f"{x.id}@{x.version}", below(x))
                      for x in holders if x.produced_by is None and x.location.startswith(PLATFORM_PREFIX)}
            return hosted.pop() if len(hosted) == 1 else None
        return input_key

    def _hits(self, p: PipelineProcessor, keys: dict[str, str], data: list[DataSource]
              ) -> tuple[dict[str, dict[str, EntryRef]], list[DataSource]]:
        """The steps whose outputs live data sources hold ({step: {output: entry}}) and those entries: an entry whose
        produced_by is the step's memo key and that output, of the datatype the step writes there (one render
        is given), the caller's own first, then public, then by id and newest version. A step is reused only
        when every output something needs from it (a pipeline output, a kept one, a step's input) has one."""
        me = caller.owner()
        tools = {(x.id, x.version): x for x in p.entries if isinstance(x, Tool)}
        datatypes = {(x.id, x.version) for x in p.entries if isinstance(x, DataType)}
        needed = {(link.step, link.output) for link in p.pipeline.outputs.values()}
        needed |= {(src.step, src.output) for step in p.pipeline.steps for src in step.inputs.values()
                   if isinstance(src, Link)}
        needed |= {tuple(ref.split("/", 1)) for ref in caller.keep() if ref.count("/") == 1}
        candidates: dict[tuple[str, str], list[DataSource]] = {}
        for entry in sorted(data, key=lambda x: version_key(x.version), reverse=True):    # newest first, then:
            produced, location = entry.produced_by, entry.location or ""
            if produced is None or produced.key is None or entry.type.key() not in datatypes or not location:
                continue
            # a kept output's own keys, never trusted alone: users/<its owner>/runs/<the job that wrote it>/
            if not clean_key(location) or not location.startswith(f"users/{entry.owner}/runs/{produced.job}/"):
                continue
            candidates.setdefault((produced.key, produced.output), []).append(entry)
        for found in candidates.values():
            found.sort(key=lambda x: (x.owner != me, x.id))                              # stable: newest stays first
        hits: dict[str, dict[str, EntryRef]] = {}
        used: list[DataSource] = []
        for step in p.pipeline.steps:
            tool = tools.get(step.tool.key())
            if step.name not in keys or tool is None:
                continue
            outputs: dict[str, DataSource] = {}
            for param in tool.outputs:
                if param.type not in FILE_TYPES or (step.name, param.name) not in needed:
                    continue
                written = chosen_format(step, param)
                match = next((x for x in candidates.get((keys[step.name], param.name), []) if x.type.id == written),
                             None)
                if match is None:
                    break
                outputs[param.name] = match
            else:
                if outputs:
                    hits[step.name] = {out: EntryRef(id=x.id, version=x.version) for out, x in outputs.items()}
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
        workflow name), under a shared prefix, or the location of a data source the caller may use (public,
        or their own), of one of the parameter's datatypes.
        Parameter defaults aren't checked: core refuses a default or constant for a file, directory or dataset
        parameter (value_problem), so none can name a key, a draft run's pipeline included.
        """
        me = caller.owner()
        for param in p.pipeline.inputs:
            url = data_dict.get(param.name)
            if url is None or (param.type not in FILE_TYPES and param.type != "dataset"):   # a dataset: read in place
                continue
            try:
                bucket, key = split_s3_url(url)
            except ValueError as err:
                raise BadExecuteRequest(user_msg=f"input {param.name}: {err}") from err
            if bucket != self.bucket:              # render() drops the bucket: Argo would read ours
                raise BadExecuteRequest(user_msg=f"input {param.name}: inputs are read from s3://{self.bucket}/")
            if not clean_key(key):
                raise BadExecuteRequest(user_msg=f"input {param.name}: a key uses A-Z a-z 0-9 . _ / - only, "
                                        "with no empty, . or .. part")
            may_read, run = self._may_read(key, me)
            if not may_read:
                entries = self._data_at(key)
                if not entries:
                    raise ForbiddenInput(user_msg=f"input {param.name}: {url} is not an output of one of your "
                                         "jobs, a shared input or data you may use")
                if not any(entry.type.id in param.choices for entry in entries):
                    raise BadExecuteRequest(user_msg=f"input {param.name}: {url} is {entries[0].type.id} data "
                                            f"({entries[0].id}@{entries[0].version}); this input takes "
                                            f"{', '.join(param.choices)}")
                run = None                         # someone else's run, maybe: the entry's datatype is what counts
            if run is not None and (problem := self._type_problem(param, key, run)):
                raise BadExecuteRequest(user_msg=f"input {param.name}: {problem}")

    def _data_at(self, key: str) -> list[DataSource]:
        """The data sources the caller may use (public, or their own with a token) whose location covers `key`
        (data.holding; a key under a location that isn't "/"-ended needs the bucket's word, so `downloads`).
        None without a registry. RegistryError or BucketUnavailable, never a pass, when either can't be read."""
        if self.registry is None:
            return []
        entries = self.registry.snapshot(*caller.identity()).entries
        return datasources.holding(entries, key, self._files().folder if self.presigner is not None else lambda _: None)

    def _type_problem(self, param: Parameter, key: str, run: RunStatus) -> str | None:
        """Why the output at `key` of the caller's job `run` (_may_read's answer) can't feed `parameter`: its run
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
            if written and written != param.data:
                return f"{url} is {written} data; this input takes {param.data}"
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

    def get_job_steps(self, job_id: str, run: RunStatus | None = None) -> dict:
        """{"jobID", "steps": {step: status}} for the caller's job, statuses as STEP_STATUS words, "pipeline":
        {"id", "version"} it ran (a client draws its steps; not for runs from before versions), and, when
        outputs were reused, "cached": {"<step>/<output>": "id@version"}, and when it kept any, "kept":
        ["<step>/<output>", ...] (what publish_output may publish once it succeeds), "inputs": {input: value} the
        run used (defaults applied; not for runs from before the record, or too long to record), when it ran a step
        once per config (fan_out), "branches": {"<step>-<n>": {"step", "config"}}, and while it is paused at the
        storage quota, "paused": {"since", "until"} (null until the step at work finishes). Every step of the job's
        pipeline is listed when the pipeline is still offered, a step run per config as its copies; a reused step
        is cached, a step only
        reused steps read from skipped, and any other step the runner never started is pending while the job
        runs, and skipped once it has finished (a step before it failed)."""
        run = run or self._run(job_id)
        found = self.pipeline_entries(run)
        copies: dict[str, list[str]] = {}
        for name, branch in run.branches.items():
            copies.setdefault(branch["step"], []).append(name)
        planned = [name for step in found[0].steps for name in copies.get(step.name, [step.name])] if found else []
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
        version = run.labels.get("hydrowf/version", "")
        draft = (found[0] if found else run.draft) if run.draft_hash else None     # the body read once if it can
        return {"jobID": job_id, "steps": steps,
                **({"pipeline": {"id": run.pipeline, "version": version}} if version else {}),
                **({"draft": {"hash": run.draft_hash, "pipeline": draft.model_dump(mode="json")
                              if draft else None}} if run.draft_hash else {}),
                **({"cached": dict(run.cached)} if run.cached else {}),
                **({"kept": list(run.keep)} if run.keep else {}), **({"paused": paused} if paused else {}),
                **({"branches": run.branches} if run.branches else {}),
                **({"inputs": run.inputs} if run.inputs is not None else {})}

    def get_step_log(self, job_id: str, step: str, tail: int = LOG_LINES) -> dict:
        """{"jobID", "step", "status", "log", "truncated"} for a step of the caller's job: the last `tail` lines
        its tool wrote (Argo's own lines left out), as Kubernetes keeps them while the step's pod is there. Empty
        while the step hasn't started, once the pod is gone (the run's TTL), and for a step Argo retried (its
        pods aren't told apart: RunStatus.step_pods). A step not in the job is a JobNotFoundError (404)."""
        run = self._run(job_id)
        status = self.get_job_steps(job_id, run)["steps"]
        if step not in status:
            raise JobNotFoundError(f"no step {step} in job {job_id}")
        pod = run.step_pods.get(step)
        asked = tail + ARGO_SLACK + 1                  # one more than kept: more lines than that means earlier ones
        text, cut = self._pod_log(*pod, asked) if pod else ("", False)
        written = text.split("\n")                    # Kubernetes' lines: a progress bar's "\r" stays in its line
        if written[-1] == "":
            written.pop()                              # the newline ending the last line
        lines = [line for line in written if not ARGO_LINE.match(line)]
        return {"jobID": job_id, "step": step, "status": status[step], "log": "\n".join(lines[-tail:]),
                "truncated": cut or len(written) >= asked or len(lines) > tail}

    def _pod_log(self, pod: str, phase: str, lines: int) -> tuple[str, bool]:
        """The newest of the last `lines` lines of `pod`'s main container that fit in LOG_BYTES, and whether
        some were left out to fit. Kubernetes cuts at limitBytes from the start of the tail it was asked for
        (the oldest lines kept, the newest dropped), so an answer that fills it is asked again for fewer."""
        wanted = lines
        for _ in range(LOG_TRIES):
            raw = self._read_log(pod, phase, lines)
            if len(raw) < LOG_BYTES:
                return raw.decode("utf-8", "replace"), lines < wanted
            fewer = max(1, raw.count(b"\n") // 2)         # the newest half of the whole lines that fitted
            if fewer == lines:
                break                                    # one line over LOG_BYTES: there is no fewer to ask for
            lines = fewer
        # shortcut: lines longer than LOG_BYTES / 2**LOG_TRIES still give the window's oldest whole lines (or the
        # start of a newest line that alone is over LOG_BYTES); rare, such a tool would need a sinceTime read
        whole = raw.rpartition(b"\n")[0]
        return (whole or raw).decode("utf-8", "replace"), True

    def _read_log(self, pod: str, phase: str, lines: int) -> bytes:
        if self._kube is None:
            try:
                self._kube = kube_from_env()
            except ValueError as err:
                LOGGER.warning("%s", err)
                raise LogsUnavailable("step logs aren't set up on this service") from None
        try:
            return self._kube.pod_log(self.namespace, pod, "main", lines, LOG_BYTES)
        except KubeError as err:
            if err.status in (400, 404):             # the container not started yet, or the pod gone (the TTL)
                # a running step's pod gone: its name isn't Argo's (pod naming, namespace), every log reads empty
                level = logging.WARNING if err.status == 404 and phase == "Running" else logging.INFO
                LOGGER.log(level, "step log of %s (%s): %s, read as empty", pod, phase, err)
                return b""
            LOGGER.warning("step log of %s: %s", pod, err)
            raise LogsUnavailable("the step's log can't be read right now") from None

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
        """A link per output (result_link); a directory output whose datatype is `driver: stac` with
        `item_from` also gets its STAC `item`, or an `item_error` saying why there is none. A reused output
        (hydrowf/cached-outputs) links the data source reused, named in `data` (reused_result)."""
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
        """Pipeline output `name` of `run`, reused from data source `ref` (id@version): {"data": ref} and its
        location's link (result_link), with its STAC item as for an output the run wrote, but typed by the entry's
        own datatype. The entry is looked up among those the caller may use: one withdrawn since, or never theirs
        to use (the annotation names it; anyone who may edit workflows could change it), is an `error`."""
        entry_id, _, version = ref.rpartition("@")
        try:
            entries = self._entries()
            entry = self._reused_entry(entries, entry_id, version)
        except (RegistryError, NoData) as err:
            if isinstance(err, RegistryError):
                LOGGER.warning("results of %s: the registry can't be read: %s", run.name, err)
                return {"data": ref, "error": "the registry can't be read right now"}
            return {"data": ref, "error": "it was withdrawn, or isn't data you may use"}
        if entry.location is None or not clean_key(entry.location):
            return {"data": ref, "error": "it isn't kept in this service's bucket"}
        url = f"s3://{self.bucket}/{entry.location}"
        answer = {"data": ref, **result_link(url, self.presigner)}
        datatype = next((x for x in entries if isinstance(x, DataType) and (x.id, x.version) == entry.type.key()),
                        None)
        if (self.presigner is not None and url.endswith("/") and datatype is not None
                and isinstance(datatype.storage, StacStorage) and datatype.storage.item_from):
            answer.update(self.item_for(run, name, url, datatype))
        return answer

    def _reused_entry(self, entries: list[Entry], entry_id: str, version: str) -> DataSource:
        """Data source `entry_id`@`version` among `entries` (the caller's view, up to `ttl` old), else as the registry
        holds it now: one published since the view was read, which a run reuses at once (execute reads the
        registry now too). NoData for one withdrawn (data_now leaves it out) or not the caller's to use."""
        try:
            return datasources.find(entries, entry_id, version)
        except NoData:
            owner, token = caller.identity()
            if not token:
                raise
            return datasources.find(usable_entries(self.registry.data_now(token), owner), entry_id, version)

    def publish_output(self, job_id: str, step: str, output: str, request: object) -> dict:
        """Publish the caller's kept step output `step`/`output` of job `job_id` as a data source of theirs
        (hydrowf-core design user-data.md 4.2): the client names it (`request`: PUBLISH_FIELDS), and
        everything else comes from the run, never from the client: its type (what the step wrote,
        hydrowf/step-formats), its location (the output's own key), and produced_by (this job step, with its
        memo key, hydrowf/step-keys, when it has one, and the configs the job used, hydrowf/configs). The
        registry gets it with the caller's token and this service's; the stored entry is returned, and of its
        refusals only those about the entry (PASSED_THROUGH) reach the client as said. JobNotFoundError for
        someone else's job; Unpublishable otherwise."""
        if self.publisher is None:
            raise Unpublishable(404, "this service publishes no kept outputs (no `publish` section)")
        if not isinstance(request, dict) or not set(request) <= PUBLISH_FIELDS:   # before any Argo call
            raise Unpublishable(400, f"the body is a JSON object of {', '.join(sorted(PUBLISH_FIELDS))}")
        named = self._named_pipeline(request)
        run = self._run(job_id)                    # the caller's own job, or a 404
        made_by, published = self._made_by(run, named)
        ref = f"{step}/{output}"
        if run.keep is None or ref not in run.keep:
            raise Unpublishable(404, f"job {job_id} didn't keep {ref} (execute with \"keep\": [\"{ref}\"])")
        with job_lookup(job_id):                   # deleted since _run: a 404 too
            url = self.runtime.step_outputs(job_id).get(ref)
        if url is None:
            raise Unpublishable(404, f"step {step} of job {job_id} hasn't written {output}")
        try:
            bucket, key = split_s3_url(url)
        except ValueError:                          # a status edited into something else: not the job's
            bucket, key = "", ""
        if bucket != self.bucket or not clean_key(key) or job_of_key(key, caller.owner()) != run.name:
            raise Unpublishable(404, f"{ref} lies outside job {job_id}'s own keys")
        if self.presigner is not None and not self._stored(key):
            raise Unpublishable(404, f"{ref} of job {job_id} was deleted")
        datatype = run.step_formats.get(ref, "")
        type_id, _, type_version = datatype.rpartition("@")
        memo_key = self._memo_key(run, step, published)   # a later run whose step has this key may reuse it
        produced = self._producer(run, step, output, made_by)
        entry = {**{k: v for k, v in request.items() if k != "pipeline"}, "kind": "data",
                 "type": {"id": type_id, "version": type_version}, "location": key,
                 "produced_by": {**produced, **({"key": memo_key} if memo_key else {})}}
        self._checked(entry)
        if stac.needs_period(entry):                # public: its manifest's period, else the request's (none: 422)
            try:
                item_from = self._item_from(entry["type"])
            except RegistryError as err:
                raise Unpublishable(503, "the registry can't be read right now") from err
            entry = self._with_manifest_period(entry, key, item_from)
        return stored(self.publisher, entry, caller.identity()[1], f"publishing {ref} of job {job_id}")

    def save_output_as_config(self, job_id: str, step: str, output: str, request: object) -> dict:
        """Save the caller's file output `step`/`output` of job `job_id` as a config of theirs (hydrowf-core design
        realization-builder.md 4): the client names it and picks its schema (`request`: SAVE_FIELDS, `schema` as
        <id>@<version>); its value is the file's, read as a config upload is (JSON or YAML, an object, at most
        MAX_CONFIG_BYTES), and produced_by is this job step (no memo key: configs are never reused). The output
        needn't be kept: the value is copied, so it must only still be in the bucket. The registry checks the
        value against the schema. JobNotFoundError for someone else's job; Unpublishable otherwise."""
        if self.publisher is None or self.presigner is None:
            raise Unpublishable(404, "this service saves no outputs as configs (it needs `publish` and `downloads`)")
        if not isinstance(request, dict) or not set(request) <= SAVE_FIELDS:   # before any Argo call
            raise Unpublishable(400, f"the body is a JSON object of {', '.join(sorted(SAVE_FIELDS))}")
        schema = request.get("schema")
        named = re.fullmatch(CONFIG_REF, schema) if isinstance(schema, str) else None
        if named is None:
            raise Unpublishable(400, "schema is the config's schema, as <id>@<version>")
        maker = self._named_pipeline(request)     # (`named` is the schema's match here)
        run = self._run(job_id)                    # the caller's own job, or a 404
        made_by, _ = self._made_by(run, maker)
        ref = f"{step}/{output}"
        with job_lookup(job_id):                   # deleted since _run: a 404 too
            url = self.runtime.step_outputs(job_id).get(ref)
        if url is None:
            raise Unpublishable(404, f"step {step} of job {job_id} hasn't written {output}")
        try:
            bucket, key = split_s3_url(url)
        except ValueError:                          # a status edited into something else: not the job's
            bucket, key = "", ""
        if bucket != self.bucket or not clean_key(key) or job_of_key(key, caller.owner()) != run.name:
            raise Unpublishable(404, f"{ref} lies outside job {job_id}'s own keys")
        if key.endswith("/"):
            raise Unpublishable(400, f"{ref} is a directory: only a file output becomes a config")
        value = self._config_value(url, ref, job_id)
        entry = {**{k: v for k, v in request.items() if k not in ("schema", "pipeline")}, "kind": "config",
                 "type": {"id": named[1], "version": named[2]}, "value": value,
                 "produced_by": self._producer(run, step, output, made_by)}
        self._checked(entry)
        return stored(self.publisher, entry, caller.identity()[1], f"saving {ref} of job {job_id} as a config")

    def _config_value(self, url: str, ref: str, job_id: str) -> dict:
        """The config value the file at `url` holds. Unpublishable: 404 gone (deleted, or an intermediate output
        collected when its run completed), 400 over MAX_CONFIG_BYTES or not a config's value, 503 unreadable."""
        try:
            raw = self.presigner.read(url, MAX_CONFIG_BYTES)
        except ClientError as err:
            code = err.response.get("Error", {}).get("Code")
            if code in ("NoSuchKey", "404"):
                raise Unpublishable(404, f"{ref} of job {job_id} is gone (deleted, or not kept and collected)") \
                    from err
            if code != "InvalidRange":             # bytes=0-N of an empty object: empty, refused below
                LOGGER.warning("saving %s of job %s: %s", ref, job_id, err)
                raise Unpublishable(503, "the bucket can't be read right now") from err
            raw = b""
        except BotoCoreError as err:
            LOGGER.warning("saving %s of job %s: %s", ref, job_id, err)
            raise Unpublishable(503, "the bucket can't be read right now") from err
        except TooLarge as err:
            raise Unpublishable(400, f"{ref} is over {MAX_CONFIG_BYTES // 1024} KiB, a config's most") from err
        try:
            return load_config_text(raw.decode("utf-8"))
        except UnicodeDecodeError as err:
            raise Unpublishable(400, f"{ref} isn't a config's value: it isn't UTF-8 text") from err
        except ConfigTextError as err:
            raise Unpublishable(400, f"{ref} isn't a config's value: {err}") from err

    @staticmethod
    def _named_pipeline(request: dict) -> dict | None:
        """The request's `pipeline` ({id, version}, or None without one); 400 for any other shape, before Argo."""
        named = request.get("pipeline")
        if named is not None and not (isinstance(named, dict) and set(named) == {"id", "version"}
                                      and all(isinstance(v, str) for v in named.values())):
            raise Unpublishable(400, "pipeline is {id, version}: the published pipeline that runs what this job ran")
        return named

    def _made_by(self, run: RunStatus, named: dict | None) -> tuple[dict, Pipeline | None]:
        """The pipeline produced_by names for an output of `run`, and for a draft run that published Pipeline: a
        published pipeline's run, its own (its labels; None); a draft run, the published pipeline the request names
        (`named`, _named_pipeline) that the caller may run and that runs what the job ran (core's run_hash), so
        published data always names a permanent version.
        Unpublishable: 400 for `pipeline` on a published pipeline's run; 409 for a draft
        run's output without one, or naming one not offered to the caller or running something else; 503 when
        the registry can't be read."""
        if not run.draft_hash:
            if named is not None:
                raise Unpublishable(400, "pipeline: only a draft run's output names the pipeline that made it")
            return {"id": run.pipeline, "version": run.labels.get("hydrowf/version", "")}, None
        if named is None:
            raise Unpublishable(409, "this job ran a draft: publish the pipeline that made it first, then name it "
                                "as pipeline: {id, version}")
        if self.registry is None:
            raise Unpublishable(404, "draft runs need the registry")
        try:
            snapshot = self.registry.snapshot(*caller.identity())
        except RegistryError as err:
            raise Unpublishable(503, "the registry can't be read right now") from err
        ref = f"{named['id']}@{named['version']}"
        pipeline = snapshot.processes.get(f"{ogc_id(named['id'])}@{named['version']}")
        if pipeline is None:
            raise Unpublishable(409, f"{ref} isn't a pipeline you can run (one published just now can take a minute "
                                "to be offered)")
        if run_hash(pipeline) != run.draft_hash:
            raise Unpublishable(409, f"{ref} doesn't run what this job ran: publish the pipeline as it ran")
        return {"id": pipeline.id, "version": pipeline.version}, pipeline

    @staticmethod
    def _producer(run: RunStatus, step: str, output: str, pipeline: dict) -> dict:
        """produced_by for `step`/`output` of `run`, without a memo key: the job, `pipeline` (_made_by), and the
        configs the run used (hydrowf/configs, render's; anything not id@version is an edited workflow's, left out)."""
        used = []
        for config in sorted(set(run.configs.values())):
            if found := re.fullmatch(CONFIG_REF, config):
                used.append({"id": found[1], "version": found[2]})
            else:
                LOGGER.warning("job %s: hydrowf/configs names %r, not a config: left out", run.name, config)
        return {"job": run.name, "step": step, "output": output, "pipeline": pipeline,
                **({"configs": used} if used else {})}

    @staticmethod
    def _checked(entry: dict) -> None:
        """core's own checks first: a clear 422 before the registry."""
        try:
            ENTRY.validate_python(entry)
        except ValidationError as err:
            first = err.errors()[0]
            raise Unpublishable(422, f"{'.'.join(str(p) for p in first['loc']) or 'entry'}: {first['msg']}") from err

    def _memo_key(self, run: RunStatus, step: str, published: Pipeline | None = None) -> str | None:
        """The memo key `run` recorded for `step` (hydrowf/step-keys), when the run's pipeline, as the registry
        offers it (`published`, for a draft run: the pipeline that runs what it ran), runs a memoizable tool there;
        None otherwise. The annotation is the workflow's, which anyone
        who may edit workflows could change (as hydrowf/reads, docs/ogc.md): this keeps a key off a step that
        can't have one, not a forged key off one that can. Unpublishable (503) when the registry can't be read."""
        key = run.step_keys.get(step)
        snapshot = None
        if key and self.registry is not None:
            try:                                   # an unread registry is a 503, never an entry that lost its key
                snapshot = self.registry.snapshot(*caller.identity())
            except RegistryError as err:
                raise Unpublishable(503, "the registry can't be read right now") from err
        if key and published is not None and snapshot is not None:
            found: tuple[Pipeline, list[Entry]] | None = (published, snapshot.entries)
        else:
            found = self.pipeline_entries(run) if key else None
        if found is None:
            return None
        pipeline, entries = found
        step = run.branches.get(step, {}).get("step", step)       # a copy runs its step's tool (fan_out)
        ref = next((s.tool.key() for s in pipeline.steps if s.name == step), None)
        tool = next((x for x in entries if isinstance(x, Tool) and (x.id, x.version) == ref), None)
        return key if tool is not None and tool.memoizable else None

    def _item_from(self, type_ref: object) -> str | None:
        """The manifest name (storage.item_from, a relative key) of the datatype `type_ref` ({id, version}) names,
        among the entries the caller may use; None when it has none, or isn't found (only `extent` can then say
        when). RegistryError when the registry can't be read."""
        if not isinstance(type_ref, dict) or self.registry is None:
            return None
        wanted = (type_ref.get("id"), type_ref.get("version"))
        for entry in self._entries():
            if isinstance(entry, DataType) and (entry.id, entry.version) == wanted:
                item_from = entry.storage.item_from if isinstance(entry.storage, StacStorage) else None
                try:
                    return stac.relative_key(item_from) if item_from else None
                except ValueError:
                    return None
        return None

    def _with_manifest_period(self, entry: dict, key: str, item_from: str | None) -> dict:
        """`entry` with the period of the manifest under output `key` (stac.with_period). 422 when there is none,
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
            return stac.with_period(entry, manifest)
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

    def delete_data(self, entry_id: str, version: str) -> dict:
        """Withdraw the caller's data source `entry_id`@`version` in the registry, then delete its bytes (deletes.py):
        {id, version, deleted (keys), kept_for (other live entries of theirs on a kept output's bytes, which stay)}.
        Undeletable otherwise; RegistryError when their entries can't be read."""
        eraser, (me, token) = self._deleter(), caller.identity()
        try:
            TypeAdapter(EntryId).validate_python(entry_id)
            TypeAdapter(SemVer).validate_python(version)
        except ValidationError as err:
            raise Undeletable(404, f"no data {entry_id}@{version}") from err
        body = eraser.stored(entry_id, version, token or "")
        if body.get("kind") != "data":
            raise Undeletable(422, f"{entry_id}@{version} is a {body.get('kind')} entry: only data is deleted")
        try:
            entry = DataSource.model_validate(body)
        except ValidationError as err:     # stored by another core: its location can't be trusted to delete
            LOGGER.warning("deleting %s@%s: the registry's body isn't a data source here: %s", entry_id, version, err)
            raise Undeletable(502, "the registry's answer can't be used") from err
        # Before the withdraw, so a refusal changes nothing. The location is checked against the body's id and
        # version only (core's _check_location): another entry's body would name another entry's bytes.
        if (entry.id, entry.version) != (entry_id, version):
            LOGGER.error("deleting %s@%s: the registry answered %s@%s", entry_id, version, entry.id, entry.version)
            raise Undeletable(502, "the registry's answer can't be used")
        location = entry.location
        if location is not None and not self._may_erase(location):
            LOGGER.error("deleting %s@%s: %s isn't %s's to delete", entry_id, version, location, me)
            raise Undeletable(502, "its bytes can't be deleted by you")
        parts = (location or "").split("/")
        if parts[0] == "users" and parts[2:3] == ["runs"] and JOB_NAME.fullmatch(parts[3]):
            self._finished(parts[3])       # a kept output (produced_by or not): never under a running job
        eraser.withdraw(entry_id, version, token or "")
        answer = {"id": entry_id, "version": version, "deleted": 0, "kept_for": []}
        if location is None:               # a URL or Iceberg tables: no bytes of ours
            return answer
        prefix = erased(location)
        if prefix == location:             # a kept output: another live entry of theirs may name it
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
        """The caller's live data sources (id@version) whose location shares a key with `key`, as the registry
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
        the job runs, or when a live data source of theirs covers it); RegistryError when their entries can't be
        read."""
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

    # ---- data sources (data.py): what the registry snapshot shows this caller

    def _entries(self) -> list[Entry]:
        """The entries the caller may use (public, and their own with a token). NoData without a registry;
        RegistryError when it can't be read."""
        if self.registry is None:
            raise NoData("this service reads no registry: it has no data sources")
        return self.registry.snapshot(*caller.identity()).entries

    def list_datatypes(self) -> list[dict]:
        return datasources.datatypes(self._entries())

    def list_data(self, base: str, type_id: str | None = None, mine: bool = False) -> list[dict]:
        """The data sources the caller may use, of datatype `type_id`, only their own with `mine` (NeedsToken
        without a token)."""
        me = caller.identity()[0]
        if mine and me is None:
            raise NeedsToken("owner=me needs a bearer token")
        return datasources.data(self._entries(), base, type_id, me if mine else None, self.bucket)

    def get_data(self, entry_id: str, version: str, base: str) -> dict:
        """One data source as published, with its links and, when it is kept here and downloads are on, its
        files (each linked through /data/.../files/{path}). NoData for one the caller may not use."""
        entry = datasources.find(self._entries(), entry_id, version)
        answer = {**entry.model_dump(mode="json", exclude_none=True), **datasources.summary(entry, base, self.bucket)}
        if entry.location is not None and self.presigner is not None:
            try:
                answer["files"], answer["truncated"] = self._files().listing(entry, base)
            except BucketUnavailable as err:        # the entry is the registry's: it answers without its files
                LOGGER.warning("data %s@%s: its files can't be listed: %s", entry_id, version, err)
                answer["files"], answer["truncated"] = None, None
        return answer

    def _files(self) -> datasources.Files:
        if self.presigner is None:
            raise NoData("this service hands out no download links (no `downloads` section)")
        return datasources.Files(self.bucket, self.presigner, self.shapes)

    def data_file_url(self, entry_id: str, version: str, path: str) -> str:
        """A presigned GET for file `path` of a data source the caller may use. NoData otherwise, or without
        downloads."""
        entry = datasources.hosted(datasources.find(self._entries(), entry_id, version))
        return self._files().url(entry, path)

    def data_credentials(self, entry_id: str, version: str) -> dict:
        """Read keys for a data source's location (credentials.py), for a caller with a token who may use it.
        NoData for one they may not, kept elsewhere, or without `downloads` (whether its location is one object
        or a folder can't be told); CredentialsUnavailable without keys to give."""
        caller.owner()                              # a token: keys are never handed out anonymously
        entry = datasources.hosted(datasources.find(self._entries(), entry_id, version))
        if self.vendor is None:
            raise CredentialsUnavailable("this service hands out no read keys (no `credentials` section)")
        key = self._files().folder(entry) or entry.location or ""
        if not clean_key(key):
            raise NoData(f"{entry_id}@{version}'s location can't be scoped")
        try:
            issued = self.vendor.issue(self.bucket, [key], session=f"data-{entry_id}")
        except ValueError as err:
            raise CredentialsUnavailable(str(err)) from err
        endpoint = self.vendor.endpoint or (self.presigner.endpoint if self.presigner else None)
        return {**issued, "endpoint": endpoint, "region": self.vendor.region, "bucket": self.bucket,
                "prefixes": [key]}

    # ---- the STAC catalog (catalog.py): Items of the data sources the caller may use

    def stac_catalog(self, base: str) -> tuple[list[dict], list[dict]]:
        """(every Item the caller may see, in paging order; their Collections). One entry whose Item can't be
        built (a time UTC can't say) is logged and left out, never the catalog. NoData without a registry;
        RegistryError when it can't be read."""
        entries = self._entries()
        datatypes = [entry for entry in entries if isinstance(entry, DataType)]
        by_key = {(d.id, d.version): d for d in datatypes}
        items = []
        for entry in entries:
            if not isinstance(entry, DataSource) or entry.tables is not None:
                continue
            try:
                found = catalog.item(entry, self._contents(entry, by_key.get(entry.type.key())), base, self.bucket)
            except (ValueError, OverflowError) as err:
                if (entry.id, entry.version) not in self._left_out:     # once, not on every request
                    self._left_out.add((entry.id, entry.version))
                    LOGGER.warning("catalog: %s@%s is left out: %s", entry.id, entry.version, err)
                continue
            if found is not None:
                items.append(found)
        items = catalog.ordered(items)
        return items, catalog.collections(items, datatypes, base)

    def _contents(self, entry: DataSource, datatype: DataType | None) -> catalog.Contents:
        """What a hosted entry holds (catalog.Contents): its manifest (the datatype's item_from) or files, from
        the bucket once per version (a version never changes). Only answers the bucket confirmed are kept; when
        it can't be read, NOTHING (the Item then says what its extent says), and the bucket is left alone for
        BUCKET_BACKOFF seconds, so an outage doesn't make every request wait on every entry."""
        if entry.location is None or self.presigner is None:
            return catalog.NOTHING
        key = (entry.id, entry.version, entry.location)
        if (known := self.contents.get(key)) is not None:
            return known
        now = time.monotonic()
        if now < self._bucket_down_until or now < self._entry_down_until.get(key, 0):
            return catalog.NOTHING
        try:
            folder = self._files().folder(entry)
            if folder is None:
                if self.shapes.get((entry.id, entry.version)) is None:   # neither object nor folder yet: landing
                    self._back_off(key)
                    return catalog.NOTHING
                found = catalog.Contents(single=entry.location.rsplit("/", 1)[-1])
            else:
                found = self._folder_contents(entry, folder, datatype)
        except (BucketUnavailable, *S3_ERRORS) as err:
            cause = err.__cause__ if isinstance(err, BucketUnavailable) else err
            status = cause.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) \
                if isinstance(cause, ClientError) else 0
            if isinstance(cause, ClientError) and status < 500:     # this entry's keys: only it waits
                LOGGER.info("catalog: %s@%s can't be read: %s", entry.id, entry.version, err)
                self._back_off(key)
            else:                                                 # the bucket: every entry waits
                LOGGER.warning("catalog: the bucket can't be read (no bucket reads for %d s): %s",
                               BUCKET_BACKOFF, err)
                self._bucket_down_until = now + BUCKET_BACKOFF
            return catalog.NOTHING
        self.contents.put(key, found)
        return found

    def _back_off(self, key: tuple[str, str, str]) -> None:
        """Leave one entry's keys alone for BUCKET_BACKOFF seconds (bounded: the oldest are forgotten)."""
        self._entry_down_until[key] = time.monotonic() + BUCKET_BACKOFF
        while len(self._entry_down_until) > catalog.MAX_CONTENTS:
            self._entry_down_until.pop(next(iter(self._entry_down_until)))

    def _folder_contents(self, entry: DataSource, folder: str, datatype: DataType | None) -> catalog.Contents:
        item_from = datatype.storage.item_from if datatype and isinstance(datatype.storage, StacStorage) else None
        try:
            item_from = stac.relative_key(item_from) if item_from else None
        except ValueError:
            item_from = None
        if item_from is not None:
            try:
                manifest = stac.read_manifest(self.presigner.lister, self.bucket, folder + item_from)
            except stac.NotAManifest as err:
                LOGGER.info("catalog: %s@%s: %s", entry.id, entry.version, err)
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
        """The caller's upload `upload_id` published as the data source `request` names (Uploads.publish)."""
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

    def pipeline_entries(self, run: RunStatus) -> tuple[Pipeline, list[Entry]] | None:
        """The pipeline `run` was rendered from (its hydrowf/pipeline and hydrowf/version labels; a draft run's own
        body, never a lookup) and the entries it was checked with; None when it is no longer offered."""
        pipeline_id, version = run.pipeline, run.labels.get("hydrowf/version", "")
        draft = run.draft if run.draft_hash else None       # parsed once: RunStatus.draft reads the body each time
        if run.draft_hash and not (self.registry and draft):
            return None
        if self.registry:
            try:
                snapshot = self.registry.snapshot(*caller.identity())
            except RegistryError as err:            # never read yet: results still answer, without Items
                LOGGER.warning("no registry for %s@%s: %s", pipeline_id, version, err)
                return None
            pipeline = draft if run.draft_hash else snapshot.processes.get(f"{ogc_id(pipeline_id)}@{version}")
            return (pipeline, snapshot.entries) if pipeline else None
        for process_id, conf in self.processes.items():   # the config's resources: build only the match
            ref = (conf.get("processor") or {}).get("pipeline") or {}
            if (ref.get("id"), str(ref.get("version"))) != (pipeline_id, version):
                continue
            try:
                p = self.get_processor(process_id)
            except (OSError, yaml.YAMLError, RegistryError, ValidationError) as err:   # a broken registry file
                LOGGER.warning("process %s: %s", process_id, err)
                return None
            return (p.pipeline, p.entries) if isinstance(p, PipelineProcessor) else None
        return None

    def output_data(self, run: RunStatus) -> dict[str, DataType]:
        """Pipeline output name -> its datatype, for the outputs whose datatype has STAC storage with
        `item_from`. The datatype is the one the run recorded (hydrowf/formats: id@version), so a newer
        version published since doesn't change an old job's Item. Runs from before formats, and recorded
        versions no longer offered, fall back to the pipeline's format at the datatype's latest version."""
        found = self.pipeline_entries(run)
        if found is None:
            return {}
        pipeline, entries = found
        by_key = {(x.id, x.version): x for x in entries if isinstance(x, DataType)}
        latest = latest_datatypes(entries)
        written = {**output_formats(pipeline, entries), **run.formats}   # what the run recorded wins
        data = {}
        for name, ref in written.items():
            data_id, _, version = ref.partition("@")
            entry = by_key.get((data_id, version)) or latest.get(data_id)
            if entry and isinstance(entry.storage, StacStorage) and entry.storage.item_from:
                data[name] = entry
        return data

    def item_for(self, run: RunStatus, name: str, url: str, entry: DataType) -> dict:
        """{"item": <STAC Item>} for the directory output `url`, or {"item_error": <why not>}."""
        manifest_path = entry.storage.item_from
        try:
            stac.relative_key(manifest_path)
        except ValueError:
            return {"item_error": f"{entry.id}@{entry.version}: item_from {manifest_path!r} is not a path"}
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
            return {"item": stac.item(job_id=run.name, output=name, s3_url=url, data=f"{entry.id}@{entry.version}",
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
