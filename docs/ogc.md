# hydrowf-ogc: the OGC API - Processes service

pygeoapi's Processes and Jobs endpoints as a standalone service: a small Starlette app
([app.py](../src/hydrowf_ogc/app.py)) on uvicorn, in front of pygeoapi's API and ArgoManager.
Clients (the Tethys client app, the CLI, notebooks, the agent) call it with a Keycloak access token.

```
client ──HTTPS + Bearer JWT──▶ uvicorn (Starlette)
                                 └─ /ogc/* → caller_for() → worker thread: acting_as(owner)
                                               → pygeoapi.api.processes → ArgoManager ──▶ Argo
```

## Run it on the local kind cluster

From the repository root, with Argo at `https://localhost:2746` (`kubectl -n argo port-forward
svc/argo-server 2746:2746`) and Keycloak's `hydrowf` realm reachable:

```bash
docker build -t hydrowf-ogc .

cat > ogc.env <<EOF
HYDROWF_OIDC_ISSUER=http://localhost:8080/realms/hydrowf
HYDROWF_OIDC_AUDIENCE=hydrowf-api
EOF

docker run --rm --network host --env-file ogc.env hydrowf-ogc       # http://localhost:8000/ogc
```

The image bakes in [pygeoapi-config.yml](../pygeoapi-config.yml), which is the **local kind config**
(Argo at `localhost`, `verify_ssl: false`): any other cluster mounts its own over
`/opt/hydrowf/pygeoapi-config.yml` **and** sets `PYGEOAPI_SERVER_URL` (its default,
`http://localhost:8000/ogc`, would put localhost in every link). The environment:

| Variable | What it sets |
|---|---|
| `PYGEOAPI_SERVER_URL` | The public URL of `/ogc`. pygeoapi builds every link from it, and the routes are served under its path |
| `HYDROWF_OIDC_ISSUER`, `HYDROWF_OIDC_AUDIENCE` | Bearer tokens (see below). Without the issuer, only the catalogue is open and every job route is 401 |
| `HYDROWF_ARGO_HOST`, `HYDROWF_ARGO_TOKEN` | Another Argo server than the config's |
| `HYDROWF_S3_ACCESS_KEY`, `HYDROWF_S3_SECRET_KEY`, `HYDROWF_S3_PUBLIC_ENDPOINT` | Presigned result links, when the config has `downloads` |
| `HYDROWF_S3_INTERNAL_ENDPOINT` | Where this service reaches S3 to list a directory output's files (default: the public endpoint) |
| `HYDROWF_S3_READER_ACCESS_KEY`, `HYDROWF_S3_READER_SECRET_KEY` | kind: the read-only S3 user read keys are issued from (`credentials`, below). On EKS leave them unset: the pod's IAM role is used |
| `HYDROWF_STS_ENDPOINT` | Another STS than the config's `credentials.sts_endpoint` (kind: RustFS's own; on AWS omit it) |
| `HYDROWF_K8S_API`, `HYDROWF_K8S_TOKEN_FILE`, `HYDROWF_K8S_CA_FILE` | The step-key vendor's Kubernetes API access outside the cluster (kind, the service in Docker); in the cluster the pod's own service account is used |
| `PORT`, `VENDOR_PORT` | The public API's port (8000) and the step-key vendor's (8001; only with `credentials.steps`) |
| `HYDROWF_REGISTRY_URL` | hydrowf-registry's URL: the processes are then its pipelines (see below), not the config's |
| `FORWARDED_ALLOW_IPS` | The ingress addresses whose `X-Forwarded-*` headers the public port trusts (the vendor's port trusts none) |

Job results are `s3://` links unless the manager config has a `downloads` section
([downloads.py](../src/hydrowf_ogc/downloads.py)); with it, `href`s are presigned HTTPS GETs that
expire, and `s3` keeps the address another pipeline takes as an input. How an output looks depends on
how its datatype stores it (`archive`, hydrowf-core):

| Stored as | `s3` | In the results |
|---|---|---|
| one `.tgz` (`archive: tgz`, e.g. `ngen-run`; and every output of jobs from before files) | `…/ngen-run.tgz` | one `href`, `type: application/gzip` |
| a file (the default, `archive: none`) | `…/<output>/<file name>` | one `href`, typed by the file name |
| a directory of files (the default) | `…/<output>/` | `files`: each file's `path`, `size` and `href`, at most 1000 (`truncated` says if there were more); `error` if they can't be listed |

A directory output whose datatype is `driver: stac` (with `item_from`, by default `manifest.json`)
also gets an `item`: a STAC 1.1 Item built from the manifest the tool wrote at the top of the directory
([stac.py](../src/hydrowf_ogc/stac.py) has the manifest's contract). Each output the manifest lists is
an asset keyed by its path: `href` downloads a single file (presigned), a Zarr store is its `s3://`
address, and every asset keeps its `s3` address as the `alternate`. The asset's `type` comes from the
manifest's `format`, and its `hydrowf:schema` from `schema` (e.g. `teehr.secondary_timeseries@0.8.0`).
The manifest's `bbox` (WGS84) is the Item's geometry and its `start_datetime`/`end_datetime` its
period; without them the geometry is null and `datetime` is the job's finish time. A manifest that is
missing, over 1 MiB or breaks the contract (a path outside the directory, a bad bbox) gives an
`item_error` instead; the links answer either way. A datatype whose tool writes no manifest sets
`item_from: null`. The Item is built on every request from the manifest (outputs don't change once
written); /ogc writes nothing to S3.

The key needs GetObject, and ListBucket for directories. On kind, mount a copy of the config with
`downloads: {endpoint: http://localhost:9000}` and port-forward `svc/minio` to 9000. Only the service
keeps those links from anonymous callers, so never turn `downloads` on under plain `pygeoapi serve`.

pygeoapi's API and the manager are built once, at startup: a manager config that is wrong
(`downloads`, `shared_inputs`, `retention`) stops the service there, before any request. The OpenAPI
document (`/ogc/openapi`) is generated then too, from the config and `PYGEOAPI_SERVER_URL` the service
runs with.

## Processes from the registry

With `connection.registry: {url, ttl}` in the manager config (or `HYDROWF_REGISTRY_URL`), the processes
are hydrowf-registry's public pipelines ([registry.py](../src/hydrowf_ogc/registry.py)): each
version as `<ns>:<name>@<version>` (e.g. `hydrowf:ngiab-simulation@0.2.0`) and `<ns>:<name>` as its latest
version. An entry id is `<namespace>/<name>` (hydrowf-core design `namespaces.md`); a process id is one URL
path segment, so it writes the `/` as `:` (core's `ogc_id`, and `entry_id_of` back). A job's `process_id`
is written the same way; a job from before namespaces keeps its pipeline's bare name. The service
reads `GET /entries` once per `ttl` seconds (default 60). An entry that doesn't validate with this
hydrowf-core, or a pipeline whose tools aren't public, is left out and logged. If the registry can't be
reached, the last list is served; before any, the list is empty, and the registry is tried again at
most every 5 seconds. Once there is a list, a refresh never holds requests up: one request reads the
registry while the others keep the current list. Before the first list, requests wait for the first read.
Every read is bounded: connecting takes at most the resolver's time plus 5 s per address and 5 s for TLS,
and from then on a watchdog cuts the read at 15 s (request, headers and body alike). An answer is at most
32 MB, http(s) only, with no redirects; one cut short is refused. The registry is reached directly: proxy
variables (`HTTP(S)_PROXY`) aren't used, and a query string in its URL is dropped. A pipeline published to
the registry becomes runnable here within `ttl`, with no rebuild or restart. Without `registry`, the
processes are the config's resources, as before.

**A caller's own pipelines.** With a bearer token, even on the open catalogue routes, the registry is also
read with the caller's token, as it answers them: public entries and their own. The caller then lists,
describes and runs their private pipelines too; nobody else does.
- **Ownership is checked here too.** An entry that isn't public is kept only when its `owner` is the
  token's `sub`, whatever the registry answers.
- **Caching.** Only the caller's own entries are kept, for `ttl` seconds, for at most 256 callers. They're
  combined with the current public list on every request, so a public refresh reaches signed-in callers
  at once.
- **Latest version.** For an id with public and private versions, `<id>` is the latest of either.
- **Refreshing and failures.** A refresh of a caller's view holds none of their requests up once they
  have one. If the registry can't be read with their token (unreachable, or a 401 when the services'
  audiences differ), their last view is served, or the public one before any, and the read is tried
  again after 5 s. The token goes to the registry URL only; over `http://` it crosses the network
  unencrypted, so keep that network private or use `https://`.

## Routes and who may call them

| Route | Methods | Who |
|---|---|---|
| `/ogc`, `/ogc/conformance`, `/ogc/openapi`, `/ogc/processes`, `/ogc/processes/{id}` | GET | anyone (the catalogue) |
| `/ogc/processes/{id}/execution` | POST | a bearer token; the job is the token's owner's |
| `/ogc/drafts`, `/ogc/drafts/execution` | POST | a bearer token; a pipeline never published, described or run as the owner's job |
| `/ogc/jobs`, `/ogc/jobs/{id}`, `/ogc/jobs/{id}/results`, `/ogc/jobs/{id}/credentials`, `/ogc/jobs/{id}/steps` | GET | a bearer token; the owner's jobs only |
| `/ogc/jobs/{id}` | DELETE | a bearer token; the owner's job only |
| `/ogc/jobs/{id}/outputs/{step}/{output}` | DELETE | a bearer token; the owner's kept output, never published |
| `/ogc/data/{ns}/{name}/{version}` | DELETE | a bearer token; whoever the registry lets withdraw it |
| `/ogc/jobs/{id}/resume` | POST | a bearer token; the owner's job paused at the storage quota |
| `/ogc/data/usage` | GET | a bearer token; the caller's own storage |
| `/ogc/stac`, `/ogc/stac/conformance`, `/ogc/stac/collections[/{id}[/items[/{item}]]]`, `/ogc/stac/search` | GET (search: POST too) | anyone: public data; with a token, the caller's own too |

Any other method is 405. A request is authenticated before anything else is read. Only a POST's
body is read at all, counted as it streams in: past 1 MiB it is 413, whatever `Content-Length` says
(a chunked body has none, and Transfer-Encoding overrides it). Bodies sent with other methods are
never read. A 413 leaves the connection open: uvicorn reads and drops the rest of the body
(bandwidth, not memory), so the ingress should cap request bodies too. `caller_for()`
decides who a request acts as:

- **No bearer credential** (no `Authorization` header, or another scheme such as `Basic`): an
  anonymous read on the catalogue; 401 on a job route.
- **`Authorization: Bearer <token>`**: a valid token runs the request as its owner (its `sub`). Any
  other bearer credential (expired, forged, another audience, empty, a `sub` that can't be a label) is
  401, on the catalogue too: a bad token never falls back to anonymous.
- **An unreachable issuer** is a server error (500 in the logs), not a 401.

401s carry `WWW-Authenticate: Bearer`, with `error="invalid_token"` when a token was sent. A string
that isn't a JWT is refused without asking the issuer for keys. A key set that is reachable but empty
is a 401 too (PyJWT can't tell it from an unknown key id), logged as a warning.

## Draft runs

A pipeline can run before it is published (hydrowf-studio `docs/design/draft-runs.md`): the client sends it, and
nothing is stored in the registry.

```
POST /ogc/drafts            {"pipeline": {...}}                          -> 200 its process description
POST /ogc/drafts/execution  {"pipeline": {...}, "inputs": {...},          -> 201, Location /ogc/jobs/{id}
                             "keep": [...], "memo": true}
```

- The pipeline is checked as the registry's are before they are offered: hydrowf-core's `Pipeline` model, then
  `check_pipeline` against the caller's own view of the registry (public entries and theirs). A tool, data source
  or config they can't see, or a withdrawn one, is "not a registered tool" (or data source, or config), the same
  answer as a missing one. `owner` and `visibility` are the caller's and `owner`, whatever the body says.
- Refusals: `422` with the model's first problem (`{"error": "pipeline.steps: ..."}`) or every `check_pipeline`
  problem (`{"error", "problems": [...]}`), or a body over 64 KiB ("publish it to run it"); `400` for a body that
  isn't a JSON object; `404` without a registry (resources mode); `503` when the registry can't be read.
- The run goes through pygeoapi's own execute, as process `<ns>:<name>@draft` for that request alone (it is
  never listed or described at `/processes`): the same `Prefer`, `keep`, `memo`, quota, input checks and answers
  as `/processes/{id}/execution`.
- The job records what it ran (hydrowf-core `render(draft=True)`): the label `hydrowf/draft` (the run hash's
  first 12 characters) in place of `hydrowf/version`, and the annotations `hydrowf/draft` (`run_hash`) and
  `hydrowf/draft-body` (the pipeline). Its `processID` in the job list is `<ns>:<name>@draft`; `/steps` answers
  `"draft": {"hash", "pipeline"}` in place of `"pipeline": {"id", "version"}` and plans the steps from that body,
  never from a registry pipeline that shares its id (`"pipeline": null` when the body no longer validates).
- A draft run's kept output is published, or saved as a config, through a published pipeline that runs what
  it ran: the body adds `"pipeline": {"id", "version"}`, a pipeline the caller may run whose `run_hash` is the
  job's, and `produced_by.pipeline` names it, so published data always names a permanent version. Without
  `pipeline` it is `409` ("publish the pipeline that made it first"); naming one the caller can't run (one
  published just now is offered within the registry's `ttl`) or one with another run hash is `409` too;
  `pipeline` that isn't `{id, version}`, or on a published pipeline's run, is `400`.

## Running jobs

A caller may have `connection.running_jobs` jobs running at once (5 if unset), drafts and published pipelines
alike; one more execution is `429` ("you have 5 jobs running, the most at once: ..."). A job counts until it
finishes; a job paused at the storage quota counts until it is resumed, stopped or dismissed.

## Each step's status

`GET /ogc/jobs/{id}/steps` answers `{"jobID", "steps": {<step>: <status>}}` for the caller's job, in the
pipeline's step order. OGC API - Processes reports a job as a whole; this route is hydrowf's own. The
statuses are the same words whatever runs the steps (Argo here, an HPC adapter later): `pending`,
`running`, `successful`, `failed`, `skipped`, `cached`. A step whose outputs were reused (next section but
one) is `cached`, and the answer's `"cached": {"<step>/<output>": "<id>@<version>"}` names the data source
reused for each output; a step only reused steps read from is `skipped`. A job that kept outputs (`keep` at
execute) lists them as `"kept": ["<step>/<output>", ...]`: what it may publish once it has succeeded. Any other step the runner never
started is `pending` while the job runs and `skipped` once it has finished (a step before it failed). The
plan comes from the job's pipeline in the registry; a pipeline no longer offered lists only the steps that
ran.

## Read keys for a job's outputs

Cloud-native outputs are meant to be read in place (range requests), not downloaded. A presigned link
covers one object, which is enough for a COG or a Parquet file; a Zarr store or a folder of files needs
S3 keys. `GET /ogc/jobs/{id}/credentials` gives the job's owner keys that may only **read** that job's
outputs (the keys Argo recorded, never anything the caller names) for **15 minutes**
([credentials.py](../src/hydrowf_ogc/credentials.py); design: hydrowf-core
`docs/design/formats-and-data-inputs.md`, Part D):

```json
{"access_key_id": "...", "secret_access_key": "...", "session_token": "...", "expiration": "2026-11-20T22:00:00+00:00",
 "endpoint": "http://localhost:9000", "region": "us-east-1", "bucket": "my-bucket",
 "prefixes": ["<job>/<pod>/cng/"]}
```

```python
storage_options = {"key": c["access_key_id"], "secret": c["secret_access_key"], "token": c["session_token"],
                   "client_kwargs": {"endpoint_url": c["endpoint"], "region_name": c["region"]}}
xr.open_zarr(f"s3://{c['bucket']}/{c['prefixes'][0]}timeseries/troute.zarr", storage_options=storage_options,
             consolidated=False)      # our stores have no consolidated metadata: don't look for it
```

They come from S3 STS (`AssumeRole` with a session policy: GetObject on the outputs, ListBucket only under
them). Their parent is a read-only identity, so a session can never write: on kind, the RustFS user
`hydrowf-reader` (hydrowf-deploy `local/s3-reader.sh`); on EKS, the pod's IAM role, allowed to assume a
role that may only read the bucket. Only outputs under the job's own keys (`<job>/<pod>/<output>` in this
bucket) are covered: an output Argo recorded elsewhere (a tool or a workflow editor could forge one) gets
no keys at all. Every answer of the route is `Cache-Control: no-store`, and `HEAD` is refused. Someone
else's job, a job that hasn't succeeded, or a service without a `credentials` section is `404`; an STS that
can't be reached, or refuses, is `503`. `endpoint` is the config's `credentials.endpoint`, else the
downloads endpoint; `region` is the config's (sessions can't look up a bucket's region).

## Steps that read in place (the step-key vendor)

With `credentials.steps` in the manager config, a pipeline's dataset parameters read the bucket in place:
a managed data source, or a dataset input given as one of the caller's own job outputs (checked like file
inputs: ownership and recorded type). render gives such a step an init container that trades the pod's
projected service-account token for read keys, and the tool reads with them (hydrowf-core
`docs/design/formats-and-data-inputs.md`, Part D.4):

```yaml
credentials:
  role_arn: arn:aws:iam::0:role/hydrowf-reader
  steps:
    vendor_url: http://<this service, as step pods reach it>:8001/step-keys
    init_image: curlimages/curl@sha256:...       # any image with curl, pinned
    s3_endpoint: http://minio.argo.svc:9000      # S3 as step pods reach it
```

The vendor ([stepkeys.py](../src/hydrowf_ogc/stepkeys.py)) listens on `VENDOR_PORT` (8001), which no
ingress may route. It gives keys only when every check holds:
- the token passes a TokenReview for the audience `hydrowf-vendor` only (the pod's default service-account
  token, which the tool can see, doesn't), and names a pod of the workflows' namespace whose uid matches;
- the pod's controlling owner is the Workflow its label names, by that workflow's uid;
- the workflow carries hydrowf-ogc's labels (owner, pipeline) and is still running, and the pod is the
  very pod Argo made for one step of it (the name Argo derives for the step's node, which is Pending or
  Running): a pod built to look like the step can't take that name while the real one exists;
- the keys are that step's `hydrowf/reads`, recorded by render and checked again; they last 1 hour.

Every refusal is the same `403 refused` (the reason is logged); a body that isn't a token never reaches the
API server; an API server, Argo or STS that can't be reached is `503`, which the init container retries.

**Trust boundary.** In the workflows' namespace, each of these rights would let someone get another job's
keys, and the tools' service account (`default`) holds none of them (executor and artifactgc only):
create workflows (they could write any `hydrowf/reads`), which only hydrowf-ogc does, through argo-server
with the identity behind `HYDROWF_ARGO_TOKEN`; create pods (a look-alike can't take a running step's pod
name, but could wait for one), which only Argo's controller does; `pods/exec` (into a step's init
container) and create `serviceaccounts/token`, which only cluster admins have. Nor may that account have
an IAM role (IRSA or Pod Identity) that reaches the bucket: every container in a pod shares it, the tool's
included, so Argo's artifact repository uses a key in a Secret, which Argo hands only to its own
containers. The vendor's own account needs only create TokenReviews and get pods (hydrowf-deploy). The token and the keys cross the pod network in plain HTTP: keep port 8001 reachable
only from the workflows' namespace (a NetworkPolicy), or put it behind a mesh with TLS.

## Job owners

Each run belongs to the token's `sub`: execute labels the Argo workflow `hydrowf/owner=<sub>`, the
job list shows only the caller's runs, and another caller's job (or a run from before owners, with
no label) is `404` on read, results and dismiss, as if it didn't exist. pygeoapi never passes the
request to the manager, so the service hands the owner over in a context variable
([caller.py](../src/hydrowf_ogc/caller.py)), set inside the worker thread that runs the call. A
middleware in front of pygeoapi's own Starlette app would not work: it calls the API through
`loop.run_in_executor`, which does not carry context variables into its threads. A manager reached
without an owner (e.g. under `pygeoapi serve`) refuses.

Inputs are checked too, since Argo reads them with the cluster's credentials: a file or directory
input must be an output of one of the caller's own jobs, or under a `shared_inputs` prefix of the
manager config (`[hydrofabric/]` here). A key in another bucket, or with characters other than
`A-Z a-z 0-9 . _ / -`, is `400`; any other key is `403`, and nothing is submitted. An input is one
output (`users/<sub>/runs/<job>/<step>/<output>`, below; `<job>/<pod>/<output>` for jobs from before
that layout; a `.tgz`, a file or a directory ending in `/`) or something below a
shared prefix: never a whole job, a whole step or a whole shared prefix, which would stage all of it
into one pod. An output also has a type: its run records the datatype each pipeline output was written
as (the `hydrowf/formats` annotation, hydrowf-core), and an output recorded as another datatype than the
input takes is `400` (e.g. an `ngen-cng` folder where an `ngen-run` is wanted). A file inside an output,
a shared key and an output of a run from before formats have no recorded type and are not checked.

A key may also be data: the location of a data source the caller may use (public, or their own; Data sources
below), read from the registry snapshot only when the rules above refuse the key. A location ending in `/`
takes itself and any key under it. Any other location takes its exact key; a key under it (or it with a `/`,
which Argo and read keys take as a prefix) only when the bucket says the location is a folder (a kept
directory output; `downloads` on), never for one object: an upload of `f` and `f/x` published as `f` is `f`
alone. The entry's datatype must be one the input takes (`400` otherwise). Without a registry there is no
data; before the registry was first read, or when the bucket can't be asked, the job is refused.

## Where a job's outputs go, and keeping them

Every output of a job is stored in its owner's space, by step name:
`users/<sub>/runs/<job id>/<step>/<output>/` (a `.tgz` output as `…/<output>/<output>.tgz`), so one
user's data is one prefix (hydrowf-core `render(owner=…)`, design `user-data.md`). An input from one of
the caller's jobs is one such output, under their own `users/<sub>/` with the job's `hydrowf/owner` label
theirs too; jobs from before this layout keep `<job id>/<pod>/<output>` until they expire.

The execute body may list step outputs to keep past the job, any step's, intermediate ones too:

```json
{"inputs": {...}, "keep": ["preprocess/ngen_run", "to-cng/cng"]}
```

`keep` isn't part of OGC API - Processes, and pygeoapi passes the manager only `inputs`, `outputs` and
`subscriber`, so the service reads it from the body itself and carries it with the caller
([caller.py](../src/hydrowf_ogc/caller.py)). At most 64 names; one that isn't `<step>/<output>` of a file
or directory output is `400`, and nothing runs. A kept output is never collected (artifact GC `Never`),
not even when the job is dismissed or expires; an intermediate output nobody kept goes as soon as the job
completes; a pipeline output goes with the job, as before. The run records every step output's datatype
(`hydrowf/step-formats`), so a kept intermediate output is an input of the type it was written as.
Publishing a kept output as a data source is the next section; deleting one comes later (design `user-data.md` 6.4).

## Reusing earlier outputs (memoization)

A tool marked `memoizable` gives the same bytes for the same inputs (hydrowf-core design `user-data.md` 8), so
a run may reuse an earlier output instead of running the step again. Every run records each memoizable step's
memo key (`hydrowf/step-keys`): the tool, its inputs and the datatypes it writes. An `s3://` input counts by
the `produced_by` of the live data source that holds it, read from the registry at execute. One that only data the
platform hosts holds (a data source under `platform/<ns>/<name>/<version>/` that no run wrote, such as a registered
hydrofabric) counts as that data source's id@version, the key a data block naming it gives: a link and a block share
reuse. One no such data source holds (an upload, a shared input, a user's own data under `users/`, which its owner
could write over), or any while the registry can't be read, leaves the step keyless, and every step that reads its
outputs: they always run.

With a registry, a step is reused when a data source the caller may use, read from the registry at execute
(withdrawn ones are never used), was published from an output written under the step's key: the same
`produced_by.key` and output, of the datatype the step writes there, kept under its owner's
`users/<sub>/runs/<that job>/`. The caller's own come first, then public ones, then by id and newest version.
Only kept and published outputs are reused, so a hit never depends on another job's lifetime. A step is reused
only when every output the run needs from it (a pipeline output, a kept one, another step's input) has one; the
steps after it read the reused entries where they are, someone else's `users/<sub>/runs/` too (staged with the
cluster's credentials, or read in place with the step's read keys, as any data source). A step that only reused
steps read from isn't run either, unless one of its outputs is a pipeline output or kept; a run with every step
reused runs no pod: it is done at once.

`"memo": false` in the execute body runs every step (the keys are still recorded):

```json
{"inputs": {...}, "memo": false}
```

A `memo` that isn't `true` or `false` is `400`, and nothing runs. A registry that can't be read at execute
runs every step (logged), unless a step names a data source: that is still `503`.

A reused pipeline output's result is `{"data": "<id>@<version>", ...}` with the entry's own links (and STAC
`item`, typed by the entry's datatype). Results look the entry up in the caller's registry snapshot (up to `ttl`
old), and in the registry itself when the snapshot doesn't hold it yet: a run reuses data published a moment ago,
since execute reads the registry now. An entry withdrawn since says so in `error` once the snapshot has caught up.
`GET /ogc/jobs/{id}/credentials` covers only the
outputs the job wrote; read keys for a reused one come with its data
(`GET /ogc/data/{ns}/{name}/{version}/credentials`, named in the job's steps under `cached`).

Publishing a kept output records its step's memo key in `produced_by.key`, so later runs can reuse it, when the
run's pipeline (as the registry offers it) runs a memoizable tool at that step. The key itself comes from the
workflow's `hydrowf/step-keys` annotation: like `hydrowf/reads`, which the step-key vendor issues read keys for,
it is trusted as written, so whoever may edit workflows in the cluster (this service, and cluster admins) is
inside the trust boundary. A forged key would let published bytes stand in for that step in other users' runs.

A tool is memoizable when its entry says `memoizable: true`. An entry version never changes, so marking one is a
new version (and a new version of each pipeline using it), and its image must be pinned by digest (nothing checks
it yet): the key names the tool by id@version, trusting its image not to change. A tool that writes the run's id
(`{run}`) into its output can't be one, so nothing downstream of that output has a key either.

## Publishing a kept output

`POST /ogc/jobs/{id}/outputs/{step}/{output}/publish` (a bearer token; the caller's own job) makes a kept
output a data source of the caller's in hydrowf-registry
([publish.py](../src/hydrowf_ogc/publish.py), `ArgoManager.publish_output`):

```json
{"id": "alice/my-basin-run", "version": "1.0.0", "title": "My basin run", "visibility": "public"}
```

Public data says when it is (hydrowf-registry refuses it otherwise: the STAC catalog finds it by time). Without
`extent.start_datetime`/`end_datetime` in the body, the output's manifest (its datatype's `item_from`, read with
`downloads`) gives the period, and its `bbox` unless the body gives one: they become the entry's `extent`. No
period either way is `422`; a bucket that can't be read, `503`.

The body names it (`id`, `version`, `title`, `description`, `visibility`, `extent`, and for a draft run's output
`pipeline`: see Draft runs; anything else is `400`).
Everything else comes from the run, never from the client: its `type` is what the step wrote
(`hydrowf/step-formats`), its `location` is the output's own key, and `produced_by` is this job step. No bytes
are copied: nothing writes a finished step's keys again. The registry gets it with the caller's token (whose it
is: the namespace and the `users/<sub>/` location rules) and this service's own (a Keycloak client-credentials
token of its service account, realm role `produced-by-writer`, in `X-Hydrowf-Service-Token`): only this
service may set `produced_by`. `201` and the stored entry; an output the job didn't keep, a step that didn't
write it, or someone else's job is `404`; an entry hydrowf-core refuses is `422`. Of the registry's refusals,
`403`, `409` and `422` pass through as it said them (its JSON problem; logged too, since a `403` can also
mean this service's client lacks `produced-by-writer` or isn't the registry's `HYDROWF_OGC_CLIENT_ID`). A
registry `401` (this service's token) drops the token and is retried once with a new one. An unreachable or
slow registry or Keycloak (connecting bounded per step, then each exchange cut at 15 s), or a second `401`,
is a generic `503`; any other registry answer is a generic `502`, logged with what the registry said.

Config, under `server.manager.connection` (with `registry`):

```yaml
publish: {client_id: hydrowf-ogc}       # token_url defaults to HYDROWF_OIDC_ISSUER's token endpoint
```

with the client's secret in `HYDROWF_OGC_CLIENT_SECRET`. In Keycloak: a confidential client `hydrowf-ogc`
with service accounts on, the realm role `produced-by-writer` in its service-account roles, and the
`hydrowf-api` audience; hydrowf-registry runs with `HYDROWF_OGC_CLIENT_ID=hydrowf-ogc`.

### Saving a file output as a config

`POST /ogc/jobs/{id}/outputs/{step}/{output}/config` (a bearer token; the caller's own job) saves a small file a
step wrote as a config of the caller's (`ArgoManager.save_output_as_config`; hydrowf-core design
realization-builder.md 4), e.g. a realization a tool built:

```json
{"id": "alice/my-realization", "version": "0.1.0", "title": "SLoTH, NOM, CFE",
 "schema": "hydrowf/ngen-realization@2.0.0"}
```

The body names it and picks its schema (`id`, `version`, `title`, `description`, `visibility`, `schema` as
`<id>@<version>`; anything else is `400`). Its value is the file's, read as a config upload is (JSON or YAML, one
object, at most 256 KiB) and copied into the entry, so the output needn't be kept: it must only still be in the
bucket (a pipeline output stays until the job is deleted; an intermediate one nobody kept goes when the run
completes). `produced_by` is this job step, without a memo key (configs are never reused), set by this service
as for a kept output. The registry checks the value against the schema. `201` and the stored entry; someone
else's job, a step that didn't write it, or an output gone is `404`; a directory output, a file over 256 KiB or
one that isn't a config's value is `400`; an entry hydrowf-core refuses is `422`; the registry's `403`, `409`
and `422` pass through, as for publishing. It needs both `publish` and `downloads` (reading the file);
without either it answers `404`.

## Data sources

What the registry holds as data, for reading ([data.py](../src/hydrowf_ogc/data.py), hydrowf-core design
`user-data.md` 6.5, 7.1). It all comes from the registry snapshot /ogc already reads for the caller: public entries
for anyone, and with a token the caller's own. Someone else's private data, and a withdrawn version, are never in
it: `404`, as missing data is.

| Route | Answer |
|---|---|
| `GET /ogc/datatypes` | the datatypes the caller may use |
| `GET /ogc/data[?type=<datatype id>&owner=me]` | data sources the caller may use, by id and version: id, version, title, type, owner, visibility, whether it is kept here (`hosted`) and if so its `s3://<bucket>/<location>` (`s3`: what a run's file or directory input takes), a link to it and, for public data, to its STAC Item (`rel: item`) (`owner=me` needs a token: `401`; any other `owner` is `400`) |
| `GET /ogc/data/{ns}/{name}/{version}` | the entry as published, and for one kept here (with `downloads` on) its `files`: path, size and a link each (at most 1000, then `truncated`; `null` when the bucket can't be read) |
| `GET /ogc/data/{ns}/{name}/{version}/files/{path}` | a `302` to a presigned GET of that file, `no-store`: the address is stable (catalog links don't expire), the signed one isn't |
| `GET /ogc/data/{ns}/{name}/{version}/credentials` | read keys for its location (as for a job's outputs), `no-store`; a token needed, even for public data, and `downloads` on (to tell an object from a folder) |

A `location` ending in `/` is a folder. Any other is the object of that exact key when there is one (an upload
published with `file`: an upload holding both `f` and `f/x` published as `f` is `f` alone), else the folder under
it (a kept directory output); the bucket is asked once per id@version. A tool's own file names are listed as
they are and linked escaped; a path with an empty, `.` or `..` part is `404`. External data (`url`) and Iceberg
tables have no files or keys here (`404`). Without a registry (`registry` unset), there are no data sources
(`404`); an unreachable registry, or bucket for files and keys, is `503`.

## The STAC catalog

A STAC API (core, collections, OGC API Features, item search) under `/ogc/stac`
([catalog.py](../src/hydrowf_ogc/catalog.py), hydrowf-core design `user-data.md` 7.2), built from the registry
snapshot /ogc already reads: public data for anyone, and with a token the caller's own. Point
[STAC Browser](https://github.com/radiantearth/stac-browser) at it: every `/ogc/stac` answer, 401s and errors
included, carries `Access-Control-Allow-Origin: *`, and every `/ogc/stac` route answers `OPTIONS` (the preflight a
browser sends before any request with a token). No cookies are involved, so no credentials are allowed: a page can
only send a token it already holds. An answer read with a token is `Cache-Control: private, no-store`.
The files an asset links to (`/ogc/data/{ns}/{name}/{version}/files/{path}`, a 302 to a presigned GET) answer the
same way, so STAC Browser can draw a COG; the bucket must allow the page too (hydrowf-deploy `s3-writer.sh`: the
CORS rule `catalog-reads`).

| STAC | hydrowf |
|---|---|
| Catalog `/ogc/stac` | the platform: its conformance, a `child` per Collection, search links |
| Collection `<ns>:<name>` | a datatype with Items; its extent is theirs (union of bboxes, earliest start to latest end) |
| Item `<ns>:<name>@<version>` | a data source with a time: its manifest's period, else its `extent`'s |
| Assets | a hosted entry's manifest outputs (else its first 100 files, `hydrowf:files_truncated` past them; a one-object entry that file), linked through `/ogc/data/{id}/{version}/files/{path}`, a Zarr store by its `s3://` address, the manifest as `metadata`; external data its URL as given, never fetched (`hydrowf:storage: s3` for an `s3://` one) |

Item properties: `title`, `description`, `start_datetime`/`end_datetime` (and `datetime` when they are one
instant), `hydrowf:owner`, `hydrowf:type` (the datatype id@version), `hydrowf:hosted`, `hydrowf:produced_by` for a
kept output (without its `configs`), and `hydrowf:configs` (id@version each) when its run used configs: every
config of the run, in steps run or reused, not only those before the output. Data without a time (private data may have none; public data published before hydrowf-registry asked
for one) and Iceberg tables are not Items; they stay in `/ogc/data`.

Search (`GET` with query parameters, or `POST` with a JSON body): `bbox` (`west,south,east,north` WGS84, or 3D
with the heights ignored; west > east crosses the antimeridian; Items without one don't match) or `intersects` (a
GeoJSON geometry, matched by the box around it: approximate for shapes that aren't boxes), `datetime` (an instant,
`start/end`, `../end` or `start/..`; RFC 3339 with a zone), `collections`, `ids`, `limit` (10 by default; above
1000 it is 1000), `token` (from a `next` link: a GET's repeats the query, a POST's carries the body to send again).
Each page has a `self` link. Anything else is `400`; `/collections/{id}/items` takes the same but `collections`
and `ids`. It runs in memory over the caller's Items. An entry whose Item can't be built (a time UTC can't say) is
logged and left out, never the catalog.

What a hosted entry holds is asked of the bucket once per version and kept (4096 versions, least recently used
dropped): from its manifest (the datatype's `item_from`) its period, place and outputs, else its files; never the
whole manifest. A bucket that can't be read (unreachable, or a 5xx) serves Items from their `extent`, without
assets, and the bucket is left alone for 30 seconds; a refusal of one entry's keys (a 4xx), or a location not
there yet, leaves only that entry alone for 30 seconds. Without `downloads`, hosted Items have no assets. The landing page's `service-doc` is
this section.

## Uploads

A user puts their own data in their space and publishes it as a data source of theirs
([uploads.py](../src/hydrowf_ogc/uploads.py), hydrowf-core design `user-data.md` 5):

1. `POST /ogc/data/uploads` (a bearer token): `201` with an `upload_id`, the `bucket`, the `prefix`
   `uploads/<sub>/<upload id>/`, the S3 `endpoint` and `region`, and STS keys that may only put (multipart
   too), get and list under that prefix, for 15 minutes; `Cache-Control: no-store` on every answer that
   carries keys.
2. The client writes there with any S3 client: one file, or many objects (a Zarr store, Parquet files).
   Object names are plain keys (letters, digits, `-`, `_`, `.`, `/`; no empty, `.` or `..` part): publishing
   refuses an upload holding any other name (`400`), since each name becomes part of a published key.
   An upload not published is deleted by the bucket at least a day after it was written (hydrowf-deploy's
   expiry rule on `uploads/`, which also aborts multipart uploads left incomplete; S3 counts from the next
   midnight UTC): publish within a day.
3. `POST /ogc/data/uploads/{upload id}/publish` names the entry:

   ```json
   {"id": "alice/my-region", "version": "1.0.0", "title": "My region", "file": "region.gpkg",
    "type": {"id": "hydrowf/hydrofabric-gpkg", "version": "1.0.0"}, "visibility": "public"}
   ```

   (`id`, `version`, `title`, `type`, and optionally `description`, `visibility`, `extent`, `file`, `for`;
   anything else is `400`). The service sets the `location`, `users/<sub>/data/<ns>/<name>/<version>/<copy id>/`
   plus `file` when given (one uploaded object; without it the entry is the whole folder), checks the entry with
   hydrowf-core (`422` before anything is copied), copies the upload there server-side, publishes it to
   hydrowf-registry with the caller's token, and deletes the upload: `201` and the stored entry.

   Public data says when it is: without `extent.start_datetime`/`end_datetime`, the published copy's manifest
   (its datatype's `item_from`, when the entry is the whole upload, not one `file`) gives the period, and its
   `bbox` unless the request gives one. No period either way is `422`, and the copy is removed before the
   registry is asked. A manifest has the shape tools write ([stac.py](../src/hydrowf_ogc/stac.py)), at least:

   ```json
   {"manifest_version": "0.2", "start_datetime": "2021-01-01T00:00:00Z", "end_datetime": "2021-06-30T00:00:00Z",
    "bbox": [-71.3, 44.9, -70.9, 45.2], "outputs": [{"path": "region.zarr", "format": "zarr"}]}
   ```

The copy is what makes publishing final: upload keys can't be revoked and still write for up to 15 minutes, and no key
covers `data/` or `platform/`. An upload id that isn't the caller's (their prefix is empty) or an empty upload is
`404`, and so, usually, is one already published: not when its removal failed (logged; the entry stands), when the
client wrote to it again with keys still valid, or for two publishes at once, each of which then makes its own entry.
A copy that fails is removed and the answer is `503`. A registry refusal (`4xx`) removes the copy and keeps the
upload, so the client can fix the request and publish again (the refusals map as for publishing a kept output).
After a `502` or `503` from the registry, or an unexpected error, the copy is kept and logged: the registry may
have stored the entry with its answer lost, and its location must still name bytes (the design removed the copy
here; an entry naming nothing can't be repaired, since versions are immutable). Publishing copies one object at a
time within the request; Content-Type and metadata are kept (checked on kind, multipart copies too).

**Platform data**: `"for": "platform"` publishes to `platform/<ns>/<name>/<version>/<copy id>/` instead, for callers
whose token names the `tool-authors` group (`403` otherwise, before anything is read); the registry checks again.
The upload itself is the same either way, so `for` is the publish request's (the design put it on the upload).

Config, under `server.manager.connection` (with `registry` and `publish`: uploads are published):

```yaml
uploads:
  role_arn: arn:aws:iam::0:role/hydrowf-writer   # the writer role (RustFS takes any ARN)
  s3_endpoint: http://localhost:9000             # where this service lists and copies (or HYDROWF_S3_INTERNAL_ENDPOINT)
  # sts_endpoint, endpoint (what clients write to; default: downloads' endpoint), duration, region
```

The writer's keys: `HYDROWF_S3_WRITER_ACCESS_KEY` / `_SECRET_KEY` (hydrowf-deploy `local/s3-writer.sh`), or the
pod's role on EKS. Both the keys and the copies come from it, never the bucket's admin key. Its policy pins `<sub>`
to a UUID's shape (IAM's `*` spans `/`, so `users/*/data/*` would match a `data` folder inside any job output;
with 36 `?`, `/data/` must begin at the key's 42nd character, out of every `runs/` key's reach while subs carry no
`/` and job ids are UUIDs), so uploads need a token whose `sub` is a UUID, as Keycloak's user ids are: any other
is `403` at both routes.

## Storage quota

Each user's storage is everything under `users/<sub>/`, job outputs (`runs/`) and published uploads (`data/`),
and their uploads in progress (`uploads/<sub>/`), listed with the reader keys (`downloads`) and summed, kept per user for a minute
([quota.py](../src/hydrowf_ogc/quota.py), hydrowf-core design `user-data.md` 6.3). `platform/` has no quota.

```yaml
quota: {gb: 50, pause_days: 2, check_seconds: 30}   # under server.manager.connection; needs `downloads`
```

- `GET /ogc/data/usage` (a bearer token): `{runs, data, uploads, other, total, quota}` in bytes (`quota` is
  `null` without the section; `404` without `downloads`, `503` when the bucket can't be listed).
- At the quota, new upload keys and executions are `413` with the usage (`"you're using 50.2 of 50 GB (runs
  41.0 GB, data 9.2 GB, uploads 0.0 GB)"`); publishing an upload is `413` only past it (the upload is counted
  already: publishing moves it to `data/`), and never for `{"for": "platform"}`. Publishing a kept output adds
  no bytes and isn't refused.
- A bucket that can't be listed refuses them (`503`): never a run past the quota.
- Deleting data, dismissing a job and publishing an upload forget the caller's kept usage, so the next check
  lists again (a dismissed job's outputs count until Argo's artifact GC removes them); publishing an upload checks
  a fresh listing, since the upload was written after any kept one. `Cache-Control: private, no-store` on the
  usage answer.

**Running jobs pause at the quota** ([pause.py](../src/hydrowf_ogc/pause.py)); no data is deleted to make room.
A step can write past the quota, so every `check_seconds` (30) the service lists the running jobs and, for each
owner with one not yet paused, reads their usage (up to a minute old): at or over the quota, each of their
running jobs is suspended in Argo. The step at work finishes and uploads; no new step starts; nothing is
collected.

- `GET /ogc/jobs/{id}`: still `running`, its `message` says `"pausing at your storage quota: …"` while the step
  at work finishes, then `"paused at your storage quota: delete data, then resume the job; it is stopped if
  still paused at <until>"`. `GET /ogc/jobs/{id}/steps` adds `"paused": {"since", "until"}` (`null` until the
  step at work finishes).
- `POST /ogc/jobs/{id}/resume` (a bearer token, the owner's job): `200 {"jobID", "status": "running"}`, the job
  carries on at its next step, nothing rerun. `409` if it isn't paused, `413` with the usage while the owner is
  still at the quota (listed afresh), `503` when the bucket can't be listed, `404` for a job not theirs.
- A job paused `pause_days` (2) since it went idle (core's `RunStatus.paused_since`) is stopped: `failed`, with
  `"stopped: paused 2 days at your storage quota (its kept outputs stay)"`; its other outputs go as for any
  finished job. Stop is used for nothing else here (dismissing a job terminates it).
- Each replica runs the check; pausing a paused job or stopping a stopped one changes nothing. A usage kept as
  "at the quota" is listed afresh before anything is paused (it may predate a resume another replica allowed).
  A bucket that can't be listed pauses nothing (checked again next time).

## Deleting data

What hydrowf-ogc decides here is never read from the registry snapshot (up to `ttl` old, and kept while the
registry can't be reached): the registry is asked now, with the caller's token, and a registry or bucket that can't
answer is `503` with nothing deleted ([deletes.py](../src/hydrowf_ogc/deletes.py), hydrowf-core design
`user-data.md` 6.4). Keys are listed with the reader (`downloads`) and deleted with the writer (`uploads`, which
may delete job outputs and nothing else there, hydrowf-deploy), so both routes need `registry`, `uploads` and
`downloads`: `404` otherwise.

- `DELETE /ogc/data/{ns}/{name}/{version}`: the entry as the registry stored it (a withdrawn one too), then the
  registry withdraws it: it alone decides who may (the namespace's owners who may publish where its bytes are),
  and its `403`, `404`, `409` and `422` pass through as it said them. Then its bytes go:
  - uploaded or platform data: its version's whole folder (`users/<sub>/data/<ns>/<name>/<version>/`,
    `platform/<ns>/<name>/<version>/`): a version is immutable, so the folder is that version's alone, and a
    copy kept after a lost registry answer goes with it; one uploaded beside an entry's `file` too;
  - a kept output: the output (its key, and keys under it), unless another live entry of the caller's covers
    it: the bytes stay, and `kept_for` names it;
  - external data and Iceberg tables: nothing of ours;
  - a location under someone else's `users/<sub>/`, platform data for a caller not in `tool-authors`, or a
    body naming another id or version than asked is `502` (logged), before the withdraw: nothing changes;
  - a kept output whose job still runs is `409`, before the withdraw, as for the output route.

  A run whose pipeline names the version (`{data: {id, version}}`) is then `410` ("data X@v was withdrawn by
  its owner"), checked on the registry now at each execute that names data, never only on the snapshot
  (`503` when it can't be read).

  `200 {id, version, deleted, kept_for}`, `deleted` counting keys. A bucket failure after the withdraw is `503`:
  some keys may be gone, and asking again withdraws again (no change) and finishes.
- `DELETE /ogc/jobs/{id}/outputs/{step}/{output}`: the caller's kept output (`keep`) of their finished job (`409`
  while it runs: a later step may read it), unless a live data source of theirs covers it (`409` naming it: delete
  that instead). `200 {job, output, deleted}`. An output of a job from before `users/<sub>/runs/` is `404`: the
  writer can't delete it. Publishing it afterwards is `404`: publish checks the output is
  still in the bucket (with `downloads` on).

## Dismissing a job

`DELETE /ogc/jobs/{id}` answers 200 at once; the job goes away shortly after. A running job is
terminated first (its pods stop), then deleted; Argo removes its outputs (artifact GC) and then the
workflow. On kind, a job dismissed while running was gone, outputs included, in about 35-45 s. Until
then it still reads as the caller's job; poll until `GET /ogc/jobs/{id}` is 404 to be sure.

## Retention

A finished job is kept for `connection.retention.days` (30 if unset), then Argo deletes its workflow
(`ttlStrategy`). Deleting a workflow deletes its outputs and archived logs from the bucket too
(`artifactGC: OnWorkflowDeletion`, which runs a small Argo pod), so expiry and `DELETE /ogc/jobs/{id}`
both free the space; outputs the job kept (above) stay, and intermediate ones it didn't went when it
completed. The clock starts when a job finishes, so a running job is never expired;
an *input* it takes from another of the caller's jobs can be, though (see Known gaps).
Workflows submitted before this have neither setting; remove them, and their `<job id>/` keys,
by hand.

On a new cluster, the cleanup pod needs what Argo's quick-start gives the `default` service account
in kind: a Role on `workflowartifactgctasks` (`list`, `watch`) and `workflowartifactgctasks/status`
(`patch`) bound to the workflows' service account, and S3 delete rights through the artifact
repository's credentials (or the workload identity, when there are no keys). If the cleanup fails,
the workflow stays, being deleted (`ArtifactGCError` in its conditions), and still shows in the job
list: fix the cause, then remove its `workflows.argoproj.io/artifact-gc` finalizer and delete the
`<job id>/` keys by hand. `forceFinalizerRemoval` is left off on purpose, so a failed cleanup is
seen rather than leaving files behind unnoticed.

## Resources

Each step reserves its tool's `cpu` and `ram_mb` (requests), and its memory is capped there
(limits): a step that outgrows `ram_mb` is OOMKilled and fails alone, instead of running the node
out of memory under other users' steps. CPU is not capped, so a step may use idle cores; when cores
are short, Kubernetes shares them by request. If a step is OOMKilled, publish a new version of its tool with a
higher `ram_mb`.

Peaks measured on kind (calibration of gage-01031510, 2 years, 3 iterations; cgroup `memory.peak`,
so lower bounds for bigger domains):

| Step | Peak | Limit (`ram_mb`) |
|---|---|---|
| preprocess | 2827 MiB | 16384 MiB |
| calibrate | 1723 MiB | 4096 MiB |
| run | 887 MiB | 2048 MiB |
| to-cng | 1430 MiB | 2048 MiB |

## Bearer tokens (Keycloak)

Set `HYDROWF_OIDC_ISSUER` (the realm URL, e.g. `https://<keycloak>/realms/hydrowf`) and
`HYDROWF_OIDC_AUDIENCE` (`hydrowf-api`); an issuer without an audience stops the service at startup.
[hydrowf_core.auth](https://github.com/Aquaveo/hydrowf-core/blob/main/src/hydrowf_core/auth.py) checks the RS256 signature against the realm's keys
(found through OIDC discovery, re-read every 5 minutes), and `iss`, `aud`, `exp` and `sub`, allowing
30 s of clock skew. The keys are fetched on the first token, in a worker thread like the rest of the
request.

Realm rules:

- `hydrowf-api` is an API-only client nobody logs in through, so ID tokens never carry its audience.
- Every client that calls `/ogc` needs an **audience mapper** adding `hydrowf-api` to its access
  tokens; without it Keycloak's tokens carry only `account` and get 401.

Users log in to Keycloak through the CIROH portal as an upstream identity provider; Keycloak issues
the tokens `/ogc` checks, so `/ogc` never calls another cluster per request.

## Verified on kind

The service image (Python 3.12, pygeoapi 0.24.0, Starlette 1.10.0, uvicorn 0.54.0), Keycloak 26.0.7
tokens for two clients A and B (client credentials, audience mapper):

| Request | Answer |
|---|---|
| anonymous `GET /ogc`, `/ogc/processes`, `/ogc/processes/hydrowf:ngiab-simulation` | 200; every link carries `PYGEOAPI_SERVER_URL` |
| anonymous `GET /ogc/jobs` | 401, `WWW-Authenticate: Bearer` |
| `GET /ogc/jobs` or `/ogc/processes` with a garbage bearer token | 401 each |
| `GET /ogc/processes` with `Authorization: Basic …` | 200 |
| `POST /ogc/processes` | 405 |
| A executes with the shared hydrofabric | 201; A sees and lists the job, B doesn't list it |
| B `GET`, `GET …/results`, `DELETE` on A's job | 404 each |
| B executes with an output of A's job as an input | 403 |
| A executes with `{{workflow.name}}` as the feature | 400 |
| A `GET …/results` of a finished job | 200; presigned links |
| A `GET …/credentials` of a finished job (B: the same job) | 200, `no-store`, keys scoped to its 2 outputs, 15 min (B: 404) |
| xarray + s3fs with only those keys | opens `timeseries/troute.zarr` in place and reads it; listing another prefix or the bucket, and writing, are denied |
| A `DELETE` on A's job while its first step runs | 200; the workflow is terminated, then gone in about 35 s, 0 objects left |
| `/ogc/openapi` | `servers` names the running `PYGEOAPI_SERVER_URL` |
| anonymous `POST …/execution` with a 2 MB body | 401 (refused before the body is read) |
| `POST …/execution` with a token: a 2 MB body, chunked or not / a 2 MB chunked body declaring `Content-Length: 10` | 413 / 413 |
| anonymous `GET /ogc/processes` with a 3 MB chunked body | 200, the body never read |
| anonymous `GET /ogc/jobs?f=bogus` | 401 (authentication before the format check) |
| a garbage bearer token / no token | `WWW-Authenticate: Bearer error="invalid_token"` / `Bearer` |

Verified earlier through the Tethys portal, with the same manager code:

| Request | Answer |
|---|---|
| `GET /ogc/jobs/{id}` | accepted, running, successful, following the workflow's phase |
| B executes with `hydrofabric/../<A's job>/…`, or a key with `{{…}}` | 400, nothing submitted |
| B executes with `s3://other-bucket/hydrofabric/…` | 400 |
| execute (`retention: {days: 30}`) | `ttlStrategy.secondsAfterCompletion: 2592000` and `artifactGC: OnWorkflowDeletion` |
| `DELETE` on a finished job with 4 objects under `<job id>/` | the workflow and all 4 objects are gone |
| calibration with memory limits on every step | succeeded in 16 min; no step OOMKilled |
| a workflow with `secondsAfterCompletion: 15` (probe) | deleted by Argo about 40 s after it finished, its objects with it |

User data, end to end (2026-12-02): hydrowf-registry seeded afresh from `registry/entries.yaml`, the bucket's
uploads expiry rule set (hydrowf-deploy `s3-writer.sh`), clients A (`tool-authors`) and B:

| Request | Answer |
|---|---|
| A executes `ngiab-simulation` 0.2.0 keeping `to-cng/cng` | succeeded in 2.5 min; the intermediate `preprocess/` is gone, `run/` and `to-cng/cng/` (143 objects) are there |
| A publishes `to-cng/cng` public | 201; `hydrowf/ngen-cng@2.0.0` at the output's own key (`…/to-cng/cng/`), its period and bbox from the output's manifest |
| A dismisses the job | 200; the workflow and the unkept `run/` are gone, the kept 143 objects stay |
| B `GET /data`, `/data/{entry}` | A's public entry, with its files and links |
| anonymous `/stac/search` by `ids`, by `bbox` + `datetime`, by `collections` | A's Item (`<ns>:<name>@<version>`); not for a `bbox` elsewhere |
| B executes `ngiab-rerun` with A's entry's location as `cng` | succeeded in 50 s |
| B starts an upload, writes, publishes it with `file` | keys for `uploads/<sub>/<id>/` only (another user's upload and `data/` refused); the object carries the `uploads-expire` expiry date; the copy under `users/<sub>/data/…`, nothing left under the upload; A gets 404 on it, it isn't in the anonymous catalog |
| B leaves an upload unpublished | `/data/usage` counts it under `uploads` once its minute's cache is gone |
| A deletes the entry | 200, 143 keys deleted; within the snapshot's `ttl` B still sees it and a run on it is accepted, then fails staging (Known gaps); after it, B's run is 403 and the catalog drops it |
| quota 1 KB: B (1.9 MB) / A (nothing) | 413 with the usage on upload keys and execute / 201 |

## Known gaps

- **A paused job's clock can start early.** Argo records no time for a suspend: the clock starts when the job
  went idle. A job that waited in Argo's queue (no step started) counts from its creation, so one queued over
  `pause_days` is stopped at the next check after it is paused. Argo can't say who suspended a job either: with
  a quota, an owner may resume a job an operator suspended (without one, resume refuses every job).
- **The quota never deletes.** Over it, a user deletes data or jobs themselves, and their running jobs pause until
  they resume them (or are stopped after `pause_days`). A step can end past the quota: sizes are only known once it
  uploads, and the check runs every `check_seconds`. Upload keys don't bound an upload's size,
  so one upload can pass the quota; it is counted once written, and publishing it is then refused until the
  uploads expiry rule removes it. Usage is a listing of the user's whole space: a minute old at most, and one
  request per 1000 objects when it is read again.
- **A dismissed job's kept outputs can't be deleted by route.** Unpublished, they are reached through the job,
  which is gone; they stay until an operator removes them (or quota sweeps come).
- **A withdrawn data version is still listed** (`/data`, and accepted as an `s3://` input whose staging then
  fails, its bytes gone; a pipeline naming it is refused at once) until the next registry snapshot (up to `ttl`), and for as long as the registry can't be reached,
  since the last snapshot is served then.
- **A publish racing a delete.** An output published between a delete's registry check and its delete (either
  route; or deleted between publish's bucket check and the registry storing it) loses its bytes: the entry then
  names nothing.
- **Job results read their manifest with their own reader** (`item_for`), not `stac.read_manifest` as the publish
  paths do; moving it over is a follow-up.
- **A copy kept after an unknown registry answer** stays in `data/` if the registry stored nothing; it is
  logged with its prefix for an operator (a sweep against the registry is a follow-up).
- **Uploads: no expiry yet.** An upload counts against the quota, and one never published stays until the uploads expiry rule comes (with `AbortIncompleteMultipartUpload` for parts left behind). Publishing
  copies at most 10 000 objects; a bigger Zarr store is a follow-up.
- **The catalog searches in memory** over every Item the caller may see, built per request from the snapshot.
  What a hosted version holds is kept for up to 4096 versions; past that, every request reads them all from the
  bucket again (each request walks every version in the same order, which no cache of fewer survives): a cliff,
  not a slope, and a STAC database (pgstac) is the way on. No `sortby`, `fields`
  or `filter` (CQL2) yet, and `intersects` matches by bounding box.
- **A period UTC can't say** (e.g. year 1 at +01:00) is accepted by the registry; such an entry is left out of the
  catalog. Refusing it at publish is a hydrowf-registry follow-up.
- **Publishing sends no memo key yet.** `produced_by` names the job step only; the key memoization will
  match on (the step's tool and inputs, `user-data.md` 8) comes with memoization.
- **Groups and admins.** A caller sees only their own jobs; sharing with a Keycloak group, or an
  admin who sees everyone's, comes with the authorization work.
- **Group-visible pipelines.** The registry shows a caller their own entries and public ones; a
  pipeline shared with a Keycloak group isn't offered to the group's members yet.
- **The step plan comes from the registry.** `/jobs/{id}/steps` lists unstarted steps from the
  pipeline the registry offers; taking it from the run itself (hydrowf-core's `plan(wf)`) needs a core change.
- **New pipelines wait up to `ttl`** (60 s by default) to appear, and the OpenAPI document lists the
  processes of the moment the service started.
- **`<id>` follows the latest version.** A caller who read `ngiab-simulation`'s description and then
  executes it may run a newer version published in between; each run records the version it ran (the
  workflow's `hydrowf/version` label). Pin `<id>@<version>` to be exact.
- **A job's `processID` is the pipeline id**, not the `<id>@<version>` it was started with; the version
  is in the workflow's `hydrowf/version` label.
- **The baked-in config is kind's.** A cluster that forgets to mount its own runs against
  `localhost` with TLS checks off; the new cluster's config and manifests (hydrowf-deploy) mount theirs.
- **Base images are pinned by tag**, not digest; pin them when CI builds this image.
- **Items live in job results only.** There is no STAC catalog or search yet: an Item is reached through
  its job, and only by the job's owner. Its download links expire like the others; its `s3`
  alternates last until the job is deleted. A bbox that crosses the antimeridian is refused.
- **Read keys are verified on RustFS (kind), not yet on AWS S3.** A session may list only under the job's
  outputs, and S3 answers a read of a *missing* key with 404 only to callers that may list the bucket; AWS
  may answer 403 instead, which s3fs and Zarr treat as an error, not as "missing". Zarr leaves empty chunks
  out. Test a sparse Zarr (and `consolidated=False`) on real S3 before EKS relies on this.
- **Runs from before formats follow the datatype's latest version.** A run records the datatype
  version of each output (`hydrowf/formats`), and its Item follows that version. Older runs, and runs
  whose recorded version is no longer offered, use the latest STAC version of the datatype instead.
- **Inputs are job outputs, shared data or data sources** (`{data: …}`, published uploads among them); a deleted
  or expired job's outputs can no longer be passed as inputs.
- **An input can expire before it is read.** Argo fetches a step's inputs when its pod starts, which
  can be much later than the submit. If the job that made an input reaches `retention.days` in
  between, the step fails to load it. The planned quota keeps the jobs a running job reads.
- **Workflows from before owners** have no `hydrowf/owner` label: nobody can see or dismiss them
  through `/ogc`. Remove them with `argo delete` or a TTL.
- **CORS.** A browser client on another origin needs CORS headers on `/ogc` first; a preflight
  `OPTIONS` is 405 today.

## Deploying

The Kubernetes manifests (Deployment, Service, the `/ogc` ingress path, the OIDC and S3 settings as
a Secret) belong in hydrowf-deploy, with the new cluster.
