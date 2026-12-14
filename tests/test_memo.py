"""Memoization at execute (hydrowf-core design user-data.md 8): every run records its steps' memo keys, and a step
whose key a live data source was written under is reused, not run. The pipelines here are small ones of their own:
split a text, count its parts, and plot the counts (not memoizable)."""
import json

import pytest
from test_app import token
from test_caller_pipelines import TokenRegistry
from test_manager import ME, MINE, SOMEONE
from test_publish import FakePublisher
from test_user_space import StepRuntime

from hydrowf_core.adapters.argo_runtime import RunStatus
from hydrowf_ogc import caller
from hydrowf_ogc.app import BadExecution, memo_from
from hydrowf_ogc.manager import ArgoManager, CredentialsUnavailable, Unpublishable

WORDS = {"kind": "datatype", "id": "hydrowf/words", "version": "1.0.0", "title": "Words",
         "storage": {"driver": "stac", "format": "other"}, "visibility": "public"}
LINES = {**WORDS, "id": "hydrowf/lines", "title": "Lines"}


def tool(name, inputs, output, memoizable=True):
    return {"kind": "tool", "id": f"hydrowf/{name}", "version": "1.0.0", "title": name, "visibility": "public",
            "image": f"ghcr.io/example/{name}:1.0.0", "command": [name], "args": ["{workdir}"],
            "inputs": inputs, "memoizable": memoizable,
            "outputs": [{"name": output, "type": "directory", "data": "hydrowf/words", "path": output}]}


SPLIT = tool("split", [{"name": "text", "type": "directory", "data": "hydrowf/words", "path": "text"},
                       {"name": "n", "type": "int", "default": 2}], "parts")
COUNT = tool("count", [{"name": "parts", "type": "directory", "data": "hydrowf/words", "path": "parts"}], "counts")
PLOT = tool("plot", [{"name": "counts", "type": "directory", "data": "hydrowf/words", "path": "counts"}], "figure",
            memoizable=False)


def pipeline(name, plot):
    steps = [{"name": "split", "tool": {"id": "hydrowf/split", "version": "1.0.0"},
              "inputs": {"text": {"input": "text"}, "n": {"input": "n"}}},
             {"name": "count", "tool": {"id": "hydrowf/count", "version": "1.0.0"},
              "inputs": {"parts": {"step": "split", "output": "parts"}}}]
    outputs = {"counts": {"step": "count", "output": "counts"}}
    if plot:
        steps.append({"name": "plot", "tool": {"id": "hydrowf/plot", "version": "1.0.0"},
                      "inputs": {"counts": {"step": "count", "output": "counts"}}})
        outputs = {"figure": {"step": "plot", "output": "figure"}}
    return {"kind": "pipeline", "id": f"hydrowf/{name}", "version": "1.0.0", "title": name, "visibility": "public",
            "inputs": [{"name": "text", "type": "directory", "data": "hydrowf/words"},
                       {"name": "n", "type": "int", "default": 2}],
            "steps": steps, "outputs": outputs}


FLOW, COUNTING = pipeline("words-flow", plot=True), pipeline("words-count", plot=False)
# two outputs from a step with no s3:// input (keyed without the registry): count reads left, right is an output
PAIR = {**tool("pair", [{"name": "n", "type": "int", "default": 2}], "left"),
        "outputs": [{"name": out, "type": "directory", "data": "hydrowf/words", "path": out}
                    for out in ("left", "right")]}
PAIRING = {**pipeline("words-pair", plot=False),
           "inputs": [{"name": "n", "type": "int", "default": 2}],
           "steps": [{"name": "pair", "tool": {"id": "hydrowf/pair", "version": "1.0.0"},
                      "inputs": {"n": {"input": "n"}}},
                     {"name": "count", "tool": {"id": "hydrowf/count", "version": "1.0.0"},
                      "inputs": {"parts": {"step": "pair", "output": "left"}}}],
           "outputs": {"right": {"step": "pair", "output": "right"}, "counts": {"step": "count", "output": "counts"}}}
TEXT_KEY = "a" * 64                         # the memo key the text input was written under


def kept(id, step, output, key, owner=ME, version="1.0.0", type_id="hydrowf/words", visibility="public",
         location=None):
    """A published kept output: `step`.`output` of a job of `owner`'s, written under memo `key`."""
    return {"kind": "data", "id": id, "version": version, "title": id, "visibility": visibility, "owner": owner,
            "type": {"id": type_id, "version": "1.0.0"},
            "location": location or f"users/{owner}/runs/job-{id.replace('/', '-')}/{step}/{output}/",
            "produced_by": {"job": f"job-{id.replace('/', '-')}", "step": step, "output": output, "key": key,
                            "pipeline": {"id": "hydrowf/words-flow", "version": "1.0.0"}}}


TEXT = kept("alice/text", "write", "text", TEXT_KEY)
TEXT_URL = f"s3://my-bucket/{TEXT['location']}"
PAIR_COUNTS = {**PAIRING, "id": "hydrowf/words-pair-counts",
               "outputs": {"counts": {"step": "count", "output": "counts"}}}
ENTRIES = [WORDS, LINES, SPLIT, COUNT, PLOT, PAIR, FLOW, COUNTING, PAIRING, PAIR_COUNTS, TEXT]


@pytest.fixture(autouse=True)
def as_me():
    with caller.acting_as(ME, token()):
        yield


def registry_with(*extra, own=()):
    fake = TokenRegistry(own={ME: list(own)})
    fake.public = [*ENTRIES, *extra]
    return fake


def manager_for(fake, runtime=None):
    return ArgoManager({"name": "hydrowf_ogc.manager.ArgoManager", "runtime": runtime or StepRuntime([]),
                        "registry_fetch": fake,
                        "connection": {"bucket": "my-bucket", "registry": {"url": "http://registry.test"}}})


def execute(fake, process="hydrowf:words-flow", inputs=None, memo=True, keep=()):
    m = manager_for(fake)
    with caller.acting_as(ME, token(), tuple(keep), memo=memo):
        m.execute_process(process, inputs or {"text": TEXT_URL})
    [workflow] = m.runtime.submitted
    return workflow


def annotation(workflow, name, default=None):
    raw = workflow["metadata"]["annotations"].get(name)
    return default if raw is None else json.loads(raw)


def steps_run(workflow):
    return {t["name"].removeprefix("step-") for t in workflow["spec"]["templates"] if t["name"] != "main"}


def keys(process="hydrowf:words-flow", inputs=None):
    """The memo keys a run with no earlier outputs records."""
    return annotation(execute(registry_with(), process, inputs), "hydrowf/step-keys")


# ---- keys: recorded for every run


def test_every_run_records_its_memoizable_steps_keys():
    found = keys()
    assert set(found) == {"split", "count"}                    # plot isn't memoizable
    assert all(len(key) == 64 for key in found.values())


def test_an_s3_input_counts_by_the_producer_of_the_data_that_holds_it():
    whole, inside = keys(), keys(inputs={"text": f"{TEXT_URL}chapter-1/"})
    assert whole["split"] != inside["split"]                   # a folder inside the output: its path counts
    written_again = kept("alice/text-copy", "write", "text", TEXT_KEY, location=TEXT["location"])
    assert annotation(execute(registry_with(written_again)), "hydrowf/step-keys") == whole   # same answer


def test_an_s3_input_no_live_data_source_holds_makes_its_readers_keyless():
    fake = registry_with()
    fake.public = [x for x in fake.public if x is not TEXT]
    fake.own = {ME: [{**TEXT, "produced_by": None, "visibility": "owner"}]}      # an upload: no producer
    assert annotation(execute(fake), "hydrowf/step-keys", {}) == {}


CORPUS = {"kind": "data", "id": "hydrowf/corpus", "version": "1.0.0", "title": "corpus", "visibility": "public",
          "owner": SOMEONE, "type": {"id": "hydrowf/words", "version": "1.0.0"},
          "location": "platform/hydrowf/corpus/1.0.0/text/"}
CORPUS_URL = f"s3://my-bucket/{CORPUS['location']}"
ON_CORPUS_TEXT = {"text": {"data": {"id": "hydrowf/corpus", "version": "1.0.0"}}, "n": {"input": "n"}}
ON_CORPUS = {**FLOW, "id": "hydrowf/words-on-corpus", "inputs": [{"name": "n", "type": "int", "default": 2}],
             "steps": [{**FLOW["steps"][0], "inputs": ON_CORPUS_TEXT}, *FLOW["steps"][1:]]}


def test_an_s3_input_inside_hosted_data_no_run_wrote_counts_as_a_data_block_on_it():
    by_url = annotation(execute(registry_with(CORPUS), inputs={"text": CORPUS_URL}), "hydrowf/step-keys")
    by_block = annotation(execute(registry_with(CORPUS, ON_CORPUS), "hydrowf:words-on-corpus", {"n": 2}),
                          "hydrowf/step-keys")
    assert set(by_url) == {"split", "count"} and by_url == by_block
    inside = annotation(execute(registry_with(CORPUS), inputs={"text": f"{CORPUS_URL}chapter-1/"}),
                        "hydrowf/step-keys")
    assert inside["split"] != by_url["split"]                  # a folder inside it: its path counts


def test_data_uploaded_under_users_gives_no_key_its_owner_may_upload_over_it():
    upload = {**CORPUS, "id": "alice/corpus", "owner": ME, "location": f"users/{ME}/data/alice/corpus/1.0.0/text/"}
    url = f"s3://my-bucket/{upload['location']}"
    assert annotation(execute(registry_with(upload), inputs={"text": url}), "hydrowf/step-keys", {}) == {}


# ---- reuse: a live data source written under the step's key


def test_a_published_output_of_the_same_key_is_reused_and_its_step_not_run():
    split_key = keys()["split"]
    parts = kept("bob/parts", "split", "parts", split_key, owner=SOMEONE)     # someone else's, public
    workflow = execute(registry_with(parts))
    assert steps_run(workflow) == {"count", "plot"}
    count = next(t for t in workflow["spec"]["templates"] if t["name"] == "step-count")
    assert count["inputs"]["artifacts"][0]["name"] == "parts"
    task = next(t for t in workflow["spec"]["templates"][0]["dag"]["tasks"] if t["name"] == "count")
    # read from the other user's runs/ as a {data: ...} source: staged by Argo, no caller input check
    assert task["arguments"]["artifacts"] == [{"name": "parts", "s3": {"key": parts["location"]}}]
    assert annotation(workflow, "hydrowf/cached") == {"split/parts": "bob/parts@1.0.0"}
    assert annotation(workflow, "hydrowf/step-keys")["split"] == split_key     # recorded all the same


def test_a_run_whose_every_step_is_reused_runs_no_pod():
    counts = kept("bob/counts", "count", "counts", keys("hydrowf:words-count")["count"], owner=SOMEONE)
    workflow = execute(registry_with(counts), "hydrowf:words-count")
    assert steps_run(workflow) == set()
    assert workflow["spec"]["templates"][0] == {"name": "main", "suspend": {"duration": "0"}}
    assert annotation(workflow, "hydrowf/skipped") == ["split"]        # only the reused count read from it
    assert annotation(workflow, "hydrowf/cached-outputs") == {"counts": "bob/counts@1.0.0"}


def test_the_callers_own_match_comes_first_then_by_id_and_newest_version():
    key = keys("hydrowf:words-count")["count"]
    public = [kept("aa/counts", "count", "counts", key, owner=SOMEONE),
              kept("bob/counts", "count", "counts", key, owner=SOMEONE)]
    mine = [kept("zoe/counts", "count", "counts", key, version=v, visibility="owner") for v in ("1.2.0", "1.10.0")]
    workflow = execute(registry_with(*public, own=mine), "hydrowf:words-count")     # zoe sorts last: own wins
    assert annotation(workflow, "hydrowf/cached") == {"count/counts": "zoe/counts@1.10.0"}
    workflow = execute(registry_with(*public), "hydrowf:words-count")
    assert annotation(workflow, "hydrowf/cached") == {"count/counts": "aa/counts@1.0.0"}


@pytest.mark.parametrize("hit", [
    pytest.param({"type": {"id": "hydrowf/lines", "version": "1.0.0"}}, id="another-datatype"),
    pytest.param({"produced_by": None}, id="no-producer"),
    pytest.param({"location": "users/someone-else/runs/job-bob-counts/count/counts/"}, id="not-its-owners-space"),
    pytest.param({"visibility": "owner"}, id="someone-elses-private"),
])
def test_a_entry_that_doesnt_fit_isnt_reused(hit):
    counts = {**kept("bob/counts", "count", "counts", keys("hydrowf:words-count")["count"], owner=SOMEONE), **hit}
    fake = registry_with()
    fake.leak = [counts]                                   # in the registry's answer, whatever it should say
    workflow = execute(fake, "hydrowf:words-count")
    assert steps_run(workflow) == {"split", "count"} and annotation(workflow, "hydrowf/cached") is None


def pair_entries(*outputs):
    key = keys("hydrowf:words-pair", {"n": 2})["pair"]
    return [kept(f"bob/{out}", "pair", out, key, owner=SOMEONE) for out in outputs]


def test_a_step_is_reused_only_when_every_output_the_run_needs_has_a_entry():
    workflow = execute(registry_with(*pair_entries("left")), "hydrowf:words-pair", {"n": 2})
    assert steps_run(workflow) == {"pair", "count"}            # right, a pipeline output, has none: pair runs
    assert annotation(workflow, "hydrowf/cached") is None
    workflow = execute(registry_with(*pair_entries("left", "right")), "hydrowf:words-pair", {"n": 2})
    assert steps_run(workflow) == {"count"}
    assert annotation(workflow, "hydrowf/cached") == {"pair/left": "bob/left@1.0.0", "pair/right": "bob/right@1.0.0"}


def test_a_kept_output_without_a_entry_keeps_its_step_running():
    counts = kept("bob/counts", "count", "counts", keys("hydrowf:words-pair", {"n": 2})["count"], owner=SOMEONE)
    workflow = execute(registry_with(counts, *pair_entries("left", "right")), "hydrowf:words-pair", {"n": 2})
    assert steps_run(workflow) == set()                        # every needed output has an entry
    workflow = execute(registry_with(*pair_entries("left")), "hydrowf:words-pair-counts", {"n": 2})
    assert steps_run(workflow) == {"count"}                    # right isn't needed here: left is enough
    workflow = execute(registry_with(*pair_entries("left")), "hydrowf:words-pair-counts", {"n": 2},
                       keep=["pair/right"])
    assert steps_run(workflow) == {"pair", "count"}            # kept, right needs an entry it hasn't: pair runs


def test_a_withdrawn_output_isnt_reused_whatever_the_snapshot_shows():
    counts = kept("bob/counts", "count", "counts", keys("hydrowf:words-count")["count"], owner=SOMEONE)
    fake = registry_with(counts)
    m = manager_for(fake)
    m.execute_process("hydrowf:words-count", {"text": TEXT_URL})
    assert steps_run(m.runtime.submitted.pop()) == set()        # reused while it is live; the snapshot names it
    fake.public.remove(counts)                                  # withdrawn since
    m.execute_process("hydrowf:words-count", {"text": TEXT_URL})
    assert steps_run(m.runtime.submitted[0]) == {"split", "count"}


def test_memo_false_runs_every_step_and_still_records_the_keys():
    counts = kept("bob/counts", "count", "counts", keys("hydrowf:words-count")["count"], owner=SOMEONE)
    workflow = execute(registry_with(counts), "hydrowf:words-count", memo=False)
    assert steps_run(workflow) == {"split", "count"}
    assert set(annotation(workflow, "hydrowf/step-keys")) == {"split", "count"}


def test_a_registry_that_cant_be_read_now_runs_every_step():
    fake = registry_with(*pair_entries("left", "right"))
    m = manager_for(fake)
    m.execute_process("hydrowf:words-pair", {"n": 2})
    assert steps_run(m.runtime.submitted.pop()) == {"count"}    # pair reused while the registry answers
    fake.down = True                                            # the snapshot is served while it is down
    m.execute_process("hydrowf:words-pair", {"n": 2})
    [workflow] = m.runtime.submitted
    assert steps_run(workflow) == {"pair", "count"}
    assert set(annotation(workflow, "hydrowf/step-keys")) == {"pair", "count"}   # no s3:// input: keyed all the same


@pytest.mark.parametrize("body, memo", [(b"", True), (b'{"inputs": {}}', True), (b'{"memo": false}', False),
                                        (b'{"memo": true}', True), (b"[1]", True), (b"not json", True)])
def test_memo_is_read_from_the_execute_body(body, memo):
    assert memo_from(body) is memo


@pytest.mark.parametrize("body", [b'{"memo": "no"}', b'{"memo": 0}', b'{"memo": null}'])
def test_a_memo_that_isnt_a_boolean_is_refused(body):
    with pytest.raises(BadExecution, match="memo is true or false"):
        memo_from(body)


# ---- a job that reused outputs: its steps, results, read keys and kept outputs

JOB = "job-reused"
LABELS = {**MINE, "hydrowf/namespace": "hydrowf", "hydrowf/pipeline": "words-flow", "hydrowf/version": "1.0.0"}
COUNTS = kept("bob/counts", "count", "counts", "b" * 64, owner=SOMEONE)


def reused_run(phase="Succeeded", steps=None, **fields):
    return RunStatus(JOB, phase, "", steps or {}, pipeline="hydrowf/words-flow", labels=LABELS, **fields)


def test_a_reused_step_is_cached_naming_its_entry_and_one_only_it_read_from_skipped():
    run = reused_run("Running", {"plot": "Running"}, cached={"count/counts": "bob/counts@1.0.0"}, skipped=["split"])
    answer = manager_for(registry_with(), StepRuntime([run])).get_job_steps(JOB)
    assert answer["steps"] == {"split": "skipped", "count": "cached", "plot": "running"}
    assert answer["cached"] == {"count/counts": "bob/counts@1.0.0"}


def test_the_steps_name_the_pipeline_version_the_job_ran():
    answer = manager_for(registry_with(), StepRuntime([reused_run()])).get_job_steps(JOB)
    assert answer["pipeline"] == {"id": "hydrowf/words-flow", "version": "1.0.0"}


def test_a_reused_pipeline_output_links_the_entry_it_reused():
    run = reused_run(cached={"count/counts": "bob/counts@1.0.0"}, cached_outputs={"counts": "bob/counts@1.0.0"})
    results = manager_for(registry_with(COUNTS), StepRuntime([run])).get_job_result(JOB)[1]
    assert results == {"counts": {"data": "bob/counts@1.0.0", "href": f"s3://my-bucket/{COUNTS['location']}"}}


@pytest.mark.parametrize("visibility", ["public", "owner"])
def test_a_reused_output_published_after_the_callers_view_was_read_is_found(visibility):
    # execute reads the registry now, so a run reuses data published a moment ago; results read the caller's view
    # (up to ttl old): one that doesn't hold it yet asks the registry now, instead of calling it withdrawn
    fake = registry_with()
    run = reused_run(cached_outputs={"counts": "alice/counts@1.0.0"})
    m = manager_for(fake, StepRuntime([run]))
    assert "error" in m.get_job_result(JOB)[1]["counts"]          # the view is read, without the entry
    mine = kept("alice/counts", "count", "counts", "b" * 64, visibility=visibility)
    fake.public.append(mine) if visibility == "public" else fake.own[ME].append(mine)
    results = m.get_job_result(JOB)[1]
    assert results["counts"] == {"data": "alice/counts@1.0.0", "href": f"s3://my-bucket/{mine['location']}"}


def test_a_reused_output_withdrawn_since_says_so():
    run = reused_run(cached_outputs={"counts": "bob/counts@1.0.0"})
    results = manager_for(registry_with(), StepRuntime([run])).get_job_result(JOB)[1]
    assert results["counts"] == {"data": "bob/counts@1.0.0", "error": "it was withdrawn, or isn't data you may use"}


def test_read_keys_for_a_job_whose_outputs_were_all_reused_point_at_the_data():
    m = manager_for(registry_with(COUNTS), StepRuntime([reused_run(cached_outputs={"counts": "bob/counts@1.0.0"})]))
    m.vendor = object()                                          # offered: the refusal is about the outputs
    with pytest.raises(CredentialsUnavailable, match="outputs were reused"):
        m.get_job_credentials(JOB)


def published(step, output):
    """The entry publishing `step`/`output` of a run that recorded a memo key for every step, memoizable or not."""
    key = f"users/{ME}/runs/{JOB}/{step}/{output}/"
    run = reused_run(keep=[f"{step}/{output}"], step_formats={f"{step}/{output}": "hydrowf/words@1.0.0"},
                     step_keys={"split": "d" * 64, "count": "c" * 64, "plot": "e" * 64})
    outputs = {JOB: {f"{step}/{output}": f"s3://my-bucket/{key}"}}
    m = manager_for(registry_with(), StepRuntime([run], step_outputs=outputs))
    m.publisher = FakePublisher()
    m.publish_output(JOB, step, output, {"id": "alice/out", "version": "1.0.0", "title": "Out"})
    [(entry, _)] = m.publisher.sent
    return entry


def test_a_published_kept_output_carries_its_steps_memo_key():
    produced = published("count", "counts")["produced_by"]
    assert produced["key"] == "c" * 64 and produced["output"] == "counts"


def test_a_key_isnt_dropped_when_the_registry_cant_be_read_at_publish():
    run = reused_run(keep=["count/counts"], step_formats={"count/counts": "hydrowf/words@1.0.0"},
                     step_keys={"count": "c" * 64})
    fake = registry_with()
    fake.down = True                                            # never read: no snapshot to serve
    outputs = {JOB: {"count/counts": f"s3://my-bucket/users/{ME}/runs/{JOB}/count/counts/"}}
    m = manager_for(fake, StepRuntime([run], step_outputs=outputs))
    m.publisher = FakePublisher()
    with pytest.raises(Unpublishable) as raised:
        m.publish_output(JOB, "count", "counts", {"id": "alice/out", "version": "1.0.0", "title": "Out"})
    assert raised.value.status == 503 and m.publisher.sent == []


def test_a_key_recorded_for_a_step_whose_tool_isnt_memoizable_isnt_published():
    assert "key" not in published("plot", "figure")["produced_by"]     # the annotation says so; the pipeline doesn't
