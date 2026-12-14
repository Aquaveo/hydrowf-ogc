"""Realizations built from a model chain, and the realization a run used (hydrowf-core design
realization-builder.md 5): the realization builder's script, ngiab-run 2.4.0's script, and the pipelines on Argo.
The builder runs here against a stand-in for the preprocessor's data_processing; that the real one builds what
ngiab-models builds was checked in its image for every chain in fixtures/ngen-realizations/chains."""
import json
import subprocess
import sys
from pathlib import Path

import pytest
from test_ngen_realization import CFE, FIXTURES, FOLDER_KEYS, FORCING, portable, run_folder, setup  # noqa: F401

from hydrowf_core.adapters.argo import render
from hydrowf_core.models.entries import config_problems
from hydrowf_ogc.registry import find_pipeline, load_entries

SHIPPED = Path(__file__).parents[1] / "registry" / "entries.yaml"
ENTRIES = load_entries(SHIPPED)
BUILDER = next(e for e in ENTRIES if e.id == "hydrowf/ngen-realization-builder" and e.version == "0.1.0")
RUN = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.4.0")
CHAIN = next(e for e in ENTRIES if e.id == "hydrowf/ngen-model-chain").json_schema
SLOTH_NOM_CFE = json.loads((FIXTURES / "chains" / "sloth-nom-cfe.json").read_text())

# A stand-in for the preprocessor's data_processing: its validate_models warns as upstream does for these chains,
# and create_modular_realization writes a realization with its per-run keys into a config/ folder it doesn't make.
STUB = {
    "__init__.py": "",
    "file_paths.py": (
        "from pathlib import Path\n"
        "class FilePaths:\n"
        "    def __init__(self, folder):\n"
        "        self.config_dir = Path(folder) / 'config'\n"),
    "create_realization.py": (
        "import json, os\n"
        "from data_processing.file_paths import FilePaths\n"
        "def validate_models(models, routing):\n"
        "    if not models or 'nope' in models:\n"
        "        raise ValueError(f'Invalid models specified: {models}')\n"
        "    return ['CFE requires SLoTH'] if models == ['nom', 'cfe'] else []\n"
        "def create_modular_realization(folder, start, end, models, routing, gage_id):\n"
        "    assert os.path.isabs(folder) and gage_id is None\n"
        "    (FilePaths(folder).config_dir / 'realization.json').write_text(os.environ['BUILT'])\n"),
}


def build(tmp_path, models):
    """The shipped builder script, run as the step runs it (its argv is the tool's), on the stand-in."""
    package = tmp_path / "lib" / "data_processing"
    package.mkdir(parents=True)
    for name, text in STUB.items():
        (package / name).write_text(text)
    script = tmp_path / "build_realization.py"
    script.write_text(BUILDER.files[".hydrowf/build_realization.py"])
    chain = tmp_path / "chain.json"
    chain.write_text(json.dumps({"models": models}))
    argv = BUILDER.argv({"chain": str(chain), "workdir": str(tmp_path), "cpu": 1, "run": "r"})
    argv[0] = str(script)
    code = (f"import runpy, sys; sys.path.insert(0, {str(tmp_path / 'lib')!r}); sys.argv = {argv!r}; "
            "runpy.run_path(sys.argv[0], run_name='__main__')")
    done = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True,
                          env={"BUILT": json.dumps(SLOTH_NOM_CFE)})
    return done, tmp_path / "realization.json"


# ---- the realization builder


def test_a_chain_is_built_into_a_portable_realization(tmp_path):
    done, out = build(tmp_path, ["sloth", "nom", "cfe"])
    assert done.returncode == 0, done.stderr
    assert json.loads(out.read_text()) == portable(SLOTH_NOM_CFE)
    assert "ngen-realization-builder: built sloth -> nom -> cfe" in done.stdout


@pytest.mark.parametrize("models, message", [
    (["nom", "cfe"], "the chain can't run: CFE requires SLoTH"),        # upstream only warns: here it fails
    (["nope"], "Invalid models specified"),
], ids=["warned", "unknown"])
def test_a_chain_that_cant_run_fails_the_step_saying_why_and_writes_nothing(tmp_path, models, message):
    done, out = build(tmp_path, models)
    assert done.returncode == 1 and f"ngen-realization-builder: {message}" in done.stderr
    assert not out.exists()


@pytest.mark.parametrize("tool", [BUILDER, RUN], ids=lambda t: t.id)
def test_the_scripts_have_nothing_argo_would_evaluate(tool):
    [script] = tool.files.values()
    assert "{{" not in script and "$(" not in script


def test_a_chain_names_known_models_in_order():
    assert config_problems({"models": ["sloth", "nom", "cfe"]}, CHAIN) == []
    assert config_problems({"models": []}, CHAIN) != []
    assert config_problems({"models": ["sloth", "cfe2"]}, CHAIN) != []
    assert config_problems({"models": ["lstm"], "routing": False}, CHAIN) != []


# ---- ngiab-run 2.4.0's script: the realization from a config or a file, and the one it ran saved


def run_script(folder, realization=None, file=None):
    """The 2.4.0 script run as the step runs it, HelloNGEN.sh recorded, not run: (process, saved realization)."""
    script, workdir = folder.parent / "ngiab_run.py", folder.parent
    script.write_text(RUN.files[".hydrowf/ngiab_run.py"])
    values = {"ngen_run": str(folder), "workdir": str(workdir), "cpu": 4, "run": "r",
              "realization": None, "realization_file": None}
    for name, given in (("realization", realization), ("realization_file", file)):
        if given is not None:
            path = workdir / f"given-{name}.json"             # not realization.json: where the script saves
            path.write_text(json.dumps(given))
            values[name] = str(path)
    argv = RUN.argv(values)
    argv[0] = str(script)
    code = ("import json, os, runpy, sys; "
            "os.execv = lambda path, args: (print('EXEC', json.dumps([path, args])), sys.exit(0)); "
            f"sys.argv = {argv!r}; runpy.run_path(sys.argv[0], run_name='__main__')")
    done = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)
    return done, workdir / "realization.json"


def hello_ngen_args(done):
    return json.loads(done.stdout.split("EXEC ", 1)[1])


@pytest.mark.parametrize("given", ["realization", "file"])
def test_a_config_or_a_file_runs_and_is_saved_without_the_folders_keys(run_folder, given):  # noqa: F811
    config = setup(CFE)
    done, saved = run_script(run_folder, **{given: config})
    assert done.returncode == 0, done.stderr
    written = json.loads((run_folder / "config" / "realization.json").read_text())
    assert written == {**FOLDER_KEYS, "global": {**config["global"], "forcing": FORCING}}
    assert json.loads(saved.read_text()) == config                      # portable: what a config holds
    old = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.1.1")
    values = {"ngen_run": str(run_folder), "workdir": str(run_folder.parent), "cpu": 4, "run": "r"}
    assert hello_ngen_args(done) == ["/ngen/HelloNGEN.sh", ["/ngen/HelloNGEN.sh", *old.argv(values)]]


def test_without_either_the_folders_own_realization_runs_and_is_saved(run_folder):  # noqa: F811
    before = (run_folder / "config" / "realization.json").read_text()
    done, saved = run_script(run_folder)
    assert done.returncode == 0, done.stderr
    assert (run_folder / "config" / "realization.json").read_text() == before      # left as it was
    assert json.loads(saved.read_text()) == {"global": {"formulations": [{"name": "old"}]}}


def test_a_config_and_a_file_together_stop_before_ngen(run_folder):  # noqa: F811
    before = (run_folder / "config" / "realization.json").read_text()
    done, saved = run_script(run_folder, realization=setup(CFE), file=setup(CFE))
    assert done.returncode == 1 and "ngiab-run: give the realization as a config or as a file, not both" in done.stderr
    assert (run_folder / "config" / "realization.json").read_text() == before and not saved.exists()


@pytest.mark.parametrize("file, message", [
    ({"models": ["lstm"]}, "the realization has no global.formulations to run"),        # a chain, not a realization
    (setup({"name": "bmi_c"}), "the realization isn't one ngen can read: KeyError"),     # a module without params
    (setup({**CFE, "params": {**CFE["params"], "library_file": "./libs/none.so"}}),
     "library_file ./libs/none.so doesn't exist in this image"),
], ids=["a-chain", "malformed", "cant-run-here"])
def test_a_file_that_cant_run_stops_before_ngen_and_writes_nothing(run_folder, file, message):  # noqa: F811
    before = (run_folder / "config" / "realization.json").read_text()
    done, saved = run_script(run_folder, file=file)
    assert done.returncode == 1 and message in done.stderr and "Traceback" not in done.stderr
    assert (run_folder / "config" / "realization.json").read_text() == before and not saved.exists()


def test_a_catchments_own_formulation_is_saved_without_its_forcing(run_folder):  # noqa: F811
    config = {**setup(CFE), "catchments": {"cat-1": setup(CFE)["global"]}}
    done, saved = run_script(run_folder, realization=config)
    assert done.returncode == 0, done.stderr
    assert "forcing" in json.loads((run_folder / "config" / "realization.json").read_text())["catchments"]["cat-1"]
    assert json.loads(saved.read_text()) == config


# ---- the pipelines on Argo


INPUTS = {"feature": "gage-01013500", "start_date": "2020-01-01", "end_date": "2020-02-01",
          "hydrofabric": "s3://my-bucket/hf.gpkg"}


def templates(workflow):
    return {t["name"]: t for t in workflow["spec"]["templates"]}


def test_building_a_realization_is_one_small_step_on_the_chain():
    workflow = render(find_pipeline(ENTRIES, "hydrowf/ngen-build-realization", "0.1.0"), ENTRIES,
                      {"chain": "hydrowf/sloth-nom-cfe-chain@0.1.0"}, lambda image: None, name="job-1")
    step = templates(workflow)["step-build-realization"]
    workdir = BUILDER.workdir
    assert step["container"]["args"] == [f"{workdir}/.hydrowf/build_realization.py", f"{workdir}/inputs/chain.json",
                                         f"{workdir}/realization.json"]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "build-realization/chain": "hydrowf/sloth-nom-cfe-chain@0.1.0"}


def test_a_simulation_of_several_chains_builds_and_runs_each_on_the_one_prepared_folder():
    """ngiab-simulation 0.11.0: build-realization, run and to-cng run once per chain; run reads its branch's
    realization as a file; each branch is named after its chain in TEEHR."""
    chains = ["hydrowf/sloth-nom-cfe-chain@0.1.0", "hydrowf/lstm-chain@0.1.0"]
    workflow = render(find_pipeline(ENTRIES, "hydrowf/ngiab-simulation", "0.11.0"), ENTRIES,
                      {**INPUTS, "chains": chains}, lambda image: None, name="job-1")
    tasks = {t["name"]: t for t in workflow["spec"]["templates"][0]["dag"]["tasks"]}
    assert sorted(tasks) == ["build-realization-1", "build-realization-2", "models", "preprocess",
                             "run-1", "run-2", "to-cng-1", "to-cng-2"]
    assert "dependencies" not in tasks["build-realization-1"]          # built while the basin is prepared
    steps = templates(workflow)
    for n, name in ((1, "sloth-nom-cfe-chain_0-1-0"), (2, "lstm-chain_0-1-0")):
        reads = {a["name"]: a["from"] for a in tasks[f"run-{n}"]["arguments"]["artifacts"]}
        assert reads["realization-file"] == f"{{{{tasks.build-realization-{n}.outputs.artifacts.realization}}}}"
        assert reads["ngen-run"] == "{{tasks.models.outputs.artifacts.ngen-run}}"
        workdir = RUN.workdir
        assert steps[f"step-run-{n}"]["container"]["args"][1:5] == [
            "--write", f"{workdir}/realization.json", "--realization", f"{workdir}/inputs/realization-file.json"]
        args = steps[f"step-to-cng-{n}"]["container"]["args"]
        assert args[args.index("--configuration-name") + 1] == name
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "build-realization-1/chain": chains[0], "build-realization-2/chain": chains[1]}
