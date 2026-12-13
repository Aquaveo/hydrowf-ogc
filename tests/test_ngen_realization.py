"""NextGen realization configs (hydrowf-core docs/design/configs.md, approach 3): the hydrowf/ngen-realization
schema is ngen's realization file without its per-run keys, and ngiab-run 2.2.0 adds them from the run folder,
checks the result and runs ngen. The script ngiab-run ships (its `files`) is run here as shipped."""
import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from hydrowf_core.adapters.argo import render
from hydrowf_core.models.entries import config_problems
from hydrowf_ogc.registry import find_pipeline, load_entries

SHIPPED = Path(__file__).parents[1] / "registry" / "entries.yaml"
FIXTURES = Path(__file__).parent / "fixtures" / "ngen-realizations"
ENTRIES = load_entries(SHIPPED)
SCHEMA = next(e for e in ENTRIES if e.id == "hydrowf/ngen-realization").json_schema
RUN = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.2.0")
SCRIPT = RUN.files[".hydrowf/ngiab_run.py"]
NGEN = sorted((FIXTURES / "ngen").glob("*.json"))
LEFT_OUT = "leave it out: ngiab-run takes it from the run folder"


def portable(realization):
    """A realization without its per-run keys: what a config holds."""
    kept = {k: v for k, v in realization.items() if k not in ("time", "output_root", "routing")}
    return {**kept, "global": {k: v for k, v in realization["global"].items() if k != "forcing"}}


# ---- the schema

@pytest.mark.parametrize("path", [p for p in NGEN if "catchments" not in json.loads(p.read_text())], ids=str)
def test_ngens_examples_without_catchments_follow_the_schema(path):
    assert config_problems(portable(json.loads(path.read_text())), SCHEMA) == []


@pytest.mark.parametrize("path", [p for p in NGEN if "catchments" in json.loads(p.read_text())], ids=str)
def test_ngens_examples_with_catchments_are_refused_saying_why(path):
    problems = config_problems(portable(json.loads(path.read_text())), SCHEMA)
    assert "catchments: 'leave it out: per-catchment formulations tie a config to one basin' was expected" in problems


@pytest.mark.parametrize("path", sorted((FIXTURES / "chains").glob("*.json")), ids=lambda p: p.stem)
def test_every_chain_ngiab_models_builds_follows_the_schema(path):
    assert config_problems(portable(json.loads(path.read_text())), SCHEMA) == []


def test_a_realization_with_its_per_run_keys_is_refused_saying_where_they_come_from():
    problems = config_problems(json.loads((FIXTURES / "chains" / "lstm.json").read_text()), SCHEMA)
    keys = ("global/forcing", "output_root", "routing", "time")
    assert problems == [f"{key}: '{LEFT_OUT}' was expected" for key in keys]


def test_the_schema_checks_the_boilerplate():
    config = portable(json.loads((FIXTURES / "chains" / "lstm.json").read_text()))
    lstm = config["global"]["formulations"][0]["params"]["modules"][0]["params"]
    del lstm["python_type"]
    lstm["uses_forcing_file"] = True
    assert config_problems(config, SCHEMA) == [
        "global/formulations/0/params/modules/0/params: 'python_type' is a required property",
        "global/formulations/0/params/modules/0/params/uses_forcing_file: False was expected"]


# ---- ngiab-run 2.2.0's script

CATCHMENTS = ["cat-1", "cat-2"]
FOLDER_KEYS = {"time": {"start_time": "2020-01-01 00:00:00", "end_time": "2020-01-31 00:00:00",
                        "output_interval": 3600},
               "output_root": "./outputs/ngen", "routing": {"t_route_config_file_with_path": "./config/troute.yaml"}}
FORCING = {"path": "./forcings/forcings.nc", "provider": "NetCDF"}


def module(name, output, **params):
    return {"name": name, "params": {"model_type_name": name, "main_output_variable": output, **params}}


def setup(*modules, output="Q_OUT"):
    return {"global": {"formulations": [{"name": "bmi_multi", "params": {
        "model_type_name": "bmi_multi", "main_output_variable": output, "modules": list(modules)}}]}}


CFE = module("bmi_c", "Q_OUT", library_file="./libs/libcfebmi.so", init_config="./config/cat_config/CFE/{{id}}.ini")


@pytest.fixture
def run_folder(tmp_path):
    """A run folder as ngiab-preprocess leaves it, cut down: its realization, a gpkg with two catchments, their
    CFE files, and a library file."""
    folder = tmp_path / "ngen-run"
    (folder / "config" / "cat_config" / "CFE").mkdir(parents=True)
    (folder / "libs").mkdir()
    (folder / "libs" / "libcfebmi.so").write_text("")
    (folder / "config" / "realization.json").write_text(json.dumps({**FOLDER_KEYS, "global": {
        "formulations": [{"name": "old"}], "forcing": FORCING}}))
    with sqlite3.connect(folder / "config" / "subset.gpkg") as db:
        db.execute("CREATE TABLE divides (divide_id TEXT)")
        db.executemany("INSERT INTO divides VALUES (?)", [(c,) for c in CATCHMENTS])
    for catchment in CATCHMENTS:
        (folder / "config" / "cat_config" / "CFE" / f"{catchment}.ini").write_text("")
    return folder


def prepare(folder, config):
    """Run the shipped script's realization step (not the exec of HelloNGEN.sh, which is only in the image)."""
    script, config_path = folder.parent / "ngiab_run.py", folder.parent / "realization-config.json"
    script.write_text(SCRIPT)
    config_path.write_text(json.dumps(config))
    code = f"import runpy; runpy.run_path({str(script)!r})['write_realization']({str(folder)!r}, {str(config_path)!r})"
    return subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)


def test_the_run_folders_per_run_keys_join_the_configs_setup(run_folder):
    config = setup(CFE)
    done = prepare(run_folder, config)
    assert done.returncode == 0, done.stderr
    written = json.loads((run_folder / "config" / "realization.json").read_text())
    assert written == {**FOLDER_KEYS, "global": {**config["global"], "forcing": FORCING}}


def test_a_library_named_without_its_suffix_is_found_as_ngen_finds_it(run_folder):
    done = prepare(run_folder, setup({**CFE, "params": {**CFE["params"], "library_file": "./libs/libcfebmi"}}))
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize("config, message", [
    (setup({**CFE, "params": {**CFE["params"], "library_file": "/dmod/shared_libs/libcfe.so"}}),
     "bmi_c bmi_c: library_file /dmod/shared_libs/libcfe.so doesn't exist in this image"),
    (setup({**CFE, "params": {**CFE["params"], "init_config": "./config/cat_config/lstm/{{id}}.yml"}}),
     "init_config ./config/cat_config/lstm/{{id}}.yml has no file for 2 of 2 catchments, "
     "e.g. ./config/cat_config/lstm/cat-1.yml"),
    (setup(CFE, output="land_surface_water__runoff_depth"),
     "bmi_multi: main_output_variable land_surface_water__runoff_depth isn't one of its modules' (Q_OUT)"),
], ids=["library", "init_config", "main_output_variable"])
def test_a_realization_that_cant_run_here_stops_before_ngen_saying_why(run_folder, config, message):
    before = (run_folder / "config" / "realization.json").read_text()
    done = prepare(run_folder, config)
    assert done.returncode == 1 and message in done.stderr
    assert (run_folder / "config" / "realization.json").read_text() == before          # left as it was


def test_an_init_config_without_a_catchment_is_one_file(run_folder):
    sloth = module("bmi_c++", "z", library_file="./libs/libcfebmi.so", init_config="/dev/null")
    assert prepare(run_folder, setup(sloth, CFE)).returncode == 0          # SLoTH's: no file per catchment
    missing = module("bmi_c++", "z", library_file="./libs/libcfebmi.so", init_config="./config/sloth.ini")
    done = prepare(run_folder, setup(missing, CFE))
    assert done.returncode == 1 and "bmi_c++ bmi_c++: init_config ./config/sloth.ini doesn't exist" in done.stderr


def without_time_and_forcing(folder):
    (folder / "config" / "realization.json").write_text(json.dumps({"output_root": "./outputs", "global": {}}))


def two_realizations(folder):
    (folder / "config" / "other_realization.json").write_text("{}")


def no_catchments_table(folder):
    (folder / "config" / "subset.gpkg").unlink()
    sqlite3.connect(folder / "config" / "subset.gpkg").close()


@pytest.mark.parametrize("spoil, message", [
    (without_time_and_forcing, "config/realization.json has no time, global.forcing to run the config with"),
    (two_realizations, "config/ should hold one realization (*realization*.json), not 2"),
    (no_catchments_table, "can't read the catchments from subset.gpkg: no such table: divides"),
], ids=lambda v: getattr(v, "__name__", ""))
def test_a_run_folder_the_config_cant_join_stops_before_ngen_saying_why(run_folder, spoil, message):
    spoil(run_folder)
    done = prepare(run_folder, setup(CFE))
    assert done.returncode == 1 and f"ngiab-run: {message}" in done.stderr


def test_the_args_ngiab_run_is_given_write_the_realization_then_run_ngiab_as_2_1_1_does(run_folder):
    """The script run as the step runs it: its argv is the tool's, and HelloNGEN.sh (recorded, not run) gets
    2.1.1's."""
    script, config_path = run_folder.parent / "ngiab_run.py", run_folder.parent / "realization.json"
    script.write_text(SCRIPT)
    config_path.write_text(json.dumps(setup(CFE)))
    values = {"ngen_run": str(run_folder), "realization": str(config_path), "workdir": str(run_folder.parent),
              "cpu": 4, "run": "r"}
    argv = RUN.argv(values)
    argv[0] = str(script)                                        # the tool's {workdir}/.hydrowf/ngiab_run.py
    code = ("import json, os, runpy, sys; "
            "os.execv = lambda path, args: (print('EXEC', json.dumps([path, args])), sys.exit(0)); "
            f"sys.argv = {argv!r}; runpy.run_path(sys.argv[0], run_name='__main__')")
    done = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    old = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.1.1")
    path, args = json.loads(done.stdout.split("EXEC ", 1)[1])
    assert [path, args] == ["/ngen/HelloNGEN.sh", ["/ngen/HelloNGEN.sh", *old.argv(values)]]
    assert "ngiab-run: wrote config/realization.json from the config" in done.stdout
    assert json.loads((run_folder / "config" / "realization.json").read_text())["global"]["formulations"] == \
        setup(CFE)["global"]["formulations"]


def test_the_script_has_nothing_argo_would_evaluate():
    assert "{{" not in SCRIPT and "$(" not in SCRIPT                     # Argo fills both in a template's files


# ---- the tool and the pipeline on Argo

def run_args(workflow):
    return next(t for t in workflow["spec"]["templates"] if t["name"] == "step-run")["container"]["args"]


def rendered(inputs):
    pipeline = find_pipeline(ENTRIES, "hydrowf/ngiab-realization-run", "0.1.0")
    return render(pipeline, ENTRIES, inputs, lambda image: None, name="job-1")


def test_a_run_with_a_config_hands_its_file_to_the_script():
    workflow = rendered({"ngen_run": "s3://my-bucket/runs/r1/", "realization": "hydrowf/lstm-realization@0.1.0"})
    workdir = RUN.workdir
    assert run_args(workflow) == [f"{workdir}/.hydrowf/ngiab_run.py", "--realization",
                                  f"{workdir}/inputs/realization.json", f"{workdir}/ngen-run", "auto", "4", "local"]
    used = json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"])
    assert used == {"run/realization": "hydrowf/lstm-realization@0.1.0"}


def test_without_a_config_ngiab_run_runs_the_folder_as_2_1_1_did():
    old = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-run" and e.version == "2.1.1")
    values = {"ngen_run": "/w/ngen-run", "realization": None, "workdir": "/w", "cpu": 4, "run": "r"}
    assert RUN.argv(values) == ["/w/.hydrowf/ngiab_run.py", *old.argv(values)]


def test_a_simulation_runs_the_chosen_config_on_a_folder_with_every_models_files():
    """ngiab-simulation 0.8.0: the models step writes every model's init files, so any config's chain finds its own."""
    pipeline = find_pipeline(ENTRIES, "hydrowf/ngiab-simulation", "0.8.0")
    workflow = render(pipeline, ENTRIES, {"feature": "gage-01013500", "start_date": "2020-01-01",
                                          "end_date": "2020-02-01", "hydrofabric": "s3://my-bucket/hf.gpkg",
                                          "realization": "hydrowf/lstm-realization@0.1.0"},
                      lambda image: None, name="job-1")
    models = next(t for t in workflow["spec"]["templates"] if t["name"] == "step-models")["container"]["args"]
    chain = models[models.index("--models") + 1:models.index("--start_date")]
    tool = next(e for e in ENTRIES if e.id == "hydrowf/ngiab-models" and e.version == "0.4.0")
    assert chain == next(p for p in tool.inputs if p.name == "models").symbols
    assert run_args(workflow)[1:3] == ["--realization", f"{RUN.workdir}/inputs/realization.json"]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "run/realization": "hydrowf/lstm-realization@0.1.0"}


@pytest.mark.parametrize("given, name", [({}, "lstm-realization_0-1-0"), ({"configuration_name": "mine"}, "mine")])
def test_a_simulations_results_are_named_after_its_realization_unless_named(given, name):
    """ngiab-simulation 0.9.0: configuration_name (TEEHR's) left empty is the chosen config's name and version."""
    workflow = render(find_pipeline(ENTRIES, "hydrowf/ngiab-simulation", "0.9.0"), ENTRIES,
                      {"feature": "gage-01013500", "start_date": "2020-01-01", "end_date": "2020-02-01",
                       "hydrofabric": "s3://my-bucket/hf.gpkg", "realization": "hydrowf/lstm-realization@0.1.0",
                       **given}, lambda image: None, name="job-1")
    args = next(t for t in workflow["spec"]["templates"] if t["name"] == "step-to-cng")["container"]["args"]
    assert args[args.index("--configuration-name") + 1] == name


def test_a_simulation_of_several_realizations_prepares_once_and_runs_each_on_its_own():
    """ngiab-simulation 0.10.0: run and to-cng run once per realization, each named after its own in TEEHR."""
    chosen = ["hydrowf/lstm-realization@0.1.0", "hydrowf/sloth-nom-cfe-realization@0.1.0"]
    workflow = render(find_pipeline(ENTRIES, "hydrowf/ngiab-simulation", "0.10.0"), ENTRIES,
                      {"feature": "gage-01013500", "start_date": "2020-01-01", "end_date": "2020-02-01",
                       "hydrofabric": "s3://my-bucket/hf.gpkg", "realization": chosen},
                      lambda image: None, name="job-1")
    tasks = {t["name"]: t for t in workflow["spec"]["templates"][0]["dag"]["tasks"]}
    assert sorted(tasks) == ["models", "preprocess", "run-1", "run-2", "to-cng-1", "to-cng-2"]
    names = []
    for n in (1, 2):
        args = next(t for t in workflow["spec"]["templates"] if t["name"] == f"step-to-cng-{n}")["container"]["args"]
        names.append(args[args.index("--configuration-name") + 1])
    assert names == ["lstm-realization_0-1-0", "sloth-nom-cfe-realization_0-1-0"]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "run-1/realization": chosen[0], "run-2/realization": chosen[1]}
