"""A model chain's connections (hydrowf-core design module-connections.md): the model catalog, chain schema 1.1.0,
and the realization builder 0.2.0's script, run as the step runs it against a stand-in for the preprocessor's
data_processing that builds upstream's own sloth -> nom -> cfe realization."""
import json
import subprocess
import sys

import pytest
from test_ngen_realization import FIXTURES, portable

from hydrowf_core.models.entries import config_problems
from hydrowf_core.adapters.argo import render
from hydrowf_ogc.registry import find_pipeline, load_entries
from test_realization_builder import SHIPPED, SLOTH_NOM_CFE, STUB

ENTRIES = load_entries(SHIPPED)


def entry(id, version):
    return next(e for e in ENTRIES if e.id == id and e.version == version)


BUILDER = entry("hydrowf/ngen-realization-builder", "0.2.0")
CATALOG = entry("hydrowf/ngiab-models-catalog", "1.0.0")
CHAIN_10 = entry("hydrowf/ngen-model-chain", "1.0.0").json_schema
CHAIN_11 = entry("hydrowf/ngen-model-chain", "1.1.0").json_schema
SLOTHS = {"sloth_ice_fraction_schaake(1,double,m,node)": 0.0, "sloth_ice_fraction_xinanjiang(1,double,1,node)": 0.0,
          "sloth_soil_moisture_profile(1,double,1,node)": 0.0}
PRECIP = "atmosphere_water__liquid_equivalent_precipitation_rate"
# upstream's own, for the stand-in: the SLoTH constants it may hand out, with their "(size,type,units,location)"
STUB_SLOTH = ("ALL_SLOTH_MODEL_PARAMS = {'sloth_ice_fraction_schaake': '(1,double,m,node)', "
              "'sloth_ice_fraction_xinanjiang': '(1,double,1,node)', "
              "'sloth_soil_moisture_profile': '(1,double,1,node)', "
              "'sloth_pet': '(1,double,m s-1,node)'}\n")


def build(tmp_path, chain, built=SLOTH_NOM_CFE, catalog=CATALOG.value):
    """Builder 0.2.0's script, run with its tool's argv on the stand-in: (the finished process, the realization)."""
    package = tmp_path / "lib" / "data_processing"
    package.mkdir(parents=True)
    for name, text in STUB.items():
        (package / name).write_text(STUB_SLOTH + text if name == "create_realization.py" else text)
    script = tmp_path / "build_realization.py"
    script.write_text(BUILDER.files[".hydrowf/build_realization.py"])
    (tmp_path / "chain.json").write_text(json.dumps(chain))
    (tmp_path / "catalog.json").write_text(json.dumps(catalog))
    argv = BUILDER.argv({"chain": str(tmp_path / "chain.json"), "catalog": str(tmp_path / "catalog.json"),
                         "workdir": str(tmp_path), "cpu": 1, "run": "r"})
    argv[0] = str(script)
    code = (f"import runpy, sys; sys.path.insert(0, {str(tmp_path / 'lib')!r}); sys.argv = {argv!r}; "
            "runpy.run_path(sys.argv[0], run_name='__main__')")
    done = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True,
                          env={"BUILT": json.dumps(built)})
    out = tmp_path / "realization.json"
    return done, json.loads(out.read_text()) if out.exists() else None


def modules(realization):
    return {m["params"]["model_type_name"]: m["params"] for m in
            realization["global"]["formulations"][0]["params"]["modules"]}


def connected(tmp_path, *lines):
    done, realization = build(tmp_path, {"models": ["sloth", "nom", "cfe"], "connections": list(lines)})
    assert done.returncode == 0, done.stderr
    return done, modules(realization)


# ---- the builder


@pytest.mark.parametrize("chain", [{"models": ["sloth", "nom", "cfe"]},
                                   {"models": ["sloth", "nom", "cfe"], "connections": []}], ids=["1.0.0", "none"])
def test_a_chain_without_connections_builds_what_0_1_0_builds(tmp_path, chain):
    done, realization = build(tmp_path, chain)
    assert done.returncode == 0, done.stderr
    assert realization == portable(SLOTH_NOM_CFE)


def test_a_connection_from_the_forcing_replaces_only_that_input(tmp_path):
    _, built = connected(tmp_path, f"cfe.{PRECIP} <- forcing.APCP_surface")
    default = modules(portable(SLOTH_NOM_CFE))
    assert built["CFE"]["variables_names_map"] == {**default["CFE"]["variables_names_map"], PRECIP: "APCP_surface"}
    assert built["NoahOWP"] == default["NoahOWP"] and built["SLOTH"]["model_params"] == SLOTHS


def test_sloth_gives_the_constants_the_modules_read_from_it_after_the_connections(tmp_path):
    _, built = connected(tmp_path, "cfe.water_potential_evaporation_flux <- sloth.sloth_pet",   # m s-1 both
                         "cfe.ice_fraction_xinanjiang <- nom.FSNO")                             # none / unitless
    cfe = built["CFE"]["variables_names_map"]
    assert cfe["water_potential_evaporation_flux"] == "sloth_pet" and cfe["ice_fraction_xinanjiang"] == "FSNO"
    assert built["SLOTH"]["model_params"] == {
        "sloth_ice_fraction_schaake(1,double,m,node)": 0.0, "sloth_soil_moisture_profile(1,double,1,node)": 0.0,
        "sloth_pet(1,double,m s-1,node)": 0.0}


def test_a_source_that_runs_later_is_a_feedback_the_step_logs(tmp_path):
    done, built = connected(tmp_path, "nom.Q2 <- cfe.SURF_RUNOFF_SCHEME")        # kg/kg / none: ngen passes it
    assert built["NoahOWP"]["variables_names_map"]["Q2"] == "SURF_RUNOFF_SCHEME"
    assert "nom.Q2 reads cfe.SURF_RUNOFF_SCHEME from the time step before (feedback)" in done.stdout


def test_an_output_its_module_renames_is_read_by_its_new_name(tmp_path):
    renamed = json.loads(json.dumps(SLOTH_NOM_CFE))
    nom = modules(renamed)["NoahOWP"]["variables_names_map"]
    nom["QINSUR"] = "nom_qinsur"                 # as upstream's dhbv2 offers its runoff as "streamflow"
    done, built = build(tmp_path, {"models": ["sloth", "nom", "cfe"], "connections": [f"cfe.{PRECIP} <- nom.QINSUR"]},
                        renamed)
    assert done.returncode == 0, done.stderr
    assert modules(built)["CFE"]["variables_names_map"][PRECIP] == "nom_qinsur"


@pytest.mark.parametrize("models, lines, problem", [
    (None, ["cfe.precip<-forcing.APCP_surface"], "isn't <model>.<input> <- <source>.<name>"),
    (None, ["snow17.precip <- forcing.APCP_surface"], "snow17 isn't in the chain (sloth, nom, cfe)"),
    (None, ["cfe.precip <- forcing.APCP_surface"], 'cfe has no input "precip" (its inputs: ' + PRECIP),
    (None, [f"cfe.{PRECIP} <- forcing.TMP_2m"], '"TMP_2m" isn\'t a forcing variable (VGRD_10maboveground'),
    (None, [f"cfe.{PRECIP} <- cfe.RAIN_RATE"], "cfe isn't another model in the chain"),
    (None, [f"cfe.{PRECIP} <- snow17.raim"], "snow17 isn't another model in the chain"),
    (None, [f"cfe.{PRECIP} <- nom.QINSURF"], 'nom has no output "QINSURF" (its outputs: QINSUR'),
    (None, ["nom.PRCPNONC <- cfe.RAIN_RATE"], 'units "m" don\'t convert into "mm/s"'),
    (None, [f"cfe.{PRECIP} <- forcing.APCP_surface", f"cfe.{PRECIP} <- nom.QINSUR"],
     f"line 2: cfe.{PRECIP} is already connected on line 1"),
    (["lstm", "lstm_rust", "cfe"], [f"cfe.{PRECIP} <- lstm.land_surface_water__runoff_depth"],
     'lstm_rust also offer "land_surface_water__runoff_depth": ngen can\'t tell them apart'),
    (None, ["cfe.water_potential_evaporation_flux <- sloth.sloth_ground_temperature"],
     'sloth can\'t output "sloth_ground_temperature" here'),
], ids=["format", "model", "input", "forcing", "itself", "source", "output", "units", "twice", "twins", "sloth"])
def test_a_connection_that_cant_be_used_fails_the_step_saying_why_and_writes_nothing(
        tmp_path, models, lines, problem):
    done, built = build(tmp_path, {"models": models or ["sloth", "nom", "cfe"], "connections": lines})
    assert done.returncode == 1 and "ngen-realization-builder: the connections can't be used:" in done.stderr
    assert problem in done.stderr and built is None


def renaming(output, alias):
    """Upstream's sloth -> nom -> cfe with NOM offering `output` under `alias`."""
    renamed = json.loads(json.dumps(SLOTH_NOM_CFE))
    modules(renamed)["NoahOWP"]["variables_names_map"][output] = alias
    return renamed


@pytest.mark.parametrize("alias, line", [
    ("sloth_pet", "cfe.water_potential_evaporation_flux <- sloth.sloth_pet"),
    ("APCP_surface", f"cfe.{PRECIP} <- forcing.APCP_surface"),
], ids=["output", "forcing"])
def test_a_name_another_module_offers_under_a_rename_is_ambiguous(tmp_path, alias, line):
    done, built = build(tmp_path, {"models": ["sloth", "nom", "cfe"], "connections": [line]}, renaming("QINSUR", alias))
    assert done.returncode == 1 and f'nom also offer "{alias}": ngen can\'t tell them apart' in done.stderr


WITHOUT_NOM = {**CATALOG.value, "models": {k: v for k, v in CATALOG.value["models"].items() if k != "nom"}}


@pytest.mark.parametrize("models, catalog, problem", [
    (["sloth", "nom", "nom"], CATALOG.value, "connections need each model once in the chain"),
    (["sloth", "nom", "cfe"], WITHOUT_NOM, "the model catalog doesn't know nom"),
], ids=["twice", "uncatalogued"])
def test_a_chain_the_catalog_cant_check_fails_the_step_saying_why(tmp_path, models, catalog, problem):
    done, built = build(tmp_path, {"models": models, "connections": [f"cfe.{PRECIP} <- forcing.APCP_surface"]},
                        catalog=catalog)
    assert done.returncode == 1 and f"ngen-realization-builder: {problem}" in done.stderr and built is None


def test_every_problem_is_listed_at_once(tmp_path):
    done, _ = build(tmp_path, {"models": ["sloth", "nom", "cfe"],
                               "connections": ["cfe.precip <- forcing.APCP_surface", "nom.PRCPNONC <- cfe.RAIN_RATE"]})
    assert "line 1: cfe has no input" in done.stderr and "line 2: units" in done.stderr


# ---- the chain schema


def test_a_1_1_0_chain_may_carry_connections_one_per_line():
    assert config_problems({"models": ["sloth", "nom", "cfe"]}, CHAIN_11) == []
    assert config_problems({"models": ["nom"], "connections": ["nom.PRCPNONC <- forcing.APCP_surface"]}, CHAIN_11) == []
    assert config_problems({"models": ["nom"], "connections": ["nom.PRCPNONC = forcing.APCP_surface"]}, CHAIN_11)
    assert config_problems({"models": ["nom"], "connections": ["nom.PRCPNONC <- forcing.A\n"]}, CHAIN_11)


def test_1_1_0_takes_every_1_0_0_chain():
    assert CHAIN_11["properties"]["models"] == CHAIN_10["properties"]["models"]
    assert {k: v for k, v in CHAIN_11.items() if k not in ("properties", "description")} == \
        {k: v for k, v in CHAIN_10.items() if k not in ("properties", "description")}


# ---- the catalog


def test_the_catalog_is_a_catalog_of_every_chain_model_in_the_image_ngiab_run_runs():
    schema = entry(CATALOG.type.id, CATALOG.type.version).json_schema
    assert config_problems(CATALOG.value, schema) == []
    assert set(CATALOG.value["models"]) == set(CHAIN_11["properties"]["models"]["items"]["enum"])
    assert CATALOG.value["image"] == entry("hydrowf/ngiab-run", "2.6.0").image
    units = {u for m in CATALOG.value["models"].values() for side in ("inputs", "outputs") for u in m[side].values()}
    assert units - {""} <= set(CATALOG.value["units"])


CHAINS = {"dhbv2": ["dhbv2"], "lstm": ["lstm"], "lstm_rust": ["lstm_rust"], "nom-cfe": ["nom", "cfe"],
          "sloth-nom-casam": ["sloth", "nom", "casam"], "sloth-nom-cfe-lstm": ["sloth", "nom", "cfe", "lstm"],
          "sloth-nom-cfe": ["sloth", "nom", "cfe"], "snow17-nom-sac-sma": ["snow17", "nom", "sac-sma"],
          "snow17-sac-sma": ["snow17", "sac-sma"]}


@pytest.mark.parametrize("chain", sorted(CHAINS))
def test_every_name_upstreams_wiring_uses_is_in_the_catalog(chain):
    """Upstream's realizations (built by ngiab-models in its image) map only names the catalog knows: a model's input
    to a forcing variable or some model's output (SLoTH's too: upstream warns when a chain lacks it), or a model's
    output to the name it offers it under."""
    realization = json.loads((FIXTURES / "chains" / f"{chain}.json").read_text())
    built = realization["global"]["formulations"][0]["params"]["modules"]
    models = CHAINS[chain]
    assert len(built) == len(models)
    offered = set(CATALOG.value["forcing"]) | {o for m in CATALOG.value["models"].values() for o in m["outputs"]}
    for model, module in zip(models, built):
        known = CATALOG.value["models"][model]
        for key, name in (module["params"].get("variables_names_map") or {}).items():
            assert key in known["inputs"] and name in offered or key in known["outputs"], (model, key, name)


def test_the_builders_script_has_nothing_argo_would_evaluate():
    [script] = BUILDER.files.values()
    assert "{{" not in script and "$(" not in script


# ---- the pipelines

NEW = [("hydrowf/ngen-build-realization", "0.2.0"), ("hydrowf/ngiab-simulation", "0.15.0"),
       ("hydrowf/ngiab-simulation-on-basin", "0.4.0")]
CHAINS_USED = ["hydrowf/sloth-nom-cfe-chain@0.1.0", "hydrowf/sloth-nom-cfe-raw-rain-chain@0.1.0"]


@pytest.mark.parametrize("pipeline", NEW, ids=lambda p: p[0].split("/")[1])
def test_the_pipelines_take_either_chain_version_and_pin_the_catalog_of_the_image_they_run(pipeline):
    found = find_pipeline(ENTRIES, *pipeline)
    chains = next(p for p in found.inputs if p.name in ("chain", "chains"))
    assert [f"{s.id}@{s.version}" for s in chains.schemas] == [
        "hydrowf/ngen-model-chain@1.0.0", "hydrowf/ngen-model-chain@1.1.0"]
    [builder] = [s for s in found.steps if s.tool.id == BUILDER.id]
    assert builder.tool.version == "0.2.0"
    assert builder.inputs["catalog"].config.key() == (CATALOG.id, CATALOG.version)
    images = {entry(s.tool.id, s.tool.version).image for s in found.steps if s.tool.id == "hydrowf/ngiab-run"}
    assert images <= {CATALOG.value["image"]}       # a new NGIAB image needs a catalog probed in it


def test_each_branch_builds_its_chain_with_the_catalog():
    values = {"feature": "gage-01031510", "start_date": "2017-10-01", "end_date": "2017-10-08",
              "hydrofabric": "s3://my-bucket/hf.gpkg", "chains": CHAINS_USED}
    workflow = render(find_pipeline(ENTRIES, "hydrowf/ngiab-simulation", "0.15.0"), ENTRIES, values,
                      lambda image: None, name="job-1")
    steps = {t["name"]: t for t in workflow["spec"]["templates"]}
    workdir = BUILDER.workdir
    for n, chain in enumerate(CHAINS_USED, 1):
        step = steps[f"step-chain-to-realization-{n}"]
        assert step["container"]["args"] == [f"{workdir}/.hydrowf/build_realization.py", f"{workdir}/inputs/chain.json",
                                             f"{workdir}/inputs/catalog.json", f"{workdir}/realization.json"]
        given = {a["name"]: json.loads(a["raw"]["data"]) for a in step["inputs"]["artifacts"]
                 if a["name"] in ("chain", "catalog")}
        assert given["catalog"] == CATALOG.value
        assert given["chain"] == entry(*chain.split("@")).value
    catalog = f"{CATALOG.id}@{CATALOG.version}"
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "chain-to-realization-1/chain": CHAINS_USED[0], "chain-to-realization-1/catalog": catalog,
        "chain-to-realization-2/chain": CHAINS_USED[1], "chain-to-realization-2/catalog": catalog}


def test_the_example_chain_with_a_connection_builds(tmp_path):
    chain = entry("hydrowf/sloth-nom-cfe-raw-rain-chain", "0.1.0")
    assert config_problems(chain.value, CHAIN_11) == []
    done, built = build(tmp_path, chain.value)
    assert done.returncode == 0, done.stderr
    assert modules(built)["CFE"]["variables_names_map"][PRECIP] == "APCP_surface"
