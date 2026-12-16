"""Write the model catalog (schema hydrowf/ngen-model-catalog) of one NGIAB image: each model chain model's BMI inputs
and outputs with their units, the forcing variables, and which units ngen can convert between (hydrowf-core design
module-connections.md 3.2). Run by a maintainer in a container of the image, from a run folder ngiab-models prepared:

    docker run --rm --network none -v <run folder>:/src:ro -v $PWD/tools/ngen-catalog:/p:ro --entrypoint sh <image> \
        -c 'cp -r /src /work && cd /work && python3 /p/probe.py <image>' > catalog.json

Each model is initialized on one catchment's config file and asked through its own BMI; C++ models (casam, sloth)
can't be called from Python, so theirs are written here from their source."""
import ctypes as C
import glob
import importlib
import json
import os
import re
import subprocess
import sys

LIBS = "/dmod/shared_libs/"
NAME = 2048                                    # BMI_MAX_VAR_NAME
C_SLOTS = {"initialize": 1, "get_input_item_count": 6, "get_output_item_count": 7, "get_input_var_names": 8,
           "get_output_var_names": 9, "get_var_units": 12}   # offsets in bmi-c 2.0's struct Bmi (slot 0 is data)

# LASAM (liblasambmi), from NOAA-OWP/LGAR-C bmi_lgar.hxx and GetVarUnits; every name is in the image's library.
CASAM = {
    "inputs": {"precipitation_rate": "mm h^-1", "potential_evapotranspiration_rate": "mm h^-1",
               "soil_temperature_profile": "K"},
    "outputs": {"soil_moisture_wetting_fronts": "none", "soil_depth_layers": "m", "soil_depth_wetting_fronts": "m",
                "soil_num_wetting_fronts": "none", "precipitation": "m", "potential_evapotranspiration": "m",
                "actual_evapotranspiration": "m", "surface_runoff": "m", "giuh_runoff": "m", "soil_storage": "m",
                "total_discharge": "m", "infiltration": "m", "percolation": "m",
                "conceptual_reservoir_to_stream_discharge": "m", "mass_balance": "m"},
}
# SLoTH outputs the constants its model_params name; these are the ones the NGIAB preprocessor gives it
# (create_realization.ALL_SLOTH_MODEL_PARAMS, "(size,type,units,location)").
SLOTH = {
    "inputs": {},
    "outputs": {"sloth_ice_fraction_schaake": "m", "sloth_ice_fraction_xinanjiang": "1",
                "sloth_soil_moisture_profile": "1", "sloth_soil_temperature_profile": "K", "sloth_soil_storage": "m",
                "sloth_soil_storage_change": "m", "sloth_num_wetting_fronts": "1",
                "sloth_soil_moisture_wetting_fronts": "1", "sloth_soil_depth_wetting_fronts": "m",
                "sloth_Qb_topmodel": "m h^-1", "sloth_Qv_topmodel": "m h^-1", "sloth_global_deficit": "m",
                "sloth_pet": "m s-1", "sloth_ground_temperature": "K"},
}


def config(folder):
    return sorted(glob.glob(f"./config/cat_config/{folder}/*"))[0]


def ask(call, handle):
    """Both sides' names and units, through call(function name, handle, *args)."""
    sides = {}
    for side in ("input", "output"):
        count = C.c_int()
        call(f"get_{side}_item_count", handle, C.byref(count))
        buffers = [C.create_string_buffer(NAME) for _ in range(count.value)]
        call(f"get_{side}_var_names", handle, (C.c_char_p * count.value)(*[C.addressof(b) for b in buffers]))
        units = {}
        for b in buffers:
            unit = C.create_string_buffer(NAME)
            call("get_var_units", handle, b.value, unit)
            units[b.value.decode()] = unit.value.decode()
        sides[f"{side}s"] = units
    return sides


def c_model(library, register, init):
    bmi = (C.c_void_p * 64)()                  # room for every slot of struct Bmi
    getattr(C.CDLL(LIBS + library), register)(bmi)

    def call(name, handle, *args):
        types = [C.c_char_p if isinstance(a, bytes) else C.c_void_p for a in args]
        return C.CFUNCTYPE(C.c_int, C.c_void_p, *types)(bmi[C_SLOTS[name]])(handle, *args)
    if call("initialize", bmi, init.encode()) != 0:
        sys.exit(f"probe: {library} didn't initialize on {init}")
    return ask(call, bmi)


def fortran_model(library, init):
    iso = C.CDLL(LIBS + "libiso_c_bmi.so", C.RTLD_GLOBAL)
    handle = C.c_void_p()
    C.CDLL(LIBS + library, C.RTLD_GLOBAL).register_bmi(C.byref(handle))

    def call(name, h, *args):
        return getattr(iso, name)(C.byref(h), *args)
    if call("initialize", handle, init.encode()) != 0:
        sys.exit(f"probe: {library} didn't initialize on {init}")
    return ask(call, handle)


def python_model(path, init):
    module, name = path.rsplit(".", 1)
    model = getattr(importlib.import_module(module), name)()
    model.initialize(init)
    return {f"{side}s": {v: model.get_var_units(v) for v in getattr(model, f"get_{side}_var_names")()}
            for side in ("input", "output")}


WRITTEN = ("sloth", "casam")
MODELS = {                                     # the chain's names (schema hydrowf/ngen-model-chain)
    "sloth": lambda: {"source": "written", **SLOTH},
    "nom": lambda: fortran_model("libsurfacebmi.so", config("NOAH-OWP-M")),
    "cfe": lambda: c_model("libcfebmi.so.1.0.0", "register_bmi_cfe", config("CFE")),
    "casam": lambda: {"source": "written", **CASAM},
    "snow17": lambda: fortran_model("libsnow17bmi.so", config("SNOW17")),
    "sac-sma": lambda: fortran_model("libsacbmi.so", config("SAC-SMA")),
    "lstm": lambda: python_model("lstm.bmi_lstm.bmi_LSTM", config("lstm")),
    "lstm_rust": lambda: c_model("librust_lstm_1025.so", "register_bmi_lstm", config("lstm")),
    "dhbv2": lambda: python_model("dhbv2.mts_bmi.MtsDeltaModelBmi", config("dhbv2")),
}


def forcing():
    """The forcing file's variables with their units, and the CSDMS names ngen's forcing provider also answers to
    (read from the ngen binary; their units are the provider's to convert, so none is given)."""
    import netCDF4
    with netCDF4.Dataset("./forcings/forcings.nc") as nc:
        found = {n: getattr(v, "units", "") for n, v in nc.variables.items()
                 if n not in ("time", "Time", "ids", "catchment-id")}
    with open("/dmod/bin/ngen-serial", "rb") as f:
        aliases = set(re.findall(rb"\0((?:atmosphere|land_surface)_[a-z_~]+)\0", f.read()))
    return {**found, **{a.decode(): "" for a in sorted(aliases)}}


def unit_groups(units):
    """Each unit string's group: units in one group convert into each other (UDUNITS, as ngen converts); a string
    UDUNITS can't read has none, and ngen passes its values through as they are."""
    ud = C.CDLL("libudunits2.so.0")
    ud.ut_read_xml.restype = C.c_void_p
    ud.ut_parse.restype = C.c_void_p
    ud.ut_parse.argtypes = [C.c_void_p, C.c_char_p, C.c_int]
    ud.ut_are_convertible.argtypes = [C.c_void_p, C.c_void_p]
    ud.ut_set_error_message_handler(ud.ut_ignore)
    system = ud.ut_read_xml(None)
    parsed = {u: ud.ut_parse(system, u.encode(), 0) for u in sorted(units) if u}
    groups = {}
    for unit, p in parsed.items():
        if not p:
            groups[unit] = None
            continue
        groups[unit] = next((g for other, g in groups.items() if g and ud.ut_are_convertible(p, parsed[other])),
                            unit)                # named after its first unit, in sorted order
    return groups


def probed(name):
    """One model's names, from a process of its own: the Fortran models' libraries share symbol names, and loaded
    into one process they call each other's code."""
    done = subprocess.run([sys.executable, __file__, "--model", name], capture_output=True, text=True)
    if done.returncode != 0:
        sys.exit(f"probe: {name} failed: {done.stderr.strip()[-500:]}")
    return {"source": "probed", **json.loads(done.stdout)}


def catalog(image):
    models = {name: probe() if name in WRITTEN else probed(name) for name, probe in MODELS.items()}
    variables = forcing()
    units = {u for m in models.values() for side in ("inputs", "outputs") for u in m[side].values()}
    units |= set(variables.values())
    return {"image": image, "forcing": variables, "models": models, "units": unit_groups(units)}


if __name__ == "__main__":
    if sys.argv[1] == "--model":
        out = os.dup(1)
        os.dup2(2, 1)                          # the model's own chatter (Fortran writes to fd 1) goes to stderr
        value = MODELS[sys.argv[2]]()
        sys.stdout.flush()
        os.dup2(out, 1)
    else:
        value = catalog(sys.argv[1])
    print(json.dumps(value, indent=1))
