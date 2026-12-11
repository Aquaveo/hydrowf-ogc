# Realizations the ngen-realization schema is tested with

- `ngen/`: every `data/**/*realization*.json` in NOAA-OWP/ngen at commit
  aa08489c7804b89c232465bb9e2d9ac650f03b86 (path separators turned into `__`), unchanged. Apache-2.0, see
  `ngen/LICENSE`.
- `chains/`: what ngiab-preprocess (the image `hydrowf/ngiab-models` runs) writes for each model chain:
  `data_processing.create_realization.create_modular_realization(folder, 2017-10-01, 2018-05-01, chain)`, with
  the chain in the file name.

`tests/test_ngen_realization.py` removes the per-run keys (`time`, `global.forcing`, `output_root`, `routing`)
before checking a file against the schema.
