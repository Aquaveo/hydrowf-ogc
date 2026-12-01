JSON schemas the catalog tests validate against, offline:

- `item-spec/`, `collection-spec/`, `catalog-spec/`: STAC 1.1.0, from https://schemas.stacspec.org/v1.1.0/
  (the STAC specification, Apache-2.0).
- `geojson/`: GeoJSON Feature and Geometry, from https://geojson.org/schema/ (referenced by the Item schema).

Fetched once, unchanged. tests/test_catalog.py registers each file under its URL, so `$ref`s resolve locally.
