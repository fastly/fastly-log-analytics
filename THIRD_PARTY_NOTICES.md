# Third-Party Notices

> **AI Assisted draft — requires review by Fastly Legal / OSPO before release.**
> This file records what the repository shows about third-party code and data it
> vendors or depends on. It is not a legal opinion and draws no legal conclusions.
> Entries marked "Source and license to be confirmed" could not be established
> from files in this repository or installed package metadata.

Fastly Log Analytics is licensed under the [Apache License 2.0](LICENSE). The
files and dependencies below are third-party and remain under their own terms.

## Vendored files

### Grafana Faro Web SDK

- **Files:** `backend/static/faro-web-sdk-v2.10.0.iife.js`, `backend/static/faro-web-sdk-v2.13.0.iife.js`
- **Upstream:** `package/dist/bundle/faro-web-sdk.iife.js` from the `@grafana/faro-web-sdk` npm package, versions 2.10.0 and 2.13.0 (`https://registry.npmjs.org/@grafana/faro-web-sdk`), per `compute/cloud/src/logging/rum.rs` and `backend/core/faro_versions.py`. The vendored bundles are checked against SHA-256 digests in `compute/cloud/src/logging/rum.rs`.
- **License:** Source and license to be confirmed. The bundles carry no license header, and the package is not installed locally, so its license could not be read from package metadata.

### DuckDB Parquet extension (WebAssembly)

- **File:** `frontend/vendor/duckdb-extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm`
- **Upstream:** `https://extensions.duckdb.org`, DuckDB `v1.5.4`, per `frontend/vendor/duckdb-extensions/manifest.json` (which also records the file's SHA-256 digest).
- **License:** Source and license to be confirmed for the extension binary itself. For reference, the installed `@duckdb/duckdb-wasm` npm package that loads it (1.33.1-dev57.0) declares `MIT` in its package metadata.

### World map TopoJSON

- **File:** `frontend/public/geo/world.topo.json`
- **Upstream:** Natural Earth 1:50m Cultural Vectors, Admin 0 – Countries (`geojson/ne_50m_admin_0_countries.geojson` in `https://github.com/nvkelso/natural-earth-vector`, commit `9380cca83db5`). Made with Natural Earth.
- **Changes:** France's overseas departments (French Guiana, Guadeloupe, Martinique, Réunion, Mayotte) split into their own features; each feature keyed by its ISO 3166-1 alpha-3 code and named with its English region name; converted to TopoJSON and simplified with `topojson-server` and `topojson-simplify`.
- **License:** Public domain, per the Natural Earth terms of use (`https://www.naturalearthdata.com/about/terms-of-use/`).

### DMA boundaries GeoJSON

- **File:** `frontend/public/geo/dma.geojson`
- **Upstream:** `nielsentopo.json` in `https://github.com/simzou/nielsen-dma` (same 206 DMA codes and names), converted to GeoJSON. That repository's README says it was converted from a GeoCommons shapefile that is no longer online.
- **License:** Not established. The upstream repository has no license file, and the DMA regions, codes and names are Nielsen's market definitions. Needs Legal review before release.

### ASN names table

- **File:** `frontend/public/geo/asn-names.tsv`
- **Upstream:** RIPE NCC's published AS names list (`https://ftp.ripe.net/ripe/asnames/asn.txt`), with the network handle prefix removed from each name.
- **License:** RIPE NCC terms of use for this file to be confirmed by Legal.

## LGPL-3.0 runtime dependencies

These are installed as dependencies, not vendored into this repository.

| Package | Version (lockfile / installed) | License (package metadata) | Note |
| --- | --- | --- | --- |
| `psycopg` | 3.3.6 | `LGPL-3.0-only` | PostgreSQL driver for the High-Scale metadata store; declared in `pyproject.toml` as `psycopg[binary]`. |
| `psycopg-binary` | 3.3.6 | `LGPL-3.0-only` | Pre-built binary distribution pulled in by the `psycopg[binary]` extra. |
| `psycopg-pool` | 3.3.3 | `LGPL-3.0-only` | Connection pool for `psycopg`; declared in `pyproject.toml`. |
| `@img/sharp-libvips-*` | 1.3.4 | `LGPL-3.0-or-later` | Optional platform-specific libvips binaries for `sharp` (Apache-2.0), which `next` lists as an optional dependency in `frontend/package-lock.json`. |
