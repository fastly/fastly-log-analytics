# Third-Party Notices

> **AI Assisted draft — requires review by Fastly Legal / OSPO before release.**
> This file records third-party code and data that this repository vendors or
> depends on, along with upstream license notices established from their source
> repositories and package metadata. It is not a legal opinion and draws no legal
> conclusions. See the DMA boundaries entry below for an open licensing review item.

Fastly Log Analytics is licensed under the [Apache License 2.0](LICENSE). The
files and dependencies below are third-party and remain under their own terms.

## Vendored files

### Grafana Faro Web SDK

- **Files:** `backend/static/faro-web-sdk-v2.10.0.iife.js`, `backend/static/faro-web-sdk-v2.13.0.iife.js`
- **Upstream:** `package/dist/bundle/faro-web-sdk.iife.js` from the `@grafana/faro-web-sdk` npm package, versions 2.10.0 and 2.13.0 (`https://github.com/grafana/faro-web-sdk`, `https://registry.npmjs.org/@grafana/faro-web-sdk`), per `compute/cloud/src/logging/rum.rs` and `backend/core/faro_versions.py`. The vendored bundles are checked against SHA-256 digests in `compute/cloud/src/logging/rum.rs`.
- **License:** `Apache-2.0` (`@grafana/faro-web-sdk` and `@grafana/faro-core` by Grafana Labs; bundled `web-vitals` by Google LLC; bundled `@opentelemetry/api` and `@opentelemetry/otlp-transformer` by the OpenTelemetry Authors), with bundled `ua-parser-js` `1.0.41` under `MIT`.

<details>
<summary>Bundled MIT license notice (ua-parser-js 1.0.41)</summary>

```text
MIT License

Copyright (c) 2012-2025 Faisal Salman <f@faisalman.com>

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

</details>

### DuckDB Parquet extension (WebAssembly)

- **File:** `frontend/vendor/duckdb-extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm`
- **Upstream:** `https://extensions.duckdb.org`, DuckDB `v1.5.4` (`https://github.com/duckdb/duckdb`), per `frontend/vendor/duckdb-extensions/manifest.json` (which also records the file's SHA-256 digest). Loaded by `@duckdb/duckdb-wasm` (`MIT`).
- **License:** `MIT` (DuckDB and its in-tree Parquet extension, Copyright 2018-2026 Stichting DuckDB Foundation), incorporating in-tree `third_party/` format definitions and compression codecs under `Apache-2.0` (`parquet`, `thrift`), `MIT` (`brotli`, `miniz`), `BSD-3-Clause` (`snappy`, `zstd`), and `BSD-2-Clause` (`lz4`).

<details>
<summary>DuckDB and compiled-in codec license notices</summary>

```text
DuckDB
Copyright 2018-2026 Stichting DuckDB Foundation

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

---

Brotli
Copyright (c) 2009, 2010, 2013-2016 by the Brotli Authors.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.  IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.

---

miniz
Copyright 2013-2014 RAD Game Tools and Valve Software
Copyright 2010-2014 Rich Geldreich and Tenacious Software LLC

All Rights Reserved.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.

---

Snappy
Copyright 2011, Google Inc.
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are
met:

    * Redistributions of source code must retain the above copyright
notice, this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above
copyright notice, this list of conditions and the following disclaimer
in the documentation and/or other materials provided with the
distribution.
    * Neither the name of Google Inc. nor the names of its
contributors may be used to endorse or promote products derived from
this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
"AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

---

Zstandard
BSD License

For Zstandard software

Copyright (c) 2016-present, Facebook, Inc. All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

 * Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.

 * Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

 * Neither the name Facebook nor the names of its contributors may be used to
   endorse or promote products derived from this software without specific
   prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

---

LZ4 Library
Copyright (c) 2011-2020, Yann Collet
All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

* Redistributions of source code must retain the above copyright notice, this
  list of conditions and the following disclaimer.

* Redistributions in binary form must reproduce the above copyright notice, this
  list of conditions and the following disclaimer in the documentation and/or
  other materials provided with the distribution.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

</details>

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
- **Upstream:** IPtoASN combined IPv4+IPv6 database (`https://iptoasn.com/data/ip2asn-combined.tsv.gz`, maintained by Frank Denis), deduplicated by Autonomous System Number with unrouted entries omitted, leading RIR handle prefixes normalized, and two-letter ISO country codes appended.
- **License:** Public domain under the Open Data Commons Public Domain Dedication and License v1.0 (`PDDL-1.0`, `https://opendatacommons.org/licenses/pddl/1-0/`).

## LGPL-3.0 runtime dependencies

These are installed as dependencies, not vendored into this repository.

| Package | Version (lockfile / installed) | License (package metadata) | Note |
| --- | --- | --- | --- |
| `psycopg` | 3.3.6 | `LGPL-3.0-only` | PostgreSQL driver for the High-Scale metadata store; declared in `pyproject.toml` as `psycopg[binary]`. |
| `psycopg-binary` | 3.3.6 | `LGPL-3.0-only` | Pre-built binary distribution pulled in by the `psycopg[binary]` extra. |
| `psycopg-pool` | 3.3.3 | `LGPL-3.0-only` | Connection pool for `psycopg`; declared in `pyproject.toml`. |
| `@img/sharp-libvips-*` | 1.3.4 | `LGPL-3.0-or-later` | Optional platform-specific libvips binaries for `sharp` (Apache-2.0), which `next` lists as an optional dependency in `frontend/package-lock.json`. |
