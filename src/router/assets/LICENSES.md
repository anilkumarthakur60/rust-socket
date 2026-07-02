# Vendored third-party scripts

Served by the dashboard at `/dashboard/assets/` and embedded in the binary,
so the admin UI loads no code from a CDN.

| File | Package | Source | SHA-256 |
|---|---|---|---|
| `alpine-3.17.4.min.js` | [Alpine.js](https://alpinejs.dev) 3.17.4 | npm `alpinejs@3.17.4` `dist/cdn.min.js` | `232519394c6c8fdba6f362b1d9da16106db513cdbf899011f00daab4051df31c` |
| `chart-4.4.2.umd.js` | [Chart.js](https://www.chartjs.org) 4.4.2 | npm `chart.js@4.4.2` `dist/chart.umd.js` | `c7e2cbfb0348f9901decc497f316c1fea8420209b610412ffb88fd3d516f9d30` |

Both hashes were checked against the npm package contents (as published by
jsDelivr) and against copies downloaded from jsDelivr and unpkg. To upgrade,
download the new versions, verify them the same way, rename the files with
the new version, and update `src/router/admin.rs` and both dashboard pages.

## Licenses

Both packages are released under the MIT License:

```
Copyright (c) 2019-2024 Caleb Porzio and contributors (Alpine.js)
Copyright (c) 2014-2024 Chart.js Contributors (Chart.js)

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
