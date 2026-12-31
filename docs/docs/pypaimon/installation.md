---
title: "Installation"
description: "Install PyPaimon, select optional dependencies, or build the Python package from this source checkout."
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Installation

Install PyPaimon in the Python environment used by your application. The base
package supports Python 3.6 and newer; optional integrations have higher minimum
versions. For the examples in this guide, use Python 3.10 or newer, or Python 3.11
or newer if you need Vortex.

## Install the package

Create and activate a virtual environment. On macOS or Linux:

```shell
python3 -m venv .venv
source .venv/bin/activate
python -m pip install pypaimon
```

On Windows, activate the environment with `.venv\Scripts\activate` instead.

The package includes the core catalog, table, Arrow, and pandas APIs, as well as
the `paimon` command. Core table reads and writes do not require a JVM or a
running Flink or Spark cluster.

On Python 3.10 and newer, installation includes `pypaimon-rust>=0.6.0rc2`.
The `native.enabled` catalog option defaults to `true`. It selects Rust for supported
filesystem and REST catalog operations, split planning, reads, writes, updates
and commits. Native filesystem and REST catalogs return a `RustTable` for ordinary
Paimon tables, Format tables and Object tables. Use the same builder to create
the writer and committer for a batch. Format tables publish staged files on
commit. Object tables support reads only.

To use Python for all these operations, choose the backend when opening the catalog
or table by path.

```python
from pypaimon import CatalogFactory, Table

catalog = CatalogFactory.create({"warehouse": "/tmp/warehouse", "native.enabled": False})
table = catalog.get_table("default.orders")
by_path = Table.from_path("/tmp/warehouse/default.db/orders", {"native.enabled": False})
```

The setting belongs to the client. Table copies and branch changes preserve the
selected backend. Python 3.6–3.9 default to Python execution. With native execution
enabled, a missing extension or an unsupported operation raises an error. To use a
Python-only feature, reopen the catalog or table with `native.enabled=false`.
PyPaimon never retries a failed native operation through the Python backend.
When upgrading PyPaimon, install the matching `pypaimon-rust` release. Native
operations call its APIs directly without probing for older versions.

## Optional dependencies

Install only the extras needed by your workload. Quote package names containing
brackets so shells such as zsh do not interpret them as filename patterns.
The minimum versions below reflect this checkout's package requirements;
dependency availability can also depend on the operating system.

| Workload | Install | Python requirement |
| --- | --- | --- |
| Distributed Ray processing | `python -m pip install 'pypaimon[ray]'` | 3.8+ |
| Daft DataFrames | `python -m pip install 'pypaimon[daft]'` | 3.10+ |
| PyTorch datasets | `python -m pip install 'pypaimon[torch]'` | Must also satisfy the selected PyTorch version |
| SQL queries | `python -m pip install 'pypaimon[sql]'` | 3.10+ |
| Conditional merge expressions on the Python backend | `python -m pip install 'pypaimon[datafusion]'` | 3.10+ |
| HDF5 import | `python -m pip install 'pypaimon[hdf5]'` | 3.8+ |
| ROSBag import | `python -m pip install 'pypaimon[rosbag]'` | 3.10+ |
| LeRobot datasets | `python -m pip install 'pypaimon[lerobot]'` | 3.10+ |
| Mosaic files | `python -m pip install 'pypaimon[mosaic]'` | 3.9+ |
| Lance dataset export | `python -m pip install 'pypaimon[lance]'` | 3.10+ |
| Vortex files | `python -m pip install 'pypaimon[vortex]'` | 3.11+ |
| IVF-PQ vector indexes | `python -m pip install 'pypaimon[vindex]'` | 3.9+ |
| Full-text indexes | `python -m pip install 'pypaimon[full-text]'` | 3.8+ |
| Native HDFS access | `python -m pip install 'pypaimon[hdfs]'` | 3.10+, non-Windows |

Extras can be combined, for example:

```shell
python -m pip install 'pypaimon[daft,ray]'
```

For Python storage clients, see [Catalogs and Tables](./catalogs),
[HDFS and OSS](./filesystems) and [PyJindoSDK](./pyjindosdk-support).
Parquet and the multimodal API's default file formats do not require a
file-format extra.

## Install from source

Development builds on Python 3.10+ require the Rust bindings from the
[revision pinned in CI](https://github.com/apache/paimon/blob/@@BRANCH@@/.github/workflows/ci-python.yml).
Build and install that wheel before installing PyPaimon from this checkout.
The published `pypaimon-rust` 0.6.0 RC2 wheel lacks some of these bindings.

Run the following command from the repository root to install the Python module.

```shell
python -m pip install ./paimon-python
```

For local Python development, use pip with dependency-group support to install
the editable project and development tools together:

```shell
cd paimon-python
python -m pip install -e . --group dev
```

To produce a source archive and wheel, run from `paimon-python/`:

```shell
python -m pip install --group build
python -m build
```

The source archive and wheel are written to `dist/` with the same version.
Development versions append the Git commit date, for example `2.2.dev20260927`.
Install the wheel with `python -m pip install dist/*.whl`.

## Optional OSS C++ backend

Native reads, writes and commits share the same OSS backend and credentials.
OpenDAL's built-in OSS service is the default (`fs.oss.impl=legacy`).
Set `fs.oss.impl=jindo` or `fs.oss.impl=cpp` to select an SDK.

The C++ backend requires a `pypaimon-rust` build with `storage-oss-cpp`
and bridge discovery, plus `pypaimon_oss_cpp` on each worker. Writes need
the ABI v3 bridge. ABI v2 supports reads only. Set
`fs.oss.cpp.library.path` only for a manually installed bridge. Use `spawn`
for workers. With `native.enabled=false` and `fs.oss.impl=cpp`, Python I/O
uses Jindo by default. Set `fs.oss.python.impl=legacy` to use PyArrow instead.

## Verify the installation

```shell
python -c "from pypaimon import CatalogFactory, Schema; print('PyPaimon is ready')"
paimon --help
```

Continue with the [Quick Start](./quick-start). Install compute or media extras
in the worker environment as well when running distributed jobs.
