---
title: "HDFS and OSS"
description: "Configure HDFS and ViewFS clients and protect concurrent OSS metadata commits with Python FileIO."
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

# HDFS and OSS

These settings apply to Python `FileIO`, which you can use through
`FileIO.get()` or a catalog opened with `native.enabled=false`. For Rust
storage backends, see [Installation](./installation#optional-oss-c-backend)
and [PyJindoSDK](./pyjindosdk-support).

## HDFS and ViewFS

For `hdfs://` and `viewfs://` URIs, Python FileIO defaults to
[`hdfs-native`](https://github.com/Kimahriman/hdfs-native), a Rust client
with PyO3 bindings. It speaks the HDFS protocol directly, so it needs no
Hadoop installation, JDK, `libhdfs`, `CLASSPATH` or `LD_LIBRARY_PATH`.
Install the [`hdfs` extra](./installation#optional-dependencies) where supported.

To use the PyArrow client with `libhdfs` and a JVM, including on older Python
versions, select it when creating the catalog.

```python
from pypaimon import CatalogFactory

catalog = CatalogFactory.create({
    "warehouse": "hdfs://ns1/warehouse",
    "native.enabled": "false",
    "hdfs.client.impl": "pyarrow",
})
```

The `hdfs.client.impl` option selects the HDFS client within Python FileIO.
If the default client fails to load or initialize with `ImportError` or
`RuntimeError`, Python FileIO logs a warning and tries PyArrow. Set
`hdfs.client.fallback-to-pyarrow=false` to propagate the failure instead.
This setting does not change the table's execution backend.

### Cluster configuration

The client needs NameNode addresses, high-availability failover groups and
any ViewFS mount tables. You can combine three configuration sources.
Catalog options take precedence over XML.

1. **Local XML.** Set `HADOOP_CONF_DIR` or `hdfs.conf-dir` to a directory
   containing `core-site.xml` and `hdfs-site.xml`.
2. **Catalog options.** PyPaimon forwards Hadoop keys beginning with `dfs.`,
   `fs.`, `hadoop.`, `ipc.` or `io.` unchanged. A REST catalog can return
   them in its response, so workers need no local XML files.
3. **Additional keys.** Pass `hdfs.config.<key>` to forward any other Hadoop
   setting as `<key>`.

The following catalog maps `viewfs://cluster/prod` to `hdfs://ns1/prod`.

```python
from pypaimon import CatalogFactory

catalog = CatalogFactory.create({
    "warehouse": "viewfs://cluster/prod/warehouse",
    "native.enabled": "false",
    "dfs.nameservices": "ns1",
    "dfs.ha.namenodes.ns1": "nn1,nn2",
    "dfs.namenode.rpc-address.ns1.nn1": "host-1:8020",
    "dfs.namenode.rpc-address.ns1.nn2": "host-2:8020",
    "fs.viewfs.mounttable.cluster.link./prod": "hdfs://ns1/prod",
})
```

### Kerberos

A secured cluster still needs the GSSAPI system library
(`libgssapi-krb5-2` on Debian/Ubuntu, `krb5` via Homebrew on macOS,
`krb5-libs` on RHEL) plus a `krb5.conf`. See the
[filesystem catalog examples](./catalogs#create-catalog)
for keytab and ticket cache configuration.

## OSS metadata commits

Install `pypaimon[oss]` (legacy PyArrow data access) or `pypaimon[jindo]`
(Jindo data access). Both include `oss2` for atomic metadata writes.
Configure `fs.oss.accessKeyId`, `fs.oss.accessKeySecret` and `fs.oss.endpoint`,
plus `fs.oss.securityToken` when using STS. An endpoint without a scheme uses
HTTPS for metadata writes. Credentials supplied only through an underlying
filesystem's credential provider must also be supplied through these options.

Metadata requests always use OSS Signature V4 for both AK and STS credentials,
independently of the Jindo data-access signer setting. Set `fs.oss.region` to the
bucket's region ID, such as `cn-hangzhou`. If unset, it is inferred from standard
`oss-<region>.aliyuncs.com` or `oss-<region>-internal.aliyuncs.com` endpoints.
Other endpoints, including acceleration endpoints, require an explicit region.

### Conditional creation

For `oss://` paths, `FileIO.get(path, options)` selects `OssFileIO`. You can
also construct it directly. It inherits filesystem initialization, path handling
and ordinary PyArrow or Jindo operations from `PyArrowFileIO`. REST token
refresh and `ResolvingFileIO` also route atomic writes through `OssFileIO`.
The implementation loads the optional `oss2` SDK when it needs to create
metadata atomically. The FileIO interface and table format stay independent
of this SDK.

:::warning Concurrent writers

Conditional creation requires a bucket that has **never enabled versioning**.
Grant `oss:GetBucketVersioning` and ensure that **every writer** uses
conditional creation. Clients that overwrite snapshot objects can overwrite a
successful commit. These guarantees are specific to OSS.

:::

On an unversioned bucket, `OssFileIO.try_to_write_atomic` issues a single PUT
with `x-oss-forbid-overwrite=true`. Only one writer can create the object.
`FileAlreadyExists` returns `False` so the snapshot commit can retry. Other
SDK errors raise `OSError` with the original cause. If the PUT response is
lost, the SDK does not retry it. The snapshot commit loop checks the commit
user and identifier before retrying.

The first atomic write on each `OssFileIO` instance calls
`GetBucketVersioning` and caches the result, including a denial of access.
Concurrent first writes may repeat the check and warning.

- If versioning is enabled, suspended or unrecognized, or if the check returns
  `403 AccessDenied`, the instance logs a warning and uses the PyArrow or
  Jindo temporary-file-and-rename path. This fallback **does not guarantee
  safe concurrent commits**. The backend's own encryption settings apply.
- Other errors, including invalid credentials, expired tokens and missing
  buckets, propagate to the caller and are not cached.

Keep versioning and query permissions stable for the lifetime of the instance.
Recreate the FileIO after changing either. A change can invalidate the
conditional-write guarantee without raising an error.

### Server-side encryption

Atomic metadata PUTs use the same option resolution as Java `OSSFileIO`.

| Option | Behavior |
| --- | --- |
| `fs.oss.server-side-encryption` | `AES256`, `KMS` or `SM4` (case-insensitive) |
| `fs.oss.server-side-encryption-key-id` | KMS key ID. Implies `KMS` if the method is unset |
| `fs.oss.server-side-data-encryption` | `SM4` with `KMS`. Implies `KMS` if the method is unset |
| `fs.oss.server-side-encryption-algorithm` | Legacy method fallback, used only if all three options above are unset |

The first three options reject blank values and invalid combinations before
sending a request. Without encryption options, the PUT omits encryption
headers and OSS applies the bucket default. Ordinary data writes use the
configured PyArrow or Jindo filesystem and its encryption capabilities.
