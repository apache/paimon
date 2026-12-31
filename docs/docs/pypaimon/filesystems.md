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

These settings apply to catalogs opened with `native.enabled=false`.
For native OSS access, see [Installation](./installation#optional-oss-c-backend)
and [PyJindoSDK](./pyjindosdk-support).

## HDFS and ViewFS

Install [`pypaimon[hdfs]`](./installation#optional-dependencies) to use
`hdfs://` and `viewfs://` without a Hadoop installation or a JDK.

If the default HDFS client is unavailable or fails to initialize, PyPaimon
tries PyArrow, which requires `libhdfs` and a JVM. Set
`hdfs.client.fallback-to-pyarrow=false` to disable this fallback or
`hdfs.client.impl=pyarrow` to use PyArrow directly.

### Cluster configuration

Set `HADOOP_CONF_DIR` or `hdfs.conf-dir` to the directory containing
`core-site.xml` and `hdfs-site.xml`. You can also supply Hadoop settings
as catalog options, which take precedence over XML. Pass keys starting with
`dfs.`, `fs.`, `hadoop.`, `ipc.` or `io.` directly. For other keys, use
`hdfs.config.<key>`.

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

Kerberos requires the GSSAPI system library and a `krb5.conf` file.
See the [catalog examples](./catalogs#create-catalog) for keytab and ticket cache configuration.

## OSS metadata commits

Install `pypaimon[oss]` for PyArrow or `pypaimon[jindo]` for Jindo.
For metadata writes, configure `fs.oss.accessKeyId`, `fs.oss.accessKeySecret`
and `fs.oss.endpoint` in the catalog, even if the filesystem already has
credentials. Include `fs.oss.securityToken` when using STS.

PyPaimon infers the bucket region from standard OSS endpoints. For custom
or acceleration endpoints, set `fs.oss.region` explicitly, for example
`cn-hangzhou`.

### Conditional creation

:::warning Concurrent writers

Conditional creation requires a bucket that has **never enabled versioning**.
Grant `oss:GetBucketVersioning` and ensure that **every writer** uses
conditional creation. If versioning is enabled, suspended or unknown, or
the versioning check returns `403 AccessDenied`, PyPaimon logs a warning
and falls back to a method that **cannot guarantee safe concurrent commits**.

Reopen the catalog after changing bucket versioning or permissions.

:::

### Server-side encryption

These options apply to conditional metadata writes. OSS uses the bucket default if none are set.

| Option | Behavior |
| --- | --- |
| `fs.oss.server-side-encryption` | `AES256`, `KMS` or `SM4` (case-insensitive) |
| `fs.oss.server-side-encryption-key-id` | KMS key ID. Implies `KMS` if the method is unset |
| `fs.oss.server-side-data-encryption` | `SM4` with `KMS`. Implies `KMS` if the method is unset |
| `fs.oss.server-side-encryption-algorithm` | Legacy method fallback, used only if all three options above are unset |

For data files and fallback writes, configure encryption in PyArrow or Jindo.
