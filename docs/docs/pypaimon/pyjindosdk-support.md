---
title: "PyJindoSDK Support"
sidebar_position: 8
---


# PyJindoSDK Support

The Rust backend uses OpenDAL's built-in OSS service by default. To use
[JindoSDK](https://github.com/aliyun/alibabacloud-jindodata) for OSS reads,
writes and commits, set `fs.oss.impl=jindo` when opening the catalog.

## Installation

Install a write-capable JindoSDK on the driver and every worker. The Rust
backend can load the library from the `pyjindosdk` package.

```shell
python -m pip install 'pyjindosdk>=6.10.4'
```

For a separate SDK installation, set `fs.jindo.library.path` to the shared
library path if it is not discoverable through `JINDOSDK_HOME` or
`JINDOSDK_LIBRARY_PATH`.

## Usage

```python
from pypaimon import CatalogFactory

catalog = CatalogFactory.create({
    'metastore': 'rest',
    'uri': 'https://rest-server.example.com',
    'warehouse': 'oss://my-bucket/warehouse',
    'fs.oss.impl': 'jindo',
})
```

Supply the OSS endpoint and credentials through the catalog options or a
REST data token. Set `fs.oss.impl=legacy` to explicitly select the built-in
OSS service.

With multiprocessing, use `spawn` or initialize PyPaimon inside each worker.
JindoSDK state created before `fork` cannot be reused.
