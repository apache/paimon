---
title: "PyJindoSDK Support"
sidebar_position: 8
---


# PyJindoSDK Support

## Introduction

[JindoSDK](https://github.com/aliyun/alibabacloud-jindodata) is a high-performance storage SDK developed by Alibaba Cloud for accessing OSS (Object Storage Service) and other cloud storage systems. It provides optimized I/O performance and deep integration with the Alibaba Cloud ecosystem.

PyPaimon now supports using [PyJindoSDK](https://github.com/aliyun/alibabacloud-jindodata) (the Python binding of JindoSDK) to access OSS. Compared to the legacy implementation based on PyArrow's S3FileSystem, PyJindoSDK offers better performance and compatibility when working with OSS.

## Usage

### Installation

Install `pyjindosdk` via pip:

```shell
pip install pyjindosdk
```

With Python execution (`native.enabled=false`), PyPaimon selects PyJindoSDK
automatically when it is installed.

Native execution uses OpenDAL's built-in OSS service by default. Set
`fs.oss.impl=jindo` to use Jindo for reads, writes and commits. Install a
write-capable JindoSDK on every worker. Rust uses the endpoint and credentials
from the catalog or REST data token. To select OpenDAL explicitly, set
`fs.oss.impl=legacy`.

With multiprocessing, use `spawn` or initialize PyPaimon inside each worker.
JindoSDK state created before `fork` cannot be reused.

### Using PyArrow with Python execution

Choose either method below to use PyArrow's S3FileSystem with Python execution.

**Option 1: Set catalog option `fs.oss.impl` to `legacy`**

```python
from pypaimon import CatalogFactory

catalog_options = {
    'metastore': 'rest',
    'uri': 'http://rest-server:8080',
    'warehouse': 'oss://my-bucket/warehouse',

    'native.enabled': 'false',
    'fs.oss.impl': 'legacy',
}

catalog = CatalogFactory.create(catalog_options)
```

**Option 2: Uninstall pyjindosdk**

Without `pyjindosdk`, Python execution defaults to PyArrow.

```shell
pip uninstall pyjindosdk
```
