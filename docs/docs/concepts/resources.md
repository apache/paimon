---
title: "Resources"
sidebar_position: 10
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

# Resources

A **Resource** is a named catalog entity whose versions register files for applications to discover
and read. Each version points to one current file, whose metadata can be replaced without changing
the version number. Supported resource types are `file`, `archive`, `jar`, and `py`.

Resource management is available through [RESTCatalog](./rest/) when the catalog server implements
the [Resource REST endpoints](./rest/rest-api). Other catalog implementations do not need to
support these operations.

## Metadata and files

Upload files to storage before registering their metadata. Applications own all storage operations;
`RESTCatalog` only manages metadata (`uri`, `size`, and `lastModifiedTime`) and resolves a `FileIO`
when opening a file stream.

```text
Application ── upload file ───────────────────────────────> Storage
Application ── register metadata ──> RESTCatalog ──────────> Catalog server
Application <─ Resource + FileIO ─── RESTCatalog <────────── Catalog server
Resource.toBytes() / to_bytes() ──── FileIO ───────────────> Storage
```

Catalog operations never upload, move, overwrite, or delete physical files. Deleting Resource or
version metadata therefore leaves files in storage untouched.

### Naming rules

- An `Identifier` consists of the database name and complete Resource name, for example
  `demo.weights.bin`.
- Resource names may contain ASCII letters, digits, `.`, `_`, or `-`, and must include at least one
  letter. `weights.bin` and `weights.jar` are distinct names.
- Resources of type `jar` and `py` must end with `.jar` and `.py`, respectively.
- Catalog servers that share a namespace between Tables and Resources must reject names already in
  use by either entity.

## Create and read

The examples below assume `catalog` is a configured `RESTCatalog` and that the database and
uploaded file already exist.

**Java**

```java
Identifier id = Identifier.create("demo", "weights.bin");
ResourceFileSpec firstFile =
        new ResourceFileSpec("s3://bucket/files/weights-release-a.bin", 1024, -1);

catalog.createResource(id, ResourceType.FILE, "Model weights", false);
catalog.createResourceVersion(id, firstFile, "release-a");

Resource latest = catalog.getResource(id);
byte[] data = latest.toBytes();
```

**Python**

```python
from pypaimon.common.identifier import Identifier
from pypaimon.resource.resource_type import ResourceType
from pypaimon.resource.resource_version import ResourceFileSpec

identifier = Identifier.create("demo", "weights.bin")
first_file = ResourceFileSpec("s3://bucket/files/weights-release-a.bin", 1024, -1)

catalog.create_resource(identifier, ResourceType.FILE, comment="Model weights")
catalog.create_resource_version(identifier, first_file, "release-a")

data = catalog.get_resource(identifier).to_bytes()
```

Creating a Resource with its initial file consists of two independent operations:

1. `createResource` / `create_resource` creates the logical Resource (name, type, and optional
   comment) without creating any version. A logical Resource without versions appears in name
   listings, while `getResource` / `get_resource` throws `ResourceFileNotAvailableException` until
   a version is registered.
2. `createResourceVersion` / `create_resource_version` registers an uploaded `ResourceFileSpec` and
   an optional alias as a new version. The same method registers both the first file and subsequent
   versions.

Key metadata and concurrency semantics:

- **File metadata**: `size` is in bytes and `lastModifiedTime` is in Unix epoch milliseconds. Both
  accept `-1` for unknown values. Every registered version has file metadata.
- **Version numbering**: The server allocates version numbers when registering a version (the
  assigned number may be `0`). Version creation does not return the allocated number. Supply a
  unique alias and look it up via `getResourceVersionByAlias` if you need to resolve the assigned
  number. Concurrent appends without an alias cannot be reliably matched to a specific call by
  inspecting the maximum version number or file metadata in a version listing.
- **`ignoreIfExists`**: Applies only to `createResource` / `create_resource`. When enabled, it
  skips creation only for an explicit `RESOURCE` conflict (even if the existing Resource has no
  versions); a `TABLE` conflict or untyped conflict still fails. A subsequent
  `createResourceVersion` call still appends a new version independently.

### Error recovery and write safety

Each operation reports its own errors. If logical creation succeeds and version registration fails,
the logical Resource remains; the SDK does not roll it back.

Resource writes disable automatic retries and HTTP redirects in the SDK, and custom HTTP transports
must likewise avoid replaying them. A lost response or `3xx` status does not prove that the server
failed to commit. Before retrying `createResourceVersion` / `create_resource_version`, check the
alias or version list to confirm that the version was not already registered. Without an alias,
retry only when absence or failure is certain.

## Versions and aliases

`getResource` / `get_resource` returns the current file of the greatest remaining version number.
To target a specific version, query by version number or alias. Actual version `0` is valid for
queries, updates, and deletion.

**Java**

```java
ResourceVersion selected = catalog.getResourceVersionByAlias(id, "release-a");
int number = selected.version(); // Actual server-assigned number, including 0.
byte[] data = catalog.getResourceVersion(id, number).toBytes();

ResourceFileSpec nextFile =
        new ResourceFileSpec("s3://bucket/files/weights-release-b.bin", 2048, -1);
catalog.createResourceVersion(id, nextFile, "release-b");

ResourceFileSpec replacement =
        new ResourceFileSpec("s3://bucket/files/weights-release-a-v2.bin", 2048, -1);
catalog.updateResourceVersion(id, number, replacement);

catalog.setResourceVersionAlias(id, number, "stable");
catalog.deleteResourceVersionAlias(id, "stable");
```

**Python**

```python
from pypaimon.resource.resource_version import ResourceFileSpec

selected = catalog.get_resource_version_by_alias(identifier, "release-a")
number = selected.version()
data = catalog.get_resource_version(identifier, number).to_bytes()

catalog.create_resource_version(
    identifier,
    ResourceFileSpec("s3://bucket/files/weights-release-b.bin", 2048, -1),
    alias="release-b",
)
catalog.update_resource_version(
    identifier,
    number,
    ResourceFileSpec("s3://bucket/files/weights-release-a-v2.bin", 2048, -1),
)
catalog.set_resource_version_alias(identifier, number, "stable")
catalog.delete_resource_version_alias(identifier, "stable")

metadata = selected.to_dict()  # Public metadata only; no FileIO or credentials.
```

### Alias rules

- Aliases are optional and unique among non-null aliases within a Resource.
- Valid aliases contain 1–255 ASCII letters, digits, `.`, `_`, or `-`; `.` and `..` alone are
  invalid.
- `createResourceVersion` / `create_resource_version` accepts `null` / `None` to create an
  unaliased version.
- `setResourceVersionAlias` / `set_resource_version_alias` requires a non-null alias; use
  `deleteResourceVersionAlias` / `delete_resource_version_alias` to clear an alias while keeping
  the version and its file.

### Updating versions vs. altering a Resource

- **`updateResourceVersion` / `update_resource_version`**: Replaces a specified version's `uri`,
  `size`, and `lastModifiedTime` together while keeping its version number and ordering (replacing
  an older version does not make it the latest). Previously returned `Resource` and
  `ResourceVersion` instances are immutable metadata snapshots; query again to observe changes.
- **`alterResource` / `alter_resource`**:
  - `ResourceChange.updateUri(...)` / `ResourceChange.update_uri(...)` updates only the latest
    readable version's URI without creating a version or changing its registered `size` and
    `lastModifiedTime`. Use it only when relocating an unchanged file; use `updateResourceVersion`
    whenever content, size, or modification time changes (even if the URI stays the same).
  - `ResourceChange.updateComment(...)` / `ResourceChange.update_comment(...)` updates the logical
    Resource comment returned by all version queries.

## Lists and deletion

| Operation | SDK methods (Java / Python) | Behavior |
|---|---|---|
| List names | `listResources`, `listResourcesPaged`, `listResourcesPagedGlobally` / `list_resources`, `list_resources_paged`, `list_resources_paged_globally` | Includes logical Resources that have no versions. |
| List details | `listResourceDetailsPaged` / `list_resource_details_paged` | Includes only Resources with a readable version, returning each one's latest file. |
| List versions | `listResourceVersions`, `listResourceVersionsPaged` / `list_resource_versions`, `list_resource_versions_paged` | Returns remaining versions; may be empty. |
| Delete a version | `deleteResourceVersion` / `delete_resource_version` | Deleting the latest version falls back to the greatest remaining version. Deleting the last version keeps the logical Resource, and ordinary reads report `ResourceFileNotAvailableException`. |
| Drop a Resource | `dropResource` / `drop_resource` | Deletes logical metadata, all versions, and all aliases (not physical files). |

Paged methods return an opaque `nextPageToken`. Pass non-empty tokens unchanged to fetch subsequent
pages, including when an intermediate page is empty. `null`, an empty string, or an omitted token
marks the end of traversal. Full-list methods follow pages automatically.

For compatibility, catalogs without Resource support may return an empty page from
`listResourceDetailsPaged` by default; other Resource operations throw
`UnsupportedOperationException`. Do not rely on an empty details page alone to detect Resource
support.

## File reading and caching

- **Lazy `FileIO` resolution**: Metadata queries and updates do not initialize a filesystem. `FileIO`
  is resolved only when opening a file stream (for example, `toBytes()` / `to_bytes()`), so
  metadata operations succeed even when the caller lacks access to the storage backend.
- **URI format**: Use standard percent-encoded URIs (such as Java `Path.toUri().toASCIIString()`
  or Python `Path.as_uri()`). For `file://` URIs, only an empty authority or `localhost` is
  accepted; non-local host authorities are rejected. Literal `%` characters must be encoded as
  `%25`. Cloud or custom storage schemes (such as `s3://`, `oss://`, or `hdfs://`) require a
  matching `FileIO` implementation in the runtime environment. Resource reads preserve the
  registered file URI directly without applying Table FUSE directory mappings.
- **Data tokens (`data-token.enabled=true`)**: `RESTCatalog` fetches credentials using the Resource
  identifier via the REST data-token endpoint, and the catalog server must authorize the identifier
  for the requested version's file URI. Token-backed Resource `FileIO` caches are isolated by
  catalog context, credentials, and URI rather than assuming a shared directory implies shared
  authorization.
- **Local content caching**:
  - When `data-token.enabled=true`, Resource reads bypass the local content cache so cached bytes
    from one authorized Resource cannot satisfy reads for another Resource without token access.
  - When `data-token.enabled=false` and local content caching is enabled, overwriting bytes at the
    same URI does not invalidate cached content. Re-querying metadata or reusing an existing disk
    cache across restarts is not sufficient; use a new URI or clear the content cache.
- **Python multiprocessing**: Pass the `Identifier` and version number to worker processes and
  query metadata inside the worker instead of pickling a `Resource` with an active content cache.

## REST API and errors

The `POST /v1/{prefix}/databases/{database}/resources/{name}/versions` request omits the version
number so the server allocates it:

```json
{
  "uri": "s3://bucket/files/weights-release-a.bin",
  "size": 1024,
  "lastModifiedTime": 1791936000000,
  "alias": "release-a"
}
```

Servers allocate a new version number when `version` is omitted or `null` (and, for compatibility,
when integer `0` is supplied; `0` never overwrites existing version `0`). Any other value for
`version` must be rejected with HTTP `400`.

Error responses follow the standard REST `ErrorResponse` schema (`message`, `code`, `resourceType`,
and `resourceName`):

| HTTP status and `resourceType` | Meaning |
|---|---|
| `404 RESOURCE` | The logical Resource does not exist. |
| `404 RESOURCE_VERSION` | The requested version number or alias does not exist. |
| `404 RESOURCE_FILE` | The logical Resource exists but has no readable version. |
| `409` | A Resource name or version alias conflict. |
| `400` | Invalid request or parameter. |
| `403` | Insufficient permission. |

Alias conflicts during version creation or alias assignment map to
`ResourceVersionAlreadyExistException`. Conflict responses on delete operations preserve the
underlying REST conflict exception and message.

Ordinary Resource responses, detail list entries, and version responses must include `name`,
`resourceType`, `uri`, `size`, and `lastModifiedTime`; version responses additionally require
`version`. A successful lookup by alias must return the matching case-sensitive `alias`, whereas
ordinary version queries and listings may omit `alias` or return `null`. Missing or mistyped fields
are treated as protocol errors rather than defaulting to `0` or empty values.

## See also

- [REST Catalog Overview](./rest/)
- [REST Catalog API](./rest/rest-api)
