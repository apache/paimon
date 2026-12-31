---
title: "Python API Migration"
description: "Update code that uses table managers, filesystems, options, paths, indexes, permissions or predicates."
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

# Python API Migration

Use `CatalogFactory.create()` or `Table.from_path()` to
[select the execution backend](./installation#install-the-package). Applications
that already use table builders can keep those calls. The following changes
apply to code that imports implementations or calls lower-level APIs directly.

## Table managers

Use `table.tag_manager()`, `table.consumer_manager()`, `table.changelog_manager()`
and `table.branch_manager()` to share the table's backend and current branch.

`TagManager` and `ConsumerManager` are now abstract interfaces, like
`ChangelogManager`. Existing imports for type annotations and `isinstance`
checks still work. Replace direct calls to `TagManager(file_io, path, branch)`
and `ConsumerManager(file_io, path, branch)` with the corresponding methods
on a table opened on that branch. Use `table.file_io` for direct file access.
The consumer filename prefix is now `PythonConsumerManager.CONSUMER_PREFIX`.

If you only have a Python `FileIO`, use the Python implementations directly.
Each constructor takes the file I/O object, table path and an optional branch
that defaults to `main`.

```python
from pypaimon.execution.python.changelog_manager import PythonChangelogManager
from pypaimon.execution.python.consumer_manager import PythonConsumerManager
from pypaimon.execution.python.tag_manager import PythonTagManager

tags = PythonTagManager(file_io, path, branch)
consumers = PythonConsumerManager(file_io, path, branch)
changelogs = PythonChangelogManager(file_io, path, branch)
```

## Filesystems and options

Python filesystem implementations live in `pypaimon.execution.python.filesystem`.
The documented `from pypaimon.filesystem.local_file_io import LocalFileIO`
import and the fsspec entry point `pypaimon.filesystem.pvfs` remain available.
`FileIO.get()` still creates a Python filesystem. Custom Python filesystems can
extend `PythonFileIO` from `pypaimon.execution.python.file_io` to inherit range
and BLOB reads, location parsing, atomic writes, file copies and format writers.

Pass table and catalog options as dictionaries as before. Declare custom
options with `ConfigOption` or `ConfigOptions.key()` from `pypaimon.common.options`.
Use a string or `Description(text)` for descriptions. Python catalog, FUSE,
filesystem and JDBC option classes live in `pypaimon.execution.python.common.options`.
For typed access to Python table settings, import `table_options` from
`pypaimon.execution.python.common` and use, for example,
`table.options.get(table_options.READ_BATCH_SIZE)`. Native execution passes
the original settings to Rust without loading those Python modules.

## File paths

Python writers select new file locations in
`pypaimon.execution.python.common.external_path_provider`. For direct use,
call `ExternalPathProvider.for_bucket(table, partition, bucket)` for data files
and `IndexPathProvider(table)` for indexes.

For existing files, use `paths = table.path_factory()`. Both backends now
format typed partitions and escape directory names in
`paths.bucket_path(partition, bucket)` and `paths.relative_bucket_path(partition, bucket)`.
Drop the `canonical_partition` argument when migrating callers.
Use `table.metadata_reader().partition_spec(partition_row)` for unescaped values.
The former `global_index_path_factory()` calls become `paths.index_path()`
for the directory and `paths.index_file_path(index_file)` for a global index file.
For a bucket index, use `paths.bucket_index_path(partition, bucket, index_file)`.
Both file methods honor an explicit external location.

## Index metadata and imports

Use `table.metadata_reader().index_entries(snapshot, entry_filter)` in place of
`IndexFileHandler(table).scan(snapshot, entry_filter)`. Both arguments are
optional. Omit the snapshot to read the branch head or pass the captured
snapshot to inspect the same index manifest throughout a read. An explicit
`index_entries(None)` returns an empty list, even if a writer has since committed
to the branch. Pass `table.resolve_snapshot()` to inspect a pinned read view.

The package exports `create_global_index` and `drop_global_index` as functions
regardless of import order. Replace `import pypaimon.globalindex.create_global_index as m`
and `m.GlobalIndexBuilder` with a direct import. The same rule applies to drop.

```python
from pypaimon.globalindex import GlobalIndexBuilder, GlobalIndexDropper
from pypaimon.globalindex import create_global_index, drop_global_index
```

Direct imports such as
`from pypaimon.globalindex.create_global_index import GlobalIndexBuilder`
also work. Use `importlib.import_module("pypaimon.globalindex.create_global_index")`
when you need the module object.

For partition selection and commit behavior, see
[Creating and dropping global indexes](./multimodal-search#creating-and-dropping-global-indexes).
The low-level range vector reader requires exactly one file. Passing zero or
multiple files raises `ValueError`.

### Dynamic buckets

For direct imports of Python writer internals, replace `pypaimon.index.dynamic_bucket`
with `pypaimon.execution.python.write.dynamic_bucket` for HASH index constants and
bucket validation. Import `resolve_bucket_snapshot` and `bucket_read_builder` from
`pypaimon.execution.python.write.bucket_metadata`. Use `MAX_DYNAMIC_BUCKETS - 1`
for the maximum bucket ID.

## Permissions and policies

Permission and policy types, list request constructors, `with_page_token()`,
`to_dict()` and `from_dict()` retain their public interfaces. Paging returns
a copy of the same request type. Native permission and policy conversion
requires an SDK with `PermissionAssignment` and `DataPolicy`. The Java string
helpers moved from `pypaimon.management.java_string` to `pypaimon.common.java_string`.

## Predicates

Keep using `new_predicate_builder()` and `with_filter()` for
[scan predicates](./reading#predicate-pushdown). For direct evaluation,
import the following functions from `pypaimon.execution.python.read.predicate`.

| Previous call | Python implementation |
| --- | --- |
| `predicate.test(record)` | `evaluate(predicate, record)` |
| `predicate.test_by_simple_stats(stats, row_count)` | `matches_stats(predicate, stats, row_count)` |
| `predicate.to_arrow(schema)` | `predicate_to_arrow(predicate, schema)` |

## Backend implementations

Import concrete implementations from `pypaimon.execution.python` or
`pypaimon.execution.native`. Internal module paths can change between releases.

Public builders and table APIs delegate to these packages. Both backends share
plan, split, schema and commit message contracts, as well as index APIs, results
and file formats. PyPaimon initializes Python scanners, search readers and
committers only for Python execution. For implementation details, see the
[execution layout](https://github.com/apache/paimon/blob/@@BRANCH@@/paimon-python/pypaimon/execution/README.md).
