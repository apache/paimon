---
title: "Single-node Materialized Views"
description: "Create and fully refresh a materialized view from Python."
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

# Single-node Materialized Views

Create and fully refresh a single-table SQL projection on one machine, without
Spark or Ray. Install `pypaimon[sql]` and a native runtime supporting
`SQLContext.register_table`, `table_options` and `current_namespace`.

This experimental implementation uses Python-specific metadata. It does not yet
share Spark's materialized-view format or support incremental refresh.

## Usage

```python
from pypaimon import SQLContext

ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/path/to/warehouse"})
ctx.set_current_catalog("paimon")
ctx.set_current_database("training")
ctx.sql("SET 'paimon.scan.tag-name' = 'published_training'")
ctx.sql("""
    CREATE MATERIALIZED VIEW pose_numeric AS
    SELECT clip_id, data_revision, content_key, record_index,
           ARRAY[
               TRY_VARIANT_GET(payload, '$["joint.x"]', 'float'),
               TRY_VARIANT_GET(payload, '$["joint.y"]', 'float')
           ] AS pose_values
    FROM topics
    WHERE content_key = 'topic.robot_pose_raw'
""")
ctx.sql("RESET 'paimon.scan.tag-name'")
ctx.sql("REFRESH MATERIALIZED VIEW pose_numeric")
```

The source and destination must belong to the same registered catalog. Sources
can be append or Data Evolution tables without primary keys; the result is an
unpartitioned append table. SELECT supports explicit projections, scalar
expressions and filtering. Joins, subqueries, aggregates, windows, wildcards,
ordering and limits are unsupported. Use `sql()` or `sql_stream()` for these DDL
commands; the restricted `sql_with_options` entry points reject them.

## Read version

Creation stores the session's Paimon snapshot selection parameter in the view:

- No selector: read the current snapshot at each refresh.
- `SET 'paimon.scan.tag-name' = 'name'`: resolve that tag at each refresh.
- `SET 'paimon.scan.snapshot-id' = '123'`: read that snapshot on every refresh.

Only one selector may be set. Refresh uses the saved selector, regardless of the
calling session's SET values. Each refresh captures one snapshot and streams that
same view, including when the source changes during execution. Missing tags or
snapshots fail; they never fall back to the latest data. Keep source snapshots
available throughout refresh.

## Refresh behavior

Refresh streams Arrow batches and commits the replacement and source progress
together. Failure before publication preserves the old result; an empty result
clears it. Failed initial population leaves an empty view; retry with REFRESH.
If a commit response is lost, inspect the latest snapshot before retrying.
Changing the output schema, definition or source identity requires a new view.

A POSIX lock rejects overlapping refreshes on the same host and user. Other
writers do not share this lock: dedicate the destination to this API and
coordinate cross-host writes externally. Windows is unsupported. Do not drop or
recreate either table during refresh.

The definition is stored in `python.materialized-view.definition`; output
snapshots record `python.materialized-view.source-snapshot`.
