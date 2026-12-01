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

`MaterializedView` persists a single-table projection and refreshes it on one
machine without Spark or Ray. Sources can be append or Data Evolution tables
without primary keys; the result is an unpartitioned append table.

This experimental API uses Python-specific metadata. It is not compatible with
Spark `REFRESH MATERIALIZED VIEW`. Incremental refresh is not supported.

## Usage

Given a source with identity columns, `content_key` and a VARIANT `payload`:

```python
from pypaimon.table.materialized_view import MaterializedView

view = MaterializedView.create(
    catalog,
    "training.pose_numeric",
    "training.topics",
    projection={
        "clip_id": "clip_id",
        "data_revision": "data_revision",
        "content_key": "content_key",
        "record_index": "record_index",
        "joint_x": "try_variant_get(payload, '$[\"joint.x\"]', 'float')",
        "joint_y": "try_variant_get(payload, '$[\"joint.y\"]', 'float')",
    },
    where="content_key = 'topic.robot_pose_raw'",
    arrays={"pose_values": ["joint_x", "joint_y"]},
    source_tag="published_training",
)

MaterializedView(catalog, "training.pose_numeric").refresh()
table = catalog.get_table("training.pose_numeric")
```

Projections follow `ReadBuilder.with_projection`. VARIANT extraction requires a
compatible native runtime. Arbitrary SQL, UDFs, joins and aggregates are unsupported.

`arrays` replaces its component columns with an `ARRAY<T>` in the specified order,
preserving null elements. Components must have the same type.

## Source version

- No selector: resolve the current snapshot once per refresh.
- `source_snapshot_id`: always read that snapshot.
- `source_tag`: freeze the tag's resolved snapshot ID and UUID at creation.

The selectors are mutually exclusive. Missing snapshots, changed table identity,
or deleted/retargeted tags cause an error. A retained tag remains usable after its
ordinary snapshot JSON expires. Keep source snapshots available throughout refresh.

## Refresh behavior

Refresh streams Arrow batches and commits the replacement and source progress
together. Failure before publication preserves the old result; an empty result
clears it. Failed initial population leaves an empty view; retry with `refresh()`.
If a commit response is lost, inspect the latest snapshot before retrying.
Changing the output schema or definition requires a new view.

A POSIX lock rejects overlapping refreshes on the same host, user and temporary
directory. Other writers do not share this lock: dedicate the destination to this
API and coordinate cross-host writes externally. Windows is unsupported. Do not
drop or recreate either table during refresh.

The definition is stored in `python.materialized-view.definition`; output snapshots
record `python.materialized-view.source-snapshot`. Reopen with the same catalog.
