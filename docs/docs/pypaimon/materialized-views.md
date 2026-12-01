---
title: "Single-node Materialized Projections"
description: "Persist and explicitly refresh a projection without Spark or Ray."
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

# Single-node Materialized Projections

The experimental `MaterializedView` Python API persists a single-table projection
and explicitly rebuilds it on one machine. It uses the existing Paimon readers
and writers; Spark, Ray and a separate service are not required. Data can reside
in a local warehouse or a supported object store.

This is a full-refresh API, not an incremental maintenance engine. It uses its
own versioned definition and does not create Spark SQL materialized-table
metadata. Do not refresh these tables with Spark `REFRESH MATERIALIZED VIEW`.

## Create and refresh

Given a source table with `clip_id`, `record_index` and a VARIANT `payload`:

```python
from pypaimon.table.materialized_view import MaterializedView

view = MaterializedView.create(
    catalog,
    "training.pose_numeric",
    "training.topics",
    projection={
        "clip_id": "clip_id",
        "record_index": "record_index",
        "joint_x": "try_variant_get(payload, '$[\"joint.x\"]', 'float')",
        "joint_y": "try_variant_get(payload, '$[\"joint.y\"]', 'float')",
    },
    where="content_key = 'topic.robot_pose_raw'",
    arrays={"pose_values": ["joint_x", "joint_y"]},
)

# A later process can reload the saved definition and rebuild the result.
MaterializedView(catalog, "training.pose_numeric").refresh()

# Read the result as an ordinary Paimon table.
table = catalog.get_table("training.pose_numeric")
```

Projection expressions follow `ReadBuilder.with_projection`: columns, supported
nested paths, and float32 `variant_get` / `try_variant_get`. VARIANT extraction
requires a compatible native runtime. This API does not parse arbitrary SQL,
run Python UDFs, or support joins and aggregates.

`arrays` packs projected components in the specified order, preserving null
elements, and removes the individual component columns. All components of one
array must have the same type. The result is `ARRAY<T>`, not a fixed-size vector
or a block containing multiple time steps. For a training layout, retain all
identity fields needed to join rows to the frozen dataset, including revision
and camera/content identity where applicable.

## Refresh and failure semantics

* Sources may be ordinary append or Data Evolution tables without primary keys.
  The output is an unpartitioned append table with a fixed result schema.
* Each refresh resolves one source snapshot before planning and streams Arrow
  batches. It does not collect the complete result into Python memory. Planning
  still retains the scan split list, and reader/writer buffers consume memory.
* All output rows and the source snapshot ID are published in one overwrite
  commit. A failure before publication leaves the previous result and recorded
  source snapshot unchanged. A successful empty result clears previous rows.
* Initial creation registers the definition before population. If population
  fails, the empty table remains; reopen it and call `refresh()` to retry.
* A lost response after commit can leave the outcome uncertain. Inspect the
  latest destination snapshot before retrying. Failed writes can leave orphan
  files for the normal Paimon cleanup process.
* Result schema changes fail before writing. Create a new view when changing
  the output schema or definition.

Applications must serialize refreshes and reserve the destination for this API.
There is no distributed lock, scheduler, concurrent refresh conflict protocol,
source dependency tracking, or automatic source-snapshot retention. Retain the
source snapshots for the entire refresh and do not drop/recreate either table
while it runs. A refresh always uses the current source snapshot; frozen input
selection and incremental refresh are outside this first API.

The definition is stored in the destination option
`python.materialized-view.definition`. Each successful output snapshot records
`python.materialized-view.source-snapshot` (`empty` for a source without a
snapshot). The definition contains expressions and table names, not catalog
credentials. It must be reopened with the same catalog binding.
