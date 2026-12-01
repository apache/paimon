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
    source_tag="published_training",  # Or source_snapshot_id=123; mutually exclusive.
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

A POSIX advisory lock rejects overlapping refreshes by this API on the same
host, user and temporary directory. Different handles and processes share the
lock. Lock files are deliberately not unlinked; kernel locks are released when
the process exits. This is not a distributed lease: coordinate refreshes across
hosts/users/containers externally, and reserve the destination for this API.
Other Paimon writers do not participate in this advisory lock. Windows is not
supported by this experimental implementation. There is no scheduler, source
dependency tracking, or automatic source-snapshot retention. Retain the
source snapshots for the entire refresh and do not drop/recreate either table
while it runs. Without a selector, each refresh resolves the current source snapshot. With
`source_snapshot_id`, it always reads that snapshot. With `source_tag`, creation
records the resolved snapshot ID and UUID; subsequent refreshes require that
same tag to still reference the same snapshot. Retargeted/deleted tags and
missing snapshots fail closed rather than falling back to current data. A
retained tag is usable even if the ordinary snapshot JSON has expired. The
source table identity is also checked when reopening. Incremental refresh is
outside this first API.

The definition is stored in the destination option
`python.materialized-view.definition`. Each successful output snapshot records
`python.materialized-view.source-snapshot` (`empty` for a source without a
snapshot). The definition contains expressions and table names, not catalog
credentials. It must be reopened with the same catalog binding.

## Draft interoperability decision

The Java/Spark contract is not just an option name:

* Spark stores SQL in `materialized-table.definition-query` and sets
  `type=materialized-table`, `data-evolution.enabled=true`,
  `row-tracking.enabled=true`, and deletion vectors.
* `Snapshot.refreshState.sourceSnapshots` stores source progress atomically
  with data. Java identifies the source by table UUID and branch, qualifying
  identities by location for some query shapes.
* Unfiltered projections may preserve source row IDs; filtered projections and
  compound queries have other row-identity and incremental refresh contracts.
* The current Spark refresh path expects current-head sources. A Python frozen
  selector must not be silently reinterpreted as a current-head refresh.

This draft's ordinary append output, JSON projection definition and snapshot
property do **not** satisfy those contracts. Do not relabel them as Spark
materialized tables. Before stabilizing this API, the shared implementation
needs a language-neutral definition/plan boundary, source-version selection,
and public atomic refresh-state commit support. A follow-up should introduce
those primitives separately with Java/Python compatibility tests, then replace
the experimental metadata here. Do not alter shared commit behavior inside
this feature merely to disguise a second metadata format.

Required interoperability tests include opening and refreshing each other's
supported definitions, retaining frozen inputs or explicitly rejecting them,
rebuild versus incremental row-ID handling, empty output, lost commit responses,
and schema/source-generation changes. This PR remains draft pending that work.
